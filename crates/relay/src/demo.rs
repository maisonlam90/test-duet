//! Chế độ demo: khi chưa có bridge, relay tự trả lời giả lập để thử
//! giao diện mà không cần máy tính chạy Claude Code.

use std::time::Duration;

use duet_protocol::Message;
use tokio::{sync::mpsc::UnboundedSender, task::JoinHandle};

pub const PROJECT_NAME: &str = "demo (giả lập)";

/// Độ trễ giữa các chữ khi "gõ" câu trả lời.
const WORD_DELAY: Duration = Duration::from_millis(35);

fn status(busy: bool) -> String {
    Message::BridgeStatus {
        online: true,
        busy,
        project: Some(PROJECT_NAME.into()),
    }
    .to_json()
}

/// Câu trả lời giả lập cho một câu hỏi.
pub fn reply_text(question: &str) -> String {
    format!(
        "Đây là bản demo, câu trả lời được giả lập chứ không phải từ Claude Code.\n\n\
         Bạn vừa gửi: “{}”.\n\n\
         Khi bridge trên máy tính kết nối, tin nhắn sẽ được chuyển tới Claude Code \
         trong thư mục dự án và câu trả lời thật sẽ hiện dần ở đây.",
        question.trim()
    )
}

pub fn handle(msg: &Message, out: &UnboundedSender<String>, run: &mut Option<JoinHandle<()>>) {
    let running = run.as_ref().is_some_and(|h| !h.is_finished());
    match msg {
        Message::Ping | Message::NewSession => {
            let _ = out.send(status(running));
        }
        Message::Cancel => {
            if let Some(h) = run.take() {
                h.abort();
                let _ = out.send(
                    Message::TurnDone {
                        reply_to: String::new(),
                        session_id: None,
                        is_error: true,
                        result: Some("Đã dừng theo yêu cầu".into()),
                    }
                    .to_json(),
                );
                let _ = out.send(status(false));
            }
        }
        Message::UserMessage { id, text } => {
            if running {
                let _ = out.send(
                    Message::Error {
                        reply_to: Some(id.clone()),
                        message: "Đang trả lời câu trước, hãy chờ hoặc bấm Dừng".into(),
                    }
                    .to_json(),
                );
                return;
            }
            let out = out.clone();
            let id = id.clone();
            let text = text.clone();
            *run = Some(tokio::spawn(
                async move { stream_reply(&id, &text, &out).await },
            ));
        }
        _ => {}
    }
}

async fn stream_reply(id: &str, question: &str, out: &UnboundedSender<String>) {
    let send = |m: Message| {
        let _ = out.send(m.to_json());
    };
    let _ = out.send(status(true));
    tokio::time::sleep(Duration::from_millis(300)).await;
    send(Message::ToolUse {
        reply_to: id.into(),
        name: "Read".into(),
        summary: "README.md (giả lập)".into(),
    });
    let full = reply_text(question);
    let mut sent = 0;
    for (i, _) in full
        .match_indices(' ')
        .chain(std::iter::once((full.len(), "")))
    {
        send(Message::AssistantDelta {
            reply_to: id.into(),
            text: full[sent..i].to_string(),
        });
        sent = i;
        tokio::time::sleep(WORD_DELAY).await;
    }
    send(Message::AssistantMessage {
        reply_to: id.into(),
        text: full,
    });
    send(Message::TurnDone {
        reply_to: id.into(),
        session_id: None,
        is_error: false,
        result: None,
    });
    let _ = out.send(status(false));
}
