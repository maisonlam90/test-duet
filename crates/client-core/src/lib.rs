//! Lõi dùng chung cho app mobile, không phụ thuộc giao diện:
//! - [`ChatState`]: biến luồng tin nhắn thành danh sách bong bóng chat.
//! - [`connect`]: mở kết nối WebSocket tới relay với mã ghép nối.

use anyhow::Context;
use duet_protocol::{Message, AUTH_HEADER, ROLE_HEADER};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message as WsMessage},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemKind {
    User,
    Assistant,
    Tool,
    Error,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChatItem {
    pub key: u64,
    pub kind: ItemKind,
    pub text: String,
    /// Claude còn đang viết bong bóng này.
    pub streaming: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ChatState {
    pub items: Vec<ChatItem>,
    pub bridge_online: bool,
    pub busy: bool,
    pub project: Option<String>,
    next_key: u64,
    draft: Option<usize>,
}

impl ChatState {
    pub fn new() -> ChatState {
        ChatState::default()
    }

    fn push(&mut self, kind: ItemKind, text: String, streaming: bool) -> usize {
        self.next_key += 1;
        self.items.push(ChatItem {
            key: self.next_key,
            kind,
            text,
            streaming,
        });
        self.items.len() - 1
    }

    fn finish_draft(&mut self) {
        if let Some(i) = self.draft.take() {
            self.items[i].streaming = false;
        }
    }

    /// Thêm câu của người dùng và trả về tin nhắn cần gửi đi.
    /// Trả `None` nếu câu rỗng.
    pub fn send_user(&mut self, text: &str) -> Option<Message> {
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        self.finish_draft();
        self.push(ItemKind::User, text.to_owned(), false);
        self.busy = true;
        Some(Message::UserMessage {
            id: uuid::Uuid::new_v4().to_string(),
            text: text.to_owned(),
        })
    }

    /// Xóa khung chat (dùng khi bắt đầu cuộc trò chuyện mới).
    pub fn clear(&mut self) {
        self.items.clear();
        self.draft = None;
    }

    /// Ghi một lỗi cục bộ (ví dụ mất kết nối).
    pub fn local_error(&mut self, text: impl Into<String>) {
        self.finish_draft();
        self.push(ItemKind::Error, text.into(), false);
        self.busy = false;
    }

    /// Cập nhật trạng thái theo một tin nhắn từ relay.
    pub fn apply(&mut self, msg: &Message) {
        match msg {
            Message::BridgeStatus {
                online,
                busy,
                project,
            } => {
                self.bridge_online = *online;
                self.busy = *busy;
                self.project = project.clone();
                if !online {
                    self.finish_draft();
                }
            }
            Message::AssistantDelta { text, .. } => match self.draft {
                Some(i) => self.items[i].text.push_str(text),
                None => self.draft = Some(self.push(ItemKind::Assistant, text.clone(), true)),
            },
            Message::AssistantMessage { text, .. } => match self.draft.take() {
                Some(i) => {
                    self.items[i].text = text.clone();
                    self.items[i].streaming = false;
                }
                None => {
                    self.push(ItemKind::Assistant, text.clone(), false);
                }
            },
            Message::ToolUse { name, summary, .. } => {
                self.finish_draft();
                let text = if summary == name {
                    name.clone()
                } else {
                    format!("{name}: {summary}")
                };
                self.push(ItemKind::Tool, text, false);
            }
            Message::TurnDone {
                is_error, result, ..
            } => {
                self.finish_draft();
                self.busy = false;
                if *is_error {
                    let text = result.clone().unwrap_or_else(|| "Lượt này bị lỗi".into());
                    self.push(ItemKind::Error, text, false);
                }
            }
            Message::Error { message, .. } => {
                self.finish_draft();
                self.busy = false;
                self.push(ItemKind::Error, message.clone(), false);
            }
            Message::Auth { .. }
            | Message::UserMessage { .. }
            | Message::NewSession
            | Message::Cancel
            | Message::Ping => {}
        }
    }
}

/// Hai đầu của một kết nối: gửi tin đi và nhận tin về.
pub struct Connection {
    pub tx: mpsc::UnboundedSender<Message>,
    pub rx: mpsc::UnboundedReceiver<Message>,
}

/// Mở kết nối tới relay. `rx` đóng lại khi kết nối rớt.
pub async fn connect(relay_url: &str, token: &str) -> anyhow::Result<Connection> {
    let mut req = relay_url
        .trim()
        .into_client_request()
        .context("Địa chỉ relay không hợp lệ")?;
    req.headers_mut()
        .insert(AUTH_HEADER, format!("Bearer {}", token.trim()).parse()?);
    req.headers_mut().insert(ROLE_HEADER, "client".parse()?);
    let (ws, _) = connect_async(req)
        .await
        .context("Không kết nối được relay (sai địa chỉ hoặc sai mã?)")?;
    let (mut sink, mut stream) = ws.split();

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let (in_tx, in_rx) = mpsc::unbounded_channel::<Message>();

    tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if sink
                .send(WsMessage::Text(m.to_json().into()))
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = sink.close().await;
    });
    tokio::spawn(async move {
        while let Some(Ok(frame)) = stream.next().await {
            match frame {
                WsMessage::Text(t) => {
                    if let Ok(m) = Message::from_json(&t) {
                        if in_tx.send(m).is_err() {
                            break;
                        }
                    }
                }
                WsMessage::Close(_) => break,
                _ => {}
            }
        }
    });

    Ok(Connection {
        tx: out_tx,
        rx: in_rx,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(t: &str) -> Message {
        Message::AssistantDelta {
            reply_to: "m".into(),
            text: t.into(),
        }
    }

    #[test]
    fn empty_input_sends_nothing() {
        let mut s = ChatState::new();
        assert!(s.send_user("   ").is_none());
        assert!(s.items.is_empty());
    }

    #[test]
    fn streaming_then_final_text_replaces_draft() {
        let mut s = ChatState::new();
        let m = s.send_user("chào").unwrap();
        assert!(matches!(m, Message::UserMessage { ref text, .. } if text == "chào"));
        assert!(s.busy);

        s.apply(&delta("Xin "));
        s.apply(&delta("chào"));
        assert_eq!(s.items[1].text, "Xin chào");
        assert!(s.items[1].streaming);

        s.apply(&Message::AssistantMessage {
            reply_to: "m".into(),
            text: "Xin chào bạn".into(),
        });
        assert_eq!(s.items.len(), 2);
        assert_eq!(s.items[1].text, "Xin chào bạn");
        assert!(!s.items[1].streaming);
    }

    #[test]
    fn tool_use_splits_bubbles_and_turn_done_clears_busy() {
        let mut s = ChatState::new();
        s.send_user("sửa lỗi");
        s.apply(&delta("Để mình xem."));
        s.apply(&Message::ToolUse {
            reply_to: "m".into(),
            name: "Read".into(),
            summary: "src/lib.rs".into(),
        });
        s.apply(&delta("Đã sửa."));
        s.apply(&Message::TurnDone {
            reply_to: "m".into(),
            session_id: Some("s".into()),
            is_error: false,
            result: Some("Đã sửa.".into()),
        });
        let kinds: Vec<_> = s.items.iter().map(|i| i.kind).collect();
        assert_eq!(
            kinds,
            [
                ItemKind::User,
                ItemKind::Assistant,
                ItemKind::Tool,
                ItemKind::Assistant
            ]
        );
        assert_eq!(s.items[2].text, "Read: src/lib.rs");
        assert!(s.items.iter().all(|i| !i.streaming));
        assert!(!s.busy);
    }

    #[test]
    fn errors_are_shown() {
        let mut s = ChatState::new();
        s.send_user("x");
        s.apply(&Message::TurnDone {
            reply_to: "m".into(),
            session_id: None,
            is_error: true,
            result: Some("Đã dừng theo yêu cầu".into()),
        });
        assert_eq!(s.items.last().unwrap().kind, ItemKind::Error);
        s.apply(&Message::Error {
            reply_to: None,
            message: "bridge offline".into(),
        });
        assert_eq!(s.items.last().unwrap().text, "bridge offline");
    }

    #[test]
    fn status_updates_flags() {
        let mut s = ChatState::new();
        s.apply(&Message::BridgeStatus {
            online: true,
            busy: false,
            project: Some("erp".into()),
        });
        assert!(s.bridge_online);
        assert_eq!(s.project.as_deref(), Some("erp"));
        s.clear();
        assert!(s.items.is_empty());
    }
}
