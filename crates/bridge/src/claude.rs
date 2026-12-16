//! Gọi Claude Code CLI ở chế độ không tương tác và đọc luồng JSON của nó.
//!
//! Lệnh chạy: `claude -p --output-format stream-json --verbose
//! --include-partial-messages [--resume <session>] [--permission-mode <mode>]`,
//! nội dung câu hỏi được đưa vào qua stdin.

use std::process::Stdio;

use duet_protocol::Message;
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::{mpsc::UnboundedSender, oneshot},
};

use crate::config::Config;

/// Sự kiện rút ra từ một dòng stream-json.
#[derive(Debug, Clone, PartialEq)]
pub enum ClaudeEvent {
    SessionStarted(String),
    Delta(String),
    Text(String),
    ToolUse {
        name: String,
        summary: String,
    },
    Done {
        session_id: Option<String>,
        is_error: bool,
        result: Option<String>,
    },
}

/// Tham số dòng lệnh cho một lượt.
pub fn build_args(cfg: &Config, resume: Option<&str>) -> Vec<String> {
    let mut args: Vec<String> = [
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    if let Some(id) = resume {
        args.push("--resume".into());
        args.push(id.into());
    }
    if let Some(mode) = &cfg.permission_mode {
        args.push("--permission-mode".into());
        args.push(mode.clone());
    }
    args
}

/// Đọc một dòng JSON của Claude Code. Dòng không nhận ra thì bỏ qua.
pub fn parse_line(line: &str) -> Vec<ClaudeEvent> {
    let Ok(v) = serde_json::from_str::<Value>(line.trim()) else {
        return vec![];
    };
    let str_of = |v: &Value, k: &str| v.get(k).and_then(Value::as_str).map(str::to_owned);
    match v.get("type").and_then(Value::as_str) {
        Some("system") if v.get("subtype").and_then(Value::as_str) == Some("init") => {
            str_of(&v, "session_id")
                .map(ClaudeEvent::SessionStarted)
                .into_iter()
                .collect()
        }
        Some("stream_event") => {
            let ev = &v["event"];
            if ev["type"] == "content_block_delta" && ev["delta"]["type"] == "text_delta" {
                str_of(&ev["delta"], "text")
                    .filter(|t| !t.is_empty())
                    .map(ClaudeEvent::Delta)
                    .into_iter()
                    .collect()
            } else {
                vec![]
            }
        }
        Some("assistant") => v["message"]["content"]
            .as_array()
            .map(|blocks| {
                blocks
                    .iter()
                    .filter_map(|b| match b.get("type").and_then(Value::as_str) {
                        Some("text") => str_of(b, "text")
                            .filter(|t| !t.is_empty())
                            .map(ClaudeEvent::Text),
                        Some("tool_use") => {
                            let name = str_of(b, "name").unwrap_or_else(|| "tool".into());
                            let summary = tool_summary(&name, &b["input"]);
                            Some(ClaudeEvent::ToolUse { name, summary })
                        }
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default(),
        Some("result") => vec![ClaudeEvent::Done {
            session_id: str_of(&v, "session_id"),
            is_error: v.get("is_error").and_then(Value::as_bool).unwrap_or(false),
            result: str_of(&v, "result"),
        }],
        _ => vec![],
    }
}

/// Mô tả ngắn một lần dùng công cụ, ví dụ đường dẫn file hay lệnh chạy.
pub fn tool_summary(name: &str, input: &Value) -> String {
    let pick = [
        "file_path",
        "path",
        "command",
        "pattern",
        "url",
        "query",
        "description",
    ]
    .iter()
    .find_map(|k| input.get(*k).and_then(Value::as_str));
    let s = pick.unwrap_or(name);
    truncate(s, 120)
}

fn truncate(s: &str, max_chars: usize) -> String {
    let first_line = s.lines().next().unwrap_or("");
    if first_line.chars().count() <= max_chars && first_line.len() == s.len() {
        return s.to_owned();
    }
    let cut: String = first_line.chars().take(max_chars).collect();
    format!("{cut}…")
}

/// Kết quả một lượt.
#[derive(Debug, Default)]
pub struct TurnOutcome {
    pub session_id: Option<String>,
    pub cancelled: bool,
}

/// Chạy một lượt Claude Code, đẩy tin nhắn ra `out` khi có.
pub async fn run_turn(
    cfg: &Config,
    reply_to: &str,
    text: &str,
    resume: Option<&str>,
    out: &UnboundedSender<Message>,
    cancel: oneshot::Receiver<()>,
) -> TurnOutcome {
    let mut cmd = Command::new(&cfg.claude_bin);
    cmd.args(build_args(cfg, resume))
        .current_dir(&cfg.project_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let fail = |msg: String| {
        let _ = out.send(Message::TurnDone {
            reply_to: reply_to.into(),
            session_id: resume.map(str::to_owned),
            is_error: true,
            result: Some(msg),
        });
    };

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            fail(format!(
                "Không chạy được '{}': {e}. Kiểm tra Claude Code đã cài và CLAUDE_BIN.",
                cfg.claude_bin
            ));
            return TurnOutcome {
                session_id: resume.map(str::to_owned),
                cancelled: false,
            };
        }
    };

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(text.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let stdout = child.stdout.take().expect("stdout được pipe");
    let mut stderr = child.stderr.take().expect("stderr được pipe");
    let stderr_task = tokio::spawn(async move {
        let mut buf = String::new();
        let _ = stderr.read_to_string(&mut buf).await;
        buf
    });

    let mut lines = BufReader::new(stdout).lines();
    let mut outcome = TurnOutcome {
        session_id: resume.map(str::to_owned),
        cancelled: false,
    };
    let mut done_sent = false;
    tokio::pin!(cancel);

    loop {
        tokio::select! {
            _ = &mut cancel => {
                let _ = child.kill().await;
                outcome.cancelled = true;
                let _ = out.send(Message::TurnDone {
                    reply_to: reply_to.into(),
                    session_id: outcome.session_id.clone(),
                    is_error: true,
                    result: Some("Đã dừng theo yêu cầu".into()),
                });
                return outcome;
            }
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { break };
                for ev in parse_line(&line) {
                    match ev {
                        ClaudeEvent::SessionStarted(id) => outcome.session_id = Some(id),
                        ClaudeEvent::Delta(t) => {
                            let _ = out.send(Message::AssistantDelta { reply_to: reply_to.into(), text: t });
                        }
                        ClaudeEvent::Text(t) => {
                            let _ = out.send(Message::AssistantMessage { reply_to: reply_to.into(), text: t });
                        }
                        ClaudeEvent::ToolUse { name, summary } => {
                            let _ = out.send(Message::ToolUse { reply_to: reply_to.into(), name, summary });
                        }
                        ClaudeEvent::Done { session_id, is_error, result } => {
                            if session_id.is_some() {
                                outcome.session_id = session_id;
                            }
                            done_sent = true;
                            let _ = out.send(Message::TurnDone {
                                reply_to: reply_to.into(),
                                session_id: outcome.session_id.clone(),
                                is_error,
                                result,
                            });
                        }
                    }
                }
            }
        }
    }

    let status = child.wait().await;
    let stderr_text = stderr_task.await.unwrap_or_default();
    if !done_sent {
        let tail: String = stderr_text
            .lines()
            .rev()
            .take(5)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect::<Vec<_>>()
            .join("\n");
        fail(format!(
            "Claude Code kết thúc mà không trả kết quả ({}). {tail}",
            status
                .map(|s| s.to_string())
                .unwrap_or_else(|e| e.to_string())
        ));
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cfg() -> Config {
        Config {
            relay_url: "ws://x/ws".into(),
            token: "t".repeat(16),
            project_dir: std::env::temp_dir(),
            claude_bin: "claude".into(),
            permission_mode: None,
        }
    }

    #[test]
    fn args_basic_and_resume() {
        let mut c = cfg();
        assert_eq!(
            build_args(&c, None),
            [
                "-p",
                "--output-format",
                "stream-json",
                "--verbose",
                "--include-partial-messages"
            ]
        );
        c.permission_mode = Some("acceptEdits".into());
        let a = build_args(&c, Some("abc"));
        assert!(a.windows(2).any(|w| w == ["--resume", "abc"]));
        assert!(a
            .windows(2)
            .any(|w| w == ["--permission-mode", "acceptEdits"]));
    }

    #[test]
    fn parses_init() {
        let l = json!({"type":"system","subtype":"init","session_id":"s1","tools":[]}).to_string();
        assert_eq!(
            parse_line(&l),
            vec![ClaudeEvent::SessionStarted("s1".into())]
        );
    }

    #[test]
    fn parses_text_delta() {
        let l = json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,
            "delta":{"type":"text_delta","text":"Chào"}}})
        .to_string();
        assert_eq!(parse_line(&l), vec![ClaudeEvent::Delta("Chào".into())]);
    }

    #[test]
    fn parses_assistant_text_and_tool() {
        let l = json!({"type":"assistant","message":{"content":[
            {"type":"text","text":"Mình xem file."},
            {"type":"tool_use","id":"t1","name":"Read","input":{"file_path":"src/main.rs"}}
        ]}})
        .to_string();
        assert_eq!(
            parse_line(&l),
            vec![
                ClaudeEvent::Text("Mình xem file.".into()),
                ClaudeEvent::ToolUse {
                    name: "Read".into(),
                    summary: "src/main.rs".into()
                },
            ]
        );
    }

    #[test]
    fn parses_result() {
        let l = json!({"type":"result","subtype":"success","is_error":false,
            "result":"Xong","session_id":"s1","total_cost_usd":0.01})
        .to_string();
        assert_eq!(
            parse_line(&l),
            vec![ClaudeEvent::Done {
                session_id: Some("s1".into()),
                is_error: false,
                result: Some("Xong".into())
            }]
        );
    }

    #[test]
    fn ignores_noise() {
        assert!(parse_line("not json").is_empty());
        assert!(parse_line(r#"{"type":"user","message":{}}"#).is_empty());
        assert!(
            parse_line(r#"{"type":"stream_event","event":{"type":"message_start"}}"#).is_empty()
        );
    }

    #[test]
    fn summary_truncates_long_commands() {
        let long = "x".repeat(300);
        let s = tool_summary("Bash", &json!({ "command": long }));
        assert_eq!(s.chars().count(), 121);
        assert!(s.ends_with('…'));
        assert_eq!(tool_summary("TodoWrite", &json!({})), "TodoWrite");
        assert_eq!(tool_summary("Bash", &json!({"command":"ls\nrm"})), "ls…");
    }
}
