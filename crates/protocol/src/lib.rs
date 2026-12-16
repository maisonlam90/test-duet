//! Giao thức tin nhắn giữa app mobile, relay và bridge.
//!
//! Mọi khung WebSocket là JSON dạng text, có trường `type` để phân loại.

use serde::{Deserialize, Serialize};

/// Đường dẫn WebSocket trên relay.
pub const WS_PATH: &str = "/ws";
/// Header chứa mã ghép nối (`Bearer <token>`).
pub const AUTH_HEADER: &str = "authorization";
/// Header cho biết bên kết nối là `bridge` hay `client`.
pub const ROLE_HEADER: &str = "x-duet-role";

/// Vai trò của một kết nối tới relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Tiến trình chạy trên máy tính, gọi Claude Code.
    Bridge,
    /// App trên điện thoại.
    Client,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Bridge => "bridge",
            Role::Client => "client",
        }
    }

    pub fn parse(s: &str) -> Option<Role> {
        match s.trim().to_ascii_lowercase().as_str() {
            "bridge" => Some(Role::Bridge),
            "client" => Some(Role::Client),
            _ => None,
        }
    }
}

/// Một tin nhắn trên đường truyền.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// Đăng nhập bằng tin nhắn đầu tiên, cho trình duyệt (không gửi được header).
    Auth { token: String, role: Role },

    // ---- điện thoại -> bridge ----
    /// Người dùng gửi một câu cho Claude Code.
    UserMessage { id: String, text: String },
    /// Bắt đầu cuộc trò chuyện mới (bỏ session cũ).
    NewSession,
    /// Dừng lượt đang chạy.
    Cancel,
    /// Hỏi trạng thái bridge.
    Ping,

    // ---- bridge/relay -> điện thoại ----
    /// Trạng thái của bridge (relay gửi `online=false` khi bridge rớt).
    BridgeStatus {
        online: bool,
        busy: bool,
        project: Option<String>,
    },
    /// Một đoạn chữ đang được Claude viết dở.
    AssistantDelta { reply_to: String, text: String },
    /// Một khối chữ hoàn chỉnh của Claude.
    AssistantMessage { reply_to: String, text: String },
    /// Claude đang dùng một công cụ (đọc file, chạy lệnh...).
    ToolUse {
        reply_to: String,
        name: String,
        summary: String,
    },
    /// Lượt trả lời đã xong.
    TurnDone {
        reply_to: String,
        session_id: Option<String>,
        is_error: bool,
        result: Option<String>,
    },
    /// Lỗi gửi cho điện thoại.
    Error {
        reply_to: Option<String>,
        message: String,
    },
}

impl Message {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("Message luôn serialize được")
    }

    pub fn from_json(s: &str) -> Result<Message, serde_json::Error> {
        serde_json::from_str(s)
    }

    /// Tin nhắn này có được phép đi từ điện thoại lên bridge không.
    pub fn is_client_to_bridge(&self) -> bool {
        matches!(
            self,
            Message::UserMessage { .. } | Message::NewSession | Message::Cancel | Message::Ping
        )
    }

    /// Tin nhắn này có được phép đi từ bridge xuống điện thoại không.
    pub fn is_bridge_to_client(&self) -> bool {
        matches!(
            self,
            Message::BridgeStatus { .. }
                | Message::AssistantDelta { .. }
                | Message::AssistantMessage { .. }
                | Message::ToolUse { .. }
                | Message::TurnDone { .. }
                | Message::Error { .. }
        )
    }
}

/// So sánh mã ghép nối trong thời gian không phụ thuộc vị trí khác nhau.
pub fn token_matches(expected: &str, given: &str) -> bool {
    let a = expected.as_bytes();
    let b = given.as_bytes();
    if a.is_empty() || a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Lấy token từ giá trị header `Authorization: Bearer <token>`.
pub fn bearer_token(header_value: &str) -> Option<&str> {
    let v = header_value.trim();
    let rest = v
        .strip_prefix("Bearer ")
        .or_else(|| v.strip_prefix("bearer "))?;
    let t = rest.trim();
    (!t.is_empty()).then_some(t)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_message_roundtrip_uses_type_tag() {
        let m = Message::UserMessage {
            id: "1".into(),
            text: "xin chào".into(),
        };
        let json = m.to_json();
        assert!(json.contains(r#""type":"user_message""#));
        assert_eq!(Message::from_json(&json).unwrap(), m);
    }

    #[test]
    fn unit_variant_parses() {
        assert_eq!(
            Message::from_json(r#"{"type":"new_session"}"#).unwrap(),
            Message::NewSession
        );
    }

    #[test]
    fn unknown_type_is_rejected() {
        assert!(Message::from_json(r#"{"type":"rm_rf"}"#).is_err());
    }

    #[test]
    fn direction_rules() {
        assert!(Message::Cancel.is_client_to_bridge());
        assert!(!Message::Cancel.is_bridge_to_client());
        let delta = Message::AssistantDelta {
            reply_to: "1".into(),
            text: "a".into(),
        };
        assert!(delta.is_bridge_to_client());
    }

    #[test]
    fn auth_is_neither_direction() {
        let a = Message::from_json(r#"{"type":"auth","token":"x","role":"client"}"#).unwrap();
        assert!(!a.is_client_to_bridge());
        assert!(!a.is_bridge_to_client());
    }

    #[test]
    fn token_compare() {
        assert!(token_matches("abc123", "abc123"));
        assert!(!token_matches("abc123", "abc124"));
        assert!(!token_matches("abc123", "abc"));
        assert!(!token_matches("", ""));
    }

    #[test]
    fn bearer_parsing() {
        assert_eq!(bearer_token("Bearer xyz"), Some("xyz"));
        assert_eq!(bearer_token("  Bearer   xyz  "), Some("xyz"));
        assert_eq!(bearer_token("Basic xyz"), None);
        assert_eq!(bearer_token("Bearer "), None);
    }

    #[test]
    fn role_parsing() {
        assert_eq!(Role::parse("Bridge"), Some(Role::Bridge));
        assert_eq!(Role::parse("client"), Some(Role::Client));
        assert_eq!(Role::parse("admin"), None);
    }
}
