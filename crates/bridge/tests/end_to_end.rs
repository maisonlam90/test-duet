//! Điện thoại -> relay -> bridge -> "claude" giả -> điện thoại.
//! Script giả in ra các dòng stream-json giống Claude Code thật.
#![cfg(unix)]

use std::{os::unix::fs::PermissionsExt, time::Duration};

use duet_bridge::{config::Config, Bridge};
use duet_protocol::{Message, AUTH_HEADER, ROLE_HEADER};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message as WsMessage},
};

const TOKEN: &str = "e2e-token-1234567890";

const FAKE_CLAUDE: &str = r#"#!/bin/sh
PROMPT=$(cat)
echo '{"type":"system","subtype":"init","session_id":"sess-42"}'
echo '{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"Bạn hỏi: "}}}'
printf '{"type":"assistant","message":{"content":[{"type":"text","text":"Bạn hỏi: %s"},{"type":"tool_use","name":"Read","input":{"file_path":"README.md"}}]}}\n' "$PROMPT"
# Ghi lại tham số để kiểm tra --resume ở lượt sau
echo "$@" >> "$0.args"
echo '{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"sess-42"}'
"#;

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn recv(ws: &mut Ws) -> Message {
    loop {
        let f = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("hết giờ")
            .unwrap()
            .unwrap();
        if let WsMessage::Text(t) = f {
            return Message::from_json(&t).unwrap();
        }
    }
}

#[tokio::test]
async fn phone_message_runs_claude_and_streams_back() {
    let dir = std::env::temp_dir().join(format!("duet-e2e-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let fake = dir.join("fake-claude.sh");
    std::fs::write(&fake, FAKE_CLAUDE).unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, duet_relay::app(TOKEN.into()))
            .await
            .unwrap();
    });

    let bridge = Bridge::new(Config {
        relay_url: url.clone(),
        token: TOKEN.into(),
        project_dir: dir.clone(),
        claude_bin: fake.to_string_lossy().into_owned(),
        permission_mode: None,
    });
    tokio::spawn(async move { bridge.run_forever().await });

    let mut req = url.as_str().into_client_request().unwrap();
    req.headers_mut()
        .insert(AUTH_HEADER, format!("Bearer {TOKEN}").parse().unwrap());
    req.headers_mut()
        .insert(ROLE_HEADER, "client".parse().unwrap());
    let (mut phone, _) = connect_async(req).await.unwrap();

    // Chờ bridge online.
    loop {
        if let Message::BridgeStatus { online: true, .. } = recv(&mut phone).await {
            break;
        }
    }

    for (round, id) in ["m1", "m2"].iter().enumerate() {
        let msg = Message::UserMessage {
            id: id.to_string(),
            text: "xin chào".into(),
        };
        phone
            .send(WsMessage::Text(msg.to_json().into()))
            .await
            .unwrap();

        let mut got = Vec::new();
        loop {
            let m = recv(&mut phone).await;
            let done = matches!(m, Message::TurnDone { .. });
            got.push(m);
            if done {
                break;
            }
        }
        assert!(
            got.contains(&Message::AssistantDelta {
                reply_to: id.to_string(),
                text: "Bạn hỏi: ".into()
            }),
            "vòng {round}: {got:?}"
        );
        assert!(got.contains(&Message::AssistantMessage {
            reply_to: id.to_string(),
            text: "Bạn hỏi: xin chào".into()
        }));
        assert!(got.contains(&Message::ToolUse {
            reply_to: id.to_string(),
            name: "Read".into(),
            summary: "README.md".into()
        }));
        assert!(got.contains(&Message::TurnDone {
            reply_to: id.to_string(),
            session_id: Some("sess-42".into()),
            is_error: false,
            result: Some("ok".into()),
        }));
        // Chờ bridge hết bận trước vòng sau.
        loop {
            if let Message::BridgeStatus { busy: false, .. } = recv(&mut phone).await {
                break;
            }
        }
    }

    let args = std::fs::read_to_string(dir.join("fake-claude.sh.args")).unwrap();
    let lines: Vec<&str> = args.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(!lines[0].contains("--resume"));
    assert!(
        lines[1].contains("--resume sess-42"),
        "lượt 2 phải nối session: {}",
        lines[1]
    );
    let _ = std::fs::remove_dir_all(&dir);
}
