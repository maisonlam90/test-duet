use std::time::Duration;

use duet_protocol::{Message, AUTH_HEADER, ROLE_HEADER};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message as WsMessage},
    MaybeTlsStream, WebSocketStream,
};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
const TOKEN: &str = "test-token-1234567890";

async fn start() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, duet_relay::app(TOKEN.into()))
            .await
            .unwrap();
    });
    format!("ws://{addr}/ws")
}

async fn connect(
    url: &str,
    token: &str,
    role: &str,
) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut()
        .insert(AUTH_HEADER, format!("Bearer {token}").parse().unwrap());
    req.headers_mut().insert(ROLE_HEADER, role.parse().unwrap());
    connect_async(req).await.map(|(ws, _)| ws)
}

async fn recv(ws: &mut Ws) -> Message {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("hết thời gian chờ")
            .unwrap()
            .unwrap();
        if let WsMessage::Text(t) = frame {
            return Message::from_json(&t).unwrap();
        }
    }
}

async fn send(ws: &mut Ws, m: &Message) {
    ws.send(WsMessage::Text(m.to_json().into())).await.unwrap();
}

#[tokio::test]
async fn wrong_token_is_rejected() {
    let url = start().await;
    assert!(connect(&url, "sai-ma", "client").await.is_err());
}

#[tokio::test]
async fn client_sees_offline_then_gets_error_without_bridge() {
    let url = start().await;
    let mut phone = connect(&url, TOKEN, "client").await.unwrap();
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: false, .. }
    ));
    send(
        &mut phone,
        &Message::UserMessage {
            id: "m1".into(),
            text: "hi".into(),
        },
    )
    .await;
    match recv(&mut phone).await {
        Message::Error { reply_to, .. } => assert_eq!(reply_to.as_deref(), Some("m1")),
        other => panic!("mong Error, nhận {other:?}"),
    }
}

#[tokio::test]
async fn messages_flow_both_ways() {
    let url = start().await;
    let mut phone = connect(&url, TOKEN, "client").await.unwrap();
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: false, .. }
    ));

    let mut bridge = connect(&url, TOKEN, "bridge").await.unwrap();
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: true, .. }
    ));

    let user = Message::UserMessage {
        id: "m1".into(),
        text: "xin chào".into(),
    };
    send(&mut phone, &user).await;
    assert_eq!(recv(&mut bridge).await, user);

    let reply = Message::AssistantMessage {
        reply_to: "m1".into(),
        text: "chào bạn".into(),
    };
    send(&mut bridge, &reply).await;
    assert_eq!(recv(&mut phone).await, reply);

    // Bridge không được giả tin nhắn của người dùng.
    send(
        &mut bridge,
        &Message::UserMessage {
            id: "x".into(),
            text: "giả".into(),
        },
    )
    .await;
    send(
        &mut bridge,
        &Message::Error {
            reply_to: None,
            message: "mốc".into(),
        },
    )
    .await;
    assert!(matches!(recv(&mut phone).await, Message::Error { message, .. } if message == "mốc"));

    drop(bridge);
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: false, .. }
    ));
}

async fn start_with(options: duet_relay::Options) -> (String, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, duet_relay::app_with(TOKEN.into(), options))
            .await
            .unwrap();
    });
    (format!("ws://{addr}/ws"), format!("http://{addr}/"))
}

/// Kết nối như trình duyệt: không header, gửi `auth` đầu tiên.
async fn connect_browser(url: &str, token: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    send(
        &mut ws,
        &Message::Auth {
            token: token.into(),
            role: duet_protocol::Role::Client,
        },
    )
    .await;
    ws
}

#[tokio::test]
async fn browser_first_frame_auth_works() {
    let url = start().await;
    let mut phone = connect_browser(&url, TOKEN).await;
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: false, .. }
    ));
}

#[tokio::test]
async fn browser_wrong_token_gets_error_and_close() {
    let url = start().await;
    let mut phone = connect_browser(&url, "sai-ma-ghep-noi").await;
    assert!(
        matches!(recv(&mut phone).await, Message::Error { message, .. } if message == "Sai mã ghép nối")
    );
    let next = tokio::time::timeout(Duration::from_secs(5), phone.next())
        .await
        .unwrap();
    assert!(matches!(
        next,
        None | Some(Ok(WsMessage::Close(_))) | Some(Err(_))
    ));
}

#[tokio::test]
async fn browser_must_auth_before_anything_else() {
    let url = start().await;
    let (mut ws, _) = connect_async(url.as_str()).await.unwrap();
    send(
        &mut ws,
        &Message::UserMessage {
            id: "1".into(),
            text: "chen ngang".into(),
        },
    )
    .await;
    assert!(
        matches!(recv(&mut ws).await, Message::Error { message, .. } if message == "Sai mã ghép nối")
    );
}

#[tokio::test]
async fn web_client_is_served_at_root() {
    let (_, http) = start_with(duet_relay::Options::default()).await;
    let addr = http.trim_start_matches("http://").trim_end_matches('/');
    let mut stream = TcpStream::connect(addr).await.unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(
            format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut body = String::new();
    stream.read_to_string(&mut body).await.unwrap();
    assert!(body.starts_with("HTTP/1.1 200"));
    assert!(body.contains("Duet ↔ Claude Code"));
}

#[tokio::test]
async fn demo_mode_answers_without_bridge() {
    let (url, _) = start_with(duet_relay::Options { demo: true }).await;
    let mut phone = connect_browser(&url, TOKEN).await;
    assert!(matches!(
        recv(&mut phone).await,
        Message::BridgeStatus { online: true, .. }
    ));
    send(
        &mut phone,
        &Message::UserMessage {
            id: "d1".into(),
            text: "thử".into(),
        },
    )
    .await;

    let mut text = String::new();
    let mut final_text = None;
    loop {
        match recv(&mut phone).await {
            Message::AssistantDelta { text: t, .. } => text.push_str(&t),
            Message::AssistantMessage { text: t, .. } => final_text = Some(t),
            Message::TurnDone {
                reply_to, is_error, ..
            } => {
                assert_eq!(reply_to, "d1");
                assert!(!is_error);
                break;
            }
            _ => {}
        }
    }
    let final_text = final_text.unwrap();
    assert_eq!(text, final_text);
    assert!(final_text.contains("“thử”"));

    // Khi bridge thật kết nối, tin nhắn đi tới bridge chứ không trả lời giả lập nữa.
    let mut bridge = connect(&url, TOKEN, "bridge").await.unwrap();
    loop {
        if let Message::BridgeStatus {
            online: true,
            project: None,
            ..
        } = recv(&mut phone).await
        {
            break;
        }
    }
    let real = Message::UserMessage {
        id: "r1".into(),
        text: "thật".into(),
    };
    send(&mut phone, &real).await;
    assert_eq!(recv(&mut bridge).await, real);
}
