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
