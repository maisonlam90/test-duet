use std::time::Duration;

use duet_protocol::Message;

#[tokio::test]
async fn client_connects_and_sees_offline_bridge() {
    let token = "client-core-token-123456";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, duet_relay::app(token.into()))
            .await
            .unwrap();
    });

    assert!(duet_client_core::connect(&url, "sai").await.is_err());

    let mut conn = duet_client_core::connect(&url, token).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), conn.rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first, Message::BridgeStatus { online: false, .. }));

    let mut state = duet_client_core::ChatState::new();
    let m = state.send_user("có ai không").unwrap();
    conn.tx.send(m).unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(5), conn.rx.recv())
        .await
        .unwrap()
        .unwrap();
    state.apply(&reply);
    assert_eq!(
        state.items.last().unwrap().kind,
        duet_client_core::ItemKind::Error
    );
}
