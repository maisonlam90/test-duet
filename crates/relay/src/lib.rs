//! Relay: nhận kết nối WebSocket từ một bridge và nhiều điện thoại,
//! chuyển tin nhắn giữa hai bên. Relay không lưu nội dung trò chuyện.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

use axum::{
    extract::{
        ws::{Message as WsMessage, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use duet_protocol::{
    bearer_token, token_matches, Message, Role, AUTH_HEADER, ROLE_HEADER, WS_PATH,
};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{broadcast, mpsc};

/// Giới hạn kích thước một tin nhắn (byte).
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub struct AppState {
    token: Arc<String>,
    hub: Arc<Hub>,
}

struct Hub {
    next_id: AtomicU64,
    bridge: Mutex<Option<(u64, mpsc::UnboundedSender<String>)>>,
    last_status: Mutex<Option<String>>,
    to_clients: broadcast::Sender<String>,
}

impl Hub {
    fn offline_status() -> String {
        Message::BridgeStatus {
            online: false,
            busy: false,
            project: None,
        }
        .to_json()
    }

    fn current_status(&self) -> String {
        if self.bridge.lock().unwrap().is_none() {
            return Self::offline_status();
        }
        self.last_status.lock().unwrap().clone().unwrap_or_else(|| {
            Message::BridgeStatus {
                online: true,
                busy: false,
                project: None,
            }
            .to_json()
        })
    }
}

/// Tạo router của relay với mã ghép nối cho trước.
pub fn app(token: String) -> Router {
    assert!(!token.is_empty(), "DUET_TOKEN không được rỗng");
    let (to_clients, _) = broadcast::channel(512);
    let state = AppState {
        token: Arc::new(token),
        hub: Arc::new(Hub {
            next_id: AtomicU64::new(1),
            bridge: Mutex::new(None),
            last_status: Mutex::new(None),
            to_clients,
        }),
    };
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(WS_PATH, get(ws_handler))
        .with_state(state)
}

async fn ws_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let authorized = headers
        .get(AUTH_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(bearer_token)
        .is_some_and(|t| token_matches(&state.token, t));
    if !authorized {
        return (StatusCode::UNAUTHORIZED, "sai mã ghép nối").into_response();
    }
    let Some(role) = headers
        .get(ROLE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(Role::parse)
    else {
        return (StatusCode::BAD_REQUEST, "thiếu header x-duet-role").into_response();
    };
    ws.max_message_size(MAX_MESSAGE_BYTES)
        .on_upgrade(move |socket| async move {
            match role {
                Role::Bridge => handle_bridge(socket, state.hub).await,
                Role::Client => handle_client(socket, state.hub).await,
            }
        })
}

async fn handle_bridge(socket: WebSocket, hub: Arc<Hub>) {
    let id = hub.next_id.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    // Bridge mới thay bridge cũ (nếu có).
    *hub.bridge.lock().unwrap() = Some((id, tx));
    *hub.last_status.lock().unwrap() = None;
    let _ = hub.to_clients.send(hub.current_status());
    tracing::info!(id, "bridge đã kết nối");

    let (mut sink, mut stream) = socket.split();
    let writer = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(WsMessage::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(frame)) = stream.next().await {
        let WsMessage::Text(text) = frame else {
            if matches!(frame, WsMessage::Close(_)) {
                break;
            }
            continue;
        };
        match Message::from_json(&text) {
            Ok(msg) if msg.is_bridge_to_client() => {
                if matches!(msg, Message::BridgeStatus { .. }) {
                    *hub.last_status.lock().unwrap() = Some(msg.to_json());
                }
                let _ = hub.to_clients.send(msg.to_json());
            }
            Ok(_) => tracing::warn!("bridge gửi tin nhắn sai chiều, bỏ qua"),
            Err(e) => tracing::warn!("bridge gửi JSON không hợp lệ: {e}"),
        }
    }

    writer.abort();
    let mut slot = hub.bridge.lock().unwrap();
    if slot.as_ref().is_some_and(|(cur, _)| *cur == id) {
        *slot = None;
        drop(slot);
        *hub.last_status.lock().unwrap() = None;
        let _ = hub.to_clients.send(Hub::offline_status());
    }
    tracing::info!(id, "bridge đã ngắt");
}

async fn handle_client(socket: WebSocket, hub: Arc<Hub>) {
    let (mut sink, mut stream) = socket.split();
    let mut from_bridge = hub.to_clients.subscribe();
    let (direct_tx, mut direct_rx) = mpsc::unbounded_channel::<String>();
    let _ = direct_tx.send(hub.current_status());

    let writer = tokio::spawn(async move {
        loop {
            let text = tokio::select! {
                Some(t) = direct_rx.recv() => t,
                r = from_bridge.recv() => match r {
                    Ok(t) => t,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                else => break,
            };
            if sink.send(WsMessage::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(frame)) = stream.next().await {
        let WsMessage::Text(text) = frame else {
            if matches!(frame, WsMessage::Close(_)) {
                break;
            }
            continue;
        };
        let reply = match Message::from_json(&text) {
            Ok(Message::Ping) => Some(hub.current_status()),
            Ok(msg) if msg.is_client_to_bridge() => {
                let bridge = hub
                    .bridge
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|(_, tx)| tx.clone());
                match bridge {
                    Some(tx) if tx.send(msg.to_json()).is_ok() => None,
                    _ => Some(
                        Message::Error {
                            reply_to: match &msg {
                                Message::UserMessage { id, .. } => Some(id.clone()),
                                _ => None,
                            },
                            message: "Máy tính chưa kết nối (bridge offline)".into(),
                        }
                        .to_json(),
                    ),
                }
            }
            Ok(_) => Some(
                Message::Error {
                    reply_to: None,
                    message: "Tin nhắn sai chiều".into(),
                }
                .to_json(),
            ),
            Err(_) => Some(
                Message::Error {
                    reply_to: None,
                    message: "JSON không hợp lệ".into(),
                }
                .to_json(),
            ),
        };
        if let Some(r) = reply {
            let _ = direct_tx.send(r);
        }
    }
    writer.abort();
}
