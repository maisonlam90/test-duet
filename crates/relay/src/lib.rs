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
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use duet_protocol::{
    bearer_token, token_matches, Message, Role, AUTH_HEADER, ROLE_HEADER, WS_PATH,
};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{broadcast, mpsc};

mod demo;

/// Trang chat cho trình duyệt, phục vụ ở `/`.
pub const WEB_CLIENT_HTML: &str = include_str!("../../../web/index.html");

/// Thời gian chờ tin nhắn `auth` đầu tiên từ trình duyệt.
const AUTH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Tùy chọn của relay.
#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    /// Khi chưa có bridge, relay tự trả lời giả lập để thử giao diện.
    pub demo: bool,
}

/// Giới hạn kích thước một tin nhắn (byte).
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub struct AppState {
    token: Arc<String>,
    demo: bool,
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

    fn demo_status(busy: bool) -> String {
        Message::BridgeStatus {
            online: true,
            busy,
            project: Some(demo::PROJECT_NAME.into()),
        }
        .to_json()
    }

    fn has_bridge(&self) -> bool {
        self.bridge.lock().unwrap().is_some()
    }

    fn current_status(&self, demo: bool) -> String {
        if !self.has_bridge() {
            return if demo {
                Self::demo_status(false)
            } else {
                Self::offline_status()
            };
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
    app_with(token, Options::default())
}

/// Như [`app`], kèm tùy chọn.
pub fn app_with(token: String, options: Options) -> Router {
    assert!(!token.is_empty(), "DUET_TOKEN không được rỗng");
    let (to_clients, _) = broadcast::channel(512);
    let state = AppState {
        token: Arc::new(token),
        demo: options.demo,
        hub: Arc::new(Hub {
            next_id: AtomicU64::new(1),
            bridge: Mutex::new(None),
            last_status: Mutex::new(None),
            to_clients,
        }),
    };
    Router::new()
        .route("/", get(web_client))
        .route("/health", get(|| async { "ok" }))
        .route(WS_PATH, get(ws_handler))
        .with_state(state)
}

async fn web_client() -> impl IntoResponse {
    ([(header::CACHE_CONTROL, "no-cache")], Html(WEB_CLIENT_HTML))
}

async fn ws_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let ws = ws.max_message_size(MAX_MESSAGE_BYTES);
    let header_token = headers.get(AUTH_HEADER).and_then(|v| v.to_str().ok());

    // Không có header: trình duyệt sẽ gửi tin `auth` ngay sau khi kết nối.
    let Some(header_token) = header_token else {
        return ws.on_upgrade(move |mut socket| async move {
            match first_frame_auth(&mut socket, &state.token).await {
                Some(role) => serve(socket, role, state).await,
                None => {
                    let err = Message::Error {
                        reply_to: None,
                        message: "Sai mã ghép nối".into(),
                    };
                    let _ = socket.send(WsMessage::Text(err.to_json().into())).await;
                    let _ = socket.close().await;
                }
            }
        });
    };

    let authorized = bearer_token(header_token).is_some_and(|t| token_matches(&state.token, t));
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
    ws.on_upgrade(move |socket| serve(socket, role, state))
}

async fn serve(socket: WebSocket, role: Role, state: AppState) {
    match role {
        Role::Bridge => handle_bridge(socket, state.hub, state.demo).await,
        Role::Client => handle_client(socket, state.hub, state.demo).await,
    }
}

/// Đọc tin nhắn đầu tiên, phải là `auth` với mã đúng.
async fn first_frame_auth(socket: &mut WebSocket, token: &str) -> Option<Role> {
    let frame = tokio::time::timeout(AUTH_TIMEOUT, socket.recv())
        .await
        .ok()??
        .ok()?;
    let WsMessage::Text(text) = frame else {
        return None;
    };
    match Message::from_json(&text).ok()? {
        Message::Auth { token: given, role } if token_matches(token, &given) => Some(role),
        _ => None,
    }
}

async fn handle_bridge(socket: WebSocket, hub: Arc<Hub>, demo: bool) {
    let id = hub.next_id.fetch_add(1, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    // Bridge mới thay bridge cũ (nếu có).
    *hub.bridge.lock().unwrap() = Some((id, tx));
    *hub.last_status.lock().unwrap() = None;
    let _ = hub.to_clients.send(hub.current_status(demo));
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
        let _ = hub.to_clients.send(hub.current_status(demo));
    }
    tracing::info!(id, "bridge đã ngắt");
}

async fn handle_client(socket: WebSocket, hub: Arc<Hub>, demo: bool) {
    let (mut sink, mut stream) = socket.split();
    let mut from_bridge = hub.to_clients.subscribe();
    let (direct_tx, mut direct_rx) = mpsc::unbounded_channel::<String>();
    let _ = direct_tx.send(hub.current_status(demo));
    let mut demo_run: Option<tokio::task::JoinHandle<()>> = None;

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
        let parsed = Message::from_json(&text);
        if demo && !hub.has_bridge() {
            if let Ok(msg) = &parsed {
                if msg.is_client_to_bridge() {
                    demo::handle(msg, &direct_tx, &mut demo_run);
                    continue;
                }
            }
        }
        let reply = match parsed {
            Ok(Message::Ping) => Some(hub.current_status(demo)),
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
    if let Some(run) = demo_run {
        run.abort();
    }
    writer.abort();
}
