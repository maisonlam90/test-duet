//! Bridge: giữ kết nối tới relay, mỗi tin nhắn từ điện thoại thành một lượt
//! Claude Code trong thư mục dự án, nối tiếp cùng một session.

pub mod claude;
pub mod config;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use duet_protocol::{Message, AUTH_HEADER, ROLE_HEADER};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message as WsMessage},
};

use crate::config::Config;

#[derive(Default)]
struct State {
    session_id: Option<String>,
    busy: bool,
    cancel: Option<oneshot::Sender<()>>,
}

#[derive(Clone)]
pub struct Bridge {
    cfg: Arc<Config>,
    state: Arc<Mutex<State>>,
    out_tx: mpsc::UnboundedSender<Message>,
    out_rx: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Message>>>,
}

impl Bridge {
    pub fn new(cfg: Config) -> Bridge {
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        Bridge {
            cfg: Arc::new(cfg),
            state: Arc::new(Mutex::new(State::default())),
            out_tx,
            out_rx: Arc::new(tokio::sync::Mutex::new(out_rx)),
        }
    }

    fn status(&self) -> Message {
        Message::BridgeStatus {
            online: true,
            busy: self.state.lock().unwrap().busy,
            project: Some(self.cfg.project_name()),
        }
    }

    fn send(&self, m: Message) {
        let _ = self.out_tx.send(m);
    }

    /// Xử lý một tin nhắn từ điện thoại.
    pub fn handle(&self, msg: Message) {
        match msg {
            Message::Ping => self.send(self.status()),
            Message::Cancel => {
                if let Some(c) = self.state.lock().unwrap().cancel.take() {
                    let _ = c.send(());
                }
            }
            Message::NewSession => {
                let busy = {
                    let mut st = self.state.lock().unwrap();
                    if !st.busy {
                        st.session_id = None;
                    }
                    st.busy
                };
                if busy {
                    self.send(Message::Error {
                        reply_to: None,
                        message: "Đang chạy một lượt, hãy Dừng trước khi tạo cuộc trò chuyện mới"
                            .into(),
                    });
                } else {
                    tracing::info!("bắt đầu session mới");
                    self.send(self.status());
                }
            }
            Message::UserMessage { id, text } => self.start_turn(id, text),
            other => tracing::warn!("bỏ qua tin nhắn không dành cho bridge: {other:?}"),
        }
    }

    fn start_turn(&self, id: String, text: String) {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let resume = {
            let mut st = self.state.lock().unwrap();
            if st.busy {
                drop(st);
                self.send(Message::Error {
                    reply_to: Some(id),
                    message: "Claude Code đang trả lời câu trước, hãy chờ hoặc bấm Dừng".into(),
                });
                return;
            }
            st.busy = true;
            st.cancel = Some(cancel_tx);
            st.session_id.clone()
        };
        self.send(self.status());
        tracing::info!(%id, "lượt mới ({} ký tự)", text.chars().count());

        let me = self.clone();
        tokio::spawn(async move {
            let outcome = claude::run_turn(
                &me.cfg,
                &id,
                &text,
                resume.as_deref(),
                &me.out_tx,
                cancel_rx,
            )
            .await;
            {
                let mut st = me.state.lock().unwrap();
                st.busy = false;
                st.cancel = None;
                if outcome.session_id.is_some() {
                    st.session_id = outcome.session_id;
                }
            }
            me.send(me.status());
        });
    }

    /// Kết nối tới relay, tự kết nối lại khi rớt.
    pub async fn run_forever(&self) {
        let mut delay = Duration::from_secs(1);
        loop {
            match self.run_once().await {
                Ok(()) => {
                    tracing::warn!("mất kết nối relay");
                    delay = Duration::from_secs(1);
                }
                Err(e) => tracing::warn!("không kết nối được relay: {e:#}"),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    }

    /// Một phiên kết nối. Trả về `Ok` khi kết nối đóng bình thường.
    pub async fn run_once(&self) -> anyhow::Result<()> {
        let mut req = self.cfg.relay_url.as_str().into_client_request()?;
        req.headers_mut()
            .insert(AUTH_HEADER, format!("Bearer {}", self.cfg.token).parse()?);
        req.headers_mut().insert(ROLE_HEADER, "bridge".parse()?);
        let (ws, _) = connect_async(req).await.context("kết nối WebSocket")?;
        tracing::info!("đã kết nối relay {}", self.cfg.relay_url);
        let (mut sink, mut stream) = ws.split();

        sink.send(WsMessage::Text(self.status().to_json().into()))
            .await?;

        let out_rx = self.out_rx.clone();
        let mut writer = tokio::spawn(async move {
            let mut rx = out_rx.lock().await;
            while let Some(m) = rx.recv().await {
                if sink
                    .send(WsMessage::Text(m.to_json().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let result = loop {
            tokio::select! {
                _ = &mut writer => break Ok(()),
                frame = stream.next() => match frame {
                    Some(Ok(WsMessage::Text(t))) => match Message::from_json(&t) {
                        Ok(m) => self.handle(m),
                        Err(e) => tracing::warn!("JSON không hợp lệ từ relay: {e}"),
                    },
                    Some(Ok(WsMessage::Close(_))) | None => break Ok(()),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => break Err(e.into()),
                }
            }
        };
        writer.abort();
        result
    }
}
