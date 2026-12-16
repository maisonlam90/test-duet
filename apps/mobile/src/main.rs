//! App điện thoại: nhập địa chỉ relay và mã ghép nối, rồi nhắn tin với
//! Claude Code đang chạy trên máy tính.

use dioxus::prelude::*;
use duet_client_core::{connect, ChatState, Connection, ItemKind};
use duet_protocol::Message;
use futures_util::StreamExt;

/// CSS nhúng thẳng vào app để không phụ thuộc cách đóng gói asset.
const STYLE: &str = include_str!("../assets/main.css");

/// Địa chỉ relay mặc định; có thể đặt lúc build bằng biến DUET_RELAY_URL.
const DEFAULT_RELAY_URL: &str = match option_env!("DUET_RELAY_URL") {
    Some(u) => u,
    None => "ws://192.168.1.10:8787/ws",
};

fn main() {
    dioxus::launch(App);
}

#[derive(Clone, Copy, PartialEq)]
enum Link {
    Off,
    Connecting,
    On,
}

enum Cmd {
    Connect { url: String, token: String },
    Send(String),
    Cancel,
    NewSession,
    Disconnect,
}

enum Event {
    Cmd(Option<Cmd>),
    Net(Option<Message>),
}

#[component]
fn App() -> Element {
    let mut chat = use_signal(ChatState::new);
    let mut link = use_signal(|| Link::Off);

    let worker = use_coroutine(move |mut cmds: UnboundedReceiver<Cmd>| async move {
        let mut conn: Option<Connection> = None;
        loop {
            let event = match conn.as_mut() {
                Some(c) => tokio::select! {
                    cmd = cmds.next() => Event::Cmd(cmd),
                    msg = c.rx.recv() => Event::Net(msg),
                },
                None => Event::Cmd(cmds.next().await),
            };
            let send = |conn: &Option<Connection>, m: Message| {
                if let Some(c) = conn {
                    let _ = c.tx.send(m);
                }
            };
            match event {
                Event::Cmd(None) => break,
                Event::Cmd(Some(Cmd::Connect { url, token })) => {
                    link.set(Link::Connecting);
                    match connect(&url, &token).await {
                        Ok(c) => {
                            conn = Some(c);
                            // Bỏ các lỗi kết nối cũ khỏi khung chat.
                            chat.write().items.retain(|i| i.kind != ItemKind::Error);
                            link.set(Link::On);
                        }
                        Err(e) => {
                            chat.write().local_error(format!("{e:#}"));
                            link.set(Link::Off);
                        }
                    }
                }
                Event::Cmd(Some(Cmd::Send(text))) => {
                    let msg = chat.write().send_user(&text);
                    if let Some(m) = msg {
                        send(&conn, m);
                    }
                }
                Event::Cmd(Some(Cmd::Cancel)) => send(&conn, Message::Cancel),
                Event::Cmd(Some(Cmd::NewSession)) => {
                    chat.write().clear();
                    send(&conn, Message::NewSession);
                }
                Event::Cmd(Some(Cmd::Disconnect)) => {
                    conn = None;
                    link.set(Link::Off);
                }
                Event::Net(Some(m)) => chat.write().apply(&m),
                Event::Net(None) => {
                    conn = None;
                    link.set(Link::Off);
                    let mut c = chat.write();
                    c.bridge_online = false;
                    c.local_error("Mất kết nối tới relay");
                }
            }
        }
    });

    rsx! {
        style { {STYLE} }
        if link() == Link::On {
            ChatScreen {
                chat,
                on_cmd: move |c| worker.send(c),
            }
        } else {
            SetupScreen {
                connecting: link() == Link::Connecting,
                last_error: chat.read().items.last().filter(|i| i.kind == ItemKind::Error).map(|i| i.text.clone()),
                on_connect: move |(url, token)| worker.send(Cmd::Connect { url, token }),
            }
        }
    }
}

#[component]
fn SetupScreen(
    connecting: bool,
    last_error: Option<String>,
    on_connect: EventHandler<(String, String)>,
) -> Element {
    let mut url = use_signal(|| DEFAULT_RELAY_URL.to_string());
    let mut token = use_signal(String::new);
    let can_connect = !connecting && !url().trim().is_empty() && !token().trim().is_empty();

    rsx! {
        div { class: "setup",
            h1 { "Duet ↔ Claude Code" }
            p { class: "hint", "Nhập địa chỉ relay và mã ghép nối (DUET_TOKEN) giống trên máy tính." }
            label { "Địa chỉ relay" }
            input {
                value: "{url}",
                placeholder: "ws://192.168.1.10:8787/ws",
                oninput: move |e| url.set(e.value()),
            }
            label { "Mã ghép nối" }
            input {
                r#type: "password",
                value: "{token}",
                oninput: move |e| token.set(e.value()),
            }
            button {
                disabled: !can_connect,
                onclick: move |_| on_connect.call((url(), token())),
                if connecting { "Đang kết nối…" } else { "Kết nối" }
            }
            if let Some(err) = last_error {
                p { class: "error", "{err}" }
            }
        }
    }
}

#[component]
fn ChatScreen(chat: Signal<ChatState>, on_cmd: EventHandler<Cmd>) -> Element {
    let mut input = use_signal(String::new);
    let state = chat.read();
    let online = state.bridge_online;
    let busy = state.busy;
    let title = state
        .project
        .clone()
        .unwrap_or_else(|| "Claude Code".into());
    let status = match (online, busy) {
        (false, _) => "máy tính offline",
        (true, true) => "đang trả lời…",
        (true, false) => "sẵn sàng",
    };
    let mut submit = move || {
        let text = input();
        if !text.trim().is_empty() {
            on_cmd.call(Cmd::Send(text));
            input.set(String::new());
        }
    };

    rsx! {
        div { class: "chat",
            header {
                div {
                    div { class: "title", "{title}" }
                    div { class: if online { "status on" } else { "status off" }, "{status}" }
                }
                div { class: "actions",
                    button { onclick: move |_| on_cmd.call(Cmd::NewSession), disabled: busy, "Mới" }
                    button { onclick: move |_| on_cmd.call(Cmd::Disconnect), "Thoát" }
                }
            }
            // column-reverse giữ khung chat luôn cuộn ở cuối.
            div { class: "messages",
                for item in state.items.iter().rev() {
                    div {
                        key: "{item.key}",
                        class: match item.kind {
                            ItemKind::User => "bubble user",
                            ItemKind::Assistant => "bubble assistant",
                            ItemKind::Tool => "bubble tool",
                            ItemKind::Error => "bubble error",
                        },
                        "{item.text}"
                        if item.streaming { span { class: "cursor", "▍" } }
                    }
                }
            }
            footer {
                textarea {
                    value: "{input}",
                    placeholder: if online { "Nhắn cho Claude Code…" } else { "Máy tính chưa kết nối" },
                    disabled: !online,
                    oninput: move |e| input.set(e.value()),
                }
                if busy {
                    button { class: "stop", onclick: move |_| on_cmd.call(Cmd::Cancel), "Dừng" }
                } else {
                    button {
                        disabled: !online || input().trim().is_empty(),
                        onclick: move |_| submit(),
                        "Gửi"
                    }
                }
            }
        }
    }
}
