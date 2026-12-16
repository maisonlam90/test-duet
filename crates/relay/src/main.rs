use anyhow::Context;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Đọc file .env trong thư mục hiện tại nếu có.
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let token = std::env::var("DUET_TOKEN").context("Chưa đặt biến môi trường DUET_TOKEN")?;
    anyhow::ensure!(token.len() >= 16, "DUET_TOKEN nên dài ít nhất 16 ký tự");
    let addr = std::env::var("RELAY_ADDR").unwrap_or_else(|_| "0.0.0.0:8787".into());
    let demo = std::env::args().any(|a| a == "--demo")
        || std::env::var("DUET_DEMO").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));

    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("Không mở được cổng {addr}"))?;
    tracing::info!("relay đang chạy tại ws://{addr}{}", duet_protocol::WS_PATH);
    tracing::info!("mở trình duyệt tới http://{addr}/ để nhắn tin");
    if demo {
        tracing::info!("chế độ demo: khi chưa có bridge, relay tự trả lời giả lập");
    }
    let options = duet_relay::Options { demo };
    axum::serve(listener, duet_relay::app_with(token, options))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
