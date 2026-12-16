use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Đọc file .env trong thư mục hiện tại nếu có.
    let _ = dotenvy::dotenv();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = duet_bridge::config::Config::from_env()?;
    tracing::info!(
        "bridge cho dự án {} ({}), dùng '{}'",
        cfg.project_name(),
        cfg.project_dir.display(),
        cfg.claude_bin
    );
    let bridge = duet_bridge::Bridge::new(cfg);
    tokio::select! {
        _ = bridge.run_forever() => {}
        _ = tokio::signal::ctrl_c() => tracing::info!("tắt bridge"),
    }
    Ok(())
}
