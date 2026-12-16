use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};

/// Cấu hình bridge, đọc từ biến môi trường (hoặc file `.env`).
#[derive(Debug, Clone)]
pub struct Config {
    pub relay_url: String,
    pub token: String,
    pub project_dir: PathBuf,
    pub claude_bin: String,
    pub permission_mode: Option<String>,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Config> {
        let token = std::env::var("DUET_TOKEN").context("Chưa đặt DUET_TOKEN")?;
        ensure!(token.len() >= 16, "DUET_TOKEN nên dài ít nhất 16 ký tự");
        let relay_url =
            std::env::var("RELAY_URL").unwrap_or_else(|_| "ws://127.0.0.1:8787/ws".into());
        ensure!(
            relay_url.starts_with("ws://") || relay_url.starts_with("wss://"),
            "RELAY_URL phải bắt đầu bằng ws:// hoặc wss://"
        );
        let project_dir = match std::env::var("PROJECT_DIR") {
            Ok(p) if !p.trim().is_empty() => PathBuf::from(p),
            _ => std::env::current_dir()?,
        };
        ensure!(
            project_dir.is_dir(),
            "PROJECT_DIR không phải thư mục: {}",
            project_dir.display()
        );
        let claude_bin = std::env::var("CLAUDE_BIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(default_claude_bin);
        let permission_mode = std::env::var("CLAUDE_PERMISSION_MODE")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Ok(Config {
            relay_url,
            token,
            project_dir,
            claude_bin,
            permission_mode,
        })
    }

    /// Tên thư mục dự án, hiện trên điện thoại.
    pub fn project_name(&self) -> String {
        self.project_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| self.project_dir.display().to_string())
    }
}

/// Trên Windows, Claude Code có thể là `claude.exe` (bản cài native)
/// hoặc `claude.cmd` (cài qua npm).
fn default_claude_bin() -> String {
    if cfg!(windows) {
        for cand in ["claude.exe", "claude.cmd"] {
            if found_in_path(cand) {
                return cand.into();
            }
        }
        "claude.exe".into()
    } else {
        "claude".into()
    }
}

fn found_in_path(name: &str) -> bool {
    std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).any(|dir| Path::new(&dir).join(name).is_file()))
        .unwrap_or(false)
}
