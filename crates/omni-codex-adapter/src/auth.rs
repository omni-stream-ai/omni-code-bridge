//! Device-code login for the Codex CLI.
//!
//! The Bridge may spawn the adapter once per request, so login state cannot
//! live only in memory. This module keeps a small JSON record in the adapter
//! state directory and lets the detached `codex login` process run in the
//! background. Every call re-reads the record and the real CLI status.

use std::{
    path::PathBuf,
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncReadExt, process::Command, time::sleep};
use uuid::Uuid;

use crate::util::{codex_binary_path, strip_ansi};

const LOGIN_TTL_SECS: i64 = 15 * 60;
const PARSE_TIMEOUT_MS: u64 = 20_000;

#[derive(Clone, Debug, Serialize)]
pub(crate) struct LoginInfo {
    pub login_id: String,
    pub kind: &'static str,
    pub verification_url: String,
    pub user_code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    pub interval_seconds: u64,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct AuthStatus {
    /// `unauthenticated`, `pending`, `authenticated`, or `expired`.
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub login: Option<LoginInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl AuthStatus {
    fn unauthenticated(message: Option<String>) -> Self {
        Self {
            status: "unauthenticated".into(),
            account_label: None,
            login: None,
            message,
        }
    }

    fn authenticated(label: Option<String>) -> Self {
        Self {
            status: "authenticated".into(),
            account_label: label,
            login: None,
            message: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredLogin {
    login_id: String,
    verification_url: String,
    user_code: String,
    expires_at: DateTime<Utc>,
    interval_seconds: u64,
    pid: u32,
}

impl StoredLogin {
    fn info(&self) -> LoginInfo {
        LoginInfo {
            login_id: self.login_id.clone(),
            kind: "device_code",
            verification_url: self.verification_url.clone(),
            user_code: self.user_code.clone(),
            expires_at: Some(self.expires_at.to_rfc3339()),
            interval_seconds: self.interval_seconds,
        }
    }
}

fn state_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("OMNI_CODEX_ADAPTER_STATE_DIR")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
    {
        return dir;
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    home.map(|home| home.join(".omni-codex-adapter"))
        .unwrap_or_else(|| std::env::temp_dir().join("omni-codex-adapter"))
}

fn login_path() -> PathBuf {
    state_dir().join("login.json")
}

fn log_path() -> PathBuf {
    state_dir().join("login.log")
}

fn read_stored() -> Option<StoredLogin> {
    let body = std::fs::read_to_string(login_path()).ok()?;
    serde_json::from_str(&body).ok()
}

fn write_stored(login: &StoredLogin) -> Result<()> {
    let dir = state_dir();
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("creating adapter state directory {}", dir.display()))?;
    let body = serde_json::to_vec_pretty(login)?;
    std::fs::write(login_path(), body).context("writing adapter login state")?;
    Ok(())
}

fn clear_stored() {
    let _ = std::fs::remove_file(login_path());
}

fn process_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // `kill -0` works on Linux and macOS; neither /proc nor kill(2) is
        // available uniformly from a portable std-only build.
        std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
    #[cfg(windows)]
    {
        std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .map(|output| {
                String::from_utf8_lossy(&output.stdout).contains(&pid.to_string())
            })
            .unwrap_or(true)
    }
    #[cfg(all(not(unix), not(windows)))]
    {
        let _ = pid;
        true
    }
}

fn kill_process(pid: u32) {
    #[cfg(unix)]
    {
        // The login wrapper starts its own process group, so kill the whole
        // group to stop the shell, `codex login`, and `tee` together.
        let _ = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(format!("-{pid}"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(all(not(unix), not(windows)))]
    {
        let _ = pid;
    }
}

/// Build the detached login command. Codex only prints the device code when
/// stdout is a pipe or a TTY, never a plain file, so route it through `tee`
/// (Unix) or `cmd` redirection (Windows).
#[cfg(unix)]
fn login_command(binary: &std::path::Path, log: &std::path::Path) -> Command {
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg(r#""$OMNI_CODEX_BIN" login --device-auth </dev/null 2>&1 | tee "$OMNI_CODEX_LOG""#)
        .env("OMNI_CODEX_BIN", binary)
        .env("OMNI_CODEX_LOG", log)
        .process_group(0);
    command
}

#[cfg(windows)]
fn login_command(binary: &std::path::Path, log: &std::path::Path) -> Command {
    let mut command = Command::new("cmd");
    command
        .arg("/C")
        .arg(r#""%OMNI_CODEX_BIN%" login --device-auth < NUL > "%OMNI_CODEX_LOG%" 2>&1"#)
        .env("OMNI_CODEX_BIN", binary)
        .env("OMNI_CODEX_LOG", log);
    command
}

/// Current login status. Re-reads the stored device-code login and the real CLI
/// status so the result is correct even after the adapter process restarts.
pub(crate) async fn status() -> AuthStatus {
    if let Some(stored) = read_stored() {
        if let Some(label) = authenticated_label().await {
            clear_stored();
            return AuthStatus::authenticated(Some(label));
        }
        if Utc::now() >= stored.expires_at {
            clear_stored();
            return AuthStatus {
                status: "expired".into(),
                account_label: None,
                login: None,
                message: Some("The device code expired. Start sign-in again.".into()),
            };
        }
        if process_alive(stored.pid) {
            return AuthStatus {
                status: "pending".into(),
                account_label: None,
                login: Some(stored.info()),
                message: None,
            };
        }
        // The login process is gone without authenticating.
        clear_stored();
        let message = log_tail()
            .filter(|text| !text.trim().is_empty())
            .map(|text| format!("Sign-in ended: {text}"));
        return AuthStatus::unauthenticated(message);
    }
    match authenticated_label().await {
        Some(label) => AuthStatus::authenticated(Some(label)),
        None => AuthStatus::unauthenticated(None),
    }
}

/// Start (or resume) a device-code login.
pub(crate) async fn start() -> Result<LoginInfo> {
    if let Some(stored) = read_stored() {
        if Utc::now() < stored.expires_at && process_alive(stored.pid) {
            return Ok(stored.info());
        }
        if process_alive(stored.pid) {
            kill_process(stored.pid);
        }
        clear_stored();
    }
    if authenticated_label().await.is_some() {
        bail!("Already signed in to Codex.");
    }

    let dir = state_dir();
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("creating adapter state directory {}", dir.display()))?;
    let path = log_path();
    std::fs::File::create(&path).context("creating login log file")?;

    let binary = codex_binary_path();
    let mut command = login_command(&binary, &path);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false);
    let child = command
        .spawn()
        .context("failed to run `codex login --device-auth`")?;
    let pid = child.id().context("codex login did not report a pid")?;
    // Dropping the handle leaves the detached login process running.
    drop(child);

    let deadline = tokio::time::Instant::now() + Duration::from_millis(PARSE_TIMEOUT_MS);
    let mut url = None;
    let mut code = None;
    while tokio::time::Instant::now() < deadline {
        if let Ok(mut file) = tokio::fs::File::open(&path).await {
            let mut body = String::new();
            let _ = file.read_to_string(&mut body).await;
            for line in body.lines() {
                parse_login_line(line, &mut url, &mut code);
            }
            if url.is_some() && code.is_some() {
                break;
            }
        }
        if !process_alive(pid) {
            break;
        }
        sleep(Duration::from_millis(150)).await;
    }

    let (Some(verification_url), Some(user_code)) = (url, code) else {
        kill_process(pid);
        bail!(
            "`codex login --device-auth` did not print a device code in time. {}",
            log_tail().unwrap_or_default()
        );
    };
    let stored = StoredLogin {
        login_id: Uuid::new_v4().to_string(),
        verification_url,
        user_code,
        expires_at: Utc::now() + chrono::Duration::seconds(LOGIN_TTL_SECS),
        interval_seconds: 2,
        pid,
    };
    write_stored(&stored)?;
    Ok(stored.info())
}

/// Cancel a pending login. Unknown or stale ids are a no-op.
pub(crate) fn cancel(login_id: &str) -> Result<()> {
    let Some(stored) = read_stored() else {
        return Ok(());
    };
    if !login_id.is_empty() && stored.login_id != login_id {
        return Ok(());
    }
    kill_process(stored.pid);
    clear_stored();
    Ok(())
}

/// Clear stored credentials.
pub(crate) async fn logout() -> Result<()> {
    if let Some(stored) = read_stored() {
        kill_process(stored.pid);
        clear_stored();
    }
    let output = tokio::time::timeout(
        Duration::from_secs(15),
        Command::new(codex_binary_path())
            .args(["logout"])
            .stdin(Stdio::null())
            .output(),
    )
    .await
    .context("timed out while running `codex logout`")?
    .context("failed to run `codex logout`")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        if !stderr.is_empty() {
            bail!(stderr);
        }
        bail!("`codex logout` exited with {}", output.status);
    }
    Ok(())
}

async fn authenticated_label() -> Option<String> {
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(codex_binary_path())
            .args(["login", "status"])
            .stdin(Stdio::null())
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() {
        text = String::from_utf8_lossy(&output.stderr).trim().to_string();
    }
    // `codex login status` prints "Not logged in" on some versions with exit 0.
    if text.to_ascii_lowercase().contains("not logged in") {
        return None;
    }
    Some(text)
}

fn log_tail() -> Option<String> {
    let body = std::fs::read_to_string(log_path()).ok()?;
    let clean = strip_ansi(&body);
    let lines = clean
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    let tail = lines.iter().rev().take(4).rev().copied().collect::<Vec<_>>();
    (!tail.is_empty()).then(|| tail.join(" "))
}

fn parse_login_line(line: &str, url: &mut Option<String>, code: &mut Option<String>) {
    let clean = strip_ansi(line);
    if url.is_none()
        && let Some(start) = clean.find("https://")
    {
        let token = clean[start..].split_whitespace().next().unwrap_or_default();
        let token = token.trim_matches(|c: char| matches!(c, ',' | '.' | ')' | ']' | '"' | '\''));
        if token.len() > "https://".len() {
            *url = Some(token.to_string());
        }
    }
    if code.is_none() {
        for token in clean.split_whitespace() {
            if is_device_code(token) {
                *code = Some(
                    token
                        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-')
                        .to_string(),
                );
                break;
            }
        }
    }
}

fn is_device_code(token: &str) -> bool {
    let token = token.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-');
    let parts = token.split('-').collect::<Vec<_>>();
    parts.len() >= 2
        && parts.len() <= 4
        && parts.iter().all(|part| {
            (3..=6).contains(&part.len()) && part.chars().all(|c| c.is_ascii_alphanumeric())
        })
        && token.chars().any(|c| c.is_ascii_uppercase())
        && !token.contains("http")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_codex_device_code_card() {
        let mut url = None;
        let mut code = None;
        parse_login_line(
            "   \u{1b}[94mhttps://auth.openai.com/codex/device\u{1b}[0m",
            &mut url,
            &mut code,
        );
        parse_login_line("   \u{1b}[94mPF39-ZZGUV\u{1b}[0m", &mut url, &mut code);
        assert_eq!(url.as_deref(), Some("https://auth.openai.com/codex/device"));
        assert_eq!(code.as_deref(), Some("PF39-ZZGUV"));
    }

    #[test]
    fn device_code_parser_rejects_urls_and_sentences() {
        assert!(!is_device_code("https://auth.openai.com/codex/device"));
        assert!(!is_device_code("Continue"));
        assert!(is_device_code("ABCD-EFGH"));
    }
}
