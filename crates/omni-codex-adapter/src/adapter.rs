//! `omni-agent-adapter/1` implementation for OpenAI Codex.
//!
//! Translates the Adapter Contract to the `codex app-server` JSON-RPC protocol
//! and keeps the adapter process boundary intact. Published as a standalone,
//! per-platform artifact so the Bridge never has to embed a brand adapter.

use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter, Stdout},
    process::{Child, ChildStdin, Command},
    sync::{Mutex, mpsc},
    time::{Instant, MissedTickBehavior, interval, timeout},
};

use crate::{
    auth,
    util::{codex_binary_path, jsonrpc_id_to_string, strip_ansi, write_json_line},
};

const CONTRACT: &str = "omni-agent-adapter/1";
const APP_SERVER_CLIENT: &str = "omni-codex-adapter";
const APP_CALL_TIMEOUT: Duration = Duration::from_secs(90);
const CLIENT_REQUEST_BASE: u64 = 1_000_000;

/// Capabilities advertised in `initialize`. Only list what this adapter really
/// serves; entry points that Codex app-server cannot back stay undeclared.
const CAPABILITIES: [&str; 18] = [
    "streaming",
    "approvals",
    "diff",
    "reasoning",
    "auth",
    "model_catalog",
    "usage",
    "approval_policy",
    "fork",
    "compact",
    "conversation_revert",
    "steer",
    "commands",
    "goal",
    "background_tasks",
    "modes",
    "subagents",
    "scheduled_tasks",
];

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const HEARTBEAT_IDLE: Duration = Duration::from_secs(25);
const AUTH_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// A failure that carries the fixed contract error code.
#[derive(Debug)]
struct ContractError {
    code: &'static str,
    message: String,
    retryable: bool,
}

impl std::fmt::Display for ContractError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ContractError {}

fn contract_error(code: &'static str, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(ContractError {
        code,
        message: message.into(),
        retryable: false,
    })
}

#[derive(Clone)]
struct SkillRef {
    native_name: String,
    path: String,
}

fn capabilities() -> Vec<String> {
    CAPABILITIES.iter().map(|value| value.to_string()).collect()
}

/// Diagnostic used by the release checklist and support flows. Prints one JSON
/// object and reports whether every check passed.
pub(crate) async fn doctor() -> Result<(bool, Value)> {
    let mut checks = Vec::new();
    let mut check = |id: &str, ok: bool, detail: String| {
        checks.push(json!({ "id": id, "ok": ok, "detail": detail }));
        ok
    };

    let binary = codex_binary_path();
    let mut all_ok = check(
        "codex_binary",
        binary.is_file() || which_on_path(&binary),
        binary.display().to_string(),
    );
    let version = timeout(
        Duration::from_secs(10),
        Command::new(&binary).arg("--version").output(),
    )
    .await;
    let version_text = match version {
        Ok(Ok(output)) if output.status.success() => {
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        }
        Ok(Ok(output)) => {
            all_ok = false;
            check(
                "codex_version",
                false,
                String::from_utf8_lossy(&output.stderr).trim().to_string(),
            );
            String::new()
        }
        Ok(Err(error)) => {
            all_ok = false;
            check("codex_version", false, error.to_string());
            String::new()
        }
        Err(_) => {
            all_ok = false;
            check("codex_version", false, "`codex --version` timed out".into());
            String::new()
        }
    };
    if !version_text.is_empty() {
        check("codex_version", true, version_text.clone());
    }

    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let (tx, mut rx) = mpsc::unbounded_channel();
    match AppServer::spawn(&cwd, None, tx) {
        Ok(mut app) => {
            let mut deferred = VecDeque::new();
            let init = call_app(
                &mut app,
                &mut rx,
                &mut deferred,
                "initialize",
                json!({
                    "clientInfo": { "name": APP_SERVER_CLIENT, "version": env!("CARGO_PKG_VERSION") },
                    "capabilities": { "experimentalApi": true },
                }),
                Duration::from_secs(20),
            )
            .await;
            match init {
                Ok(result) => {
                    let agent = result
                        .get("userAgent")
                        .and_then(Value::as_str)
                        .unwrap_or("codex app-server");
                    check("app_server", true, agent.to_string());
                    match call_app(
                        &mut app,
                        &mut rx,
                        &mut deferred,
                        "model/list",
                        json!({}),
                        Duration::from_secs(30),
                    )
                    .await
                    {
                        Ok(models) => {
                            let count = models
                                .get("data")
                                .and_then(Value::as_array)
                                .map(|items| items.len())
                                .unwrap_or(0);
                            check("models", count > 0, format!("{count} models"));
                            if count == 0 {
                                all_ok = false;
                            }
                        }
                        Err(error) => {
                            all_ok = false;
                            check("models", false, error.to_string());
                        }
                    }
                }
                Err(error) => {
                    all_ok = false;
                    check("app_server", false, error.to_string());
                }
            }
        }
        Err(error) => {
            all_ok = false;
            check("app_server", false, error.to_string());
        }
    }

    let status = auth::status().await;
    let signed_in = status.status == "authenticated";
    check(
        "auth",
        signed_in,
        status
            .account_label
            .clone()
            .unwrap_or_else(|| status.status.clone()),
    );

    Ok((
        all_ok,
        json!({
            "ok": all_ok,
            "adapter": { "name": APP_SERVER_CLIENT, "version": env!("CARGO_PKG_VERSION") },
            "contract": CONTRACT,
            "capabilities": capabilities(),
            "checks": checks,
        }),
    ))
}

fn which_on_path(path: &Path) -> bool {
    if path.components().count() > 1 {
        return false;
    }
    std::env::var_os("PATH")
        .map(|paths| {
            std::env::split_paths(&paths).any(|dir| {
                let candidate = dir.join(path);
                candidate.is_file()
            })
        })
        .unwrap_or(false)
}

/// Serve the Codex adapter over stdio until stdin closes or `shutdown` arrives.
pub(crate) async fn run() -> Result<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    let result = Adapter::new(tx).serve(rx).await;
    // The stdin reader runs on Tokio's blocking pool and can stay parked after
    // `shutdown`, which keeps the runtime alive. The adapter owns no state that
    // needs an orderly runtime teardown once `serve` has returned.
    if let Err(error) = &result {
        eprintln!("{error:#}");
    }
    std::process::exit(if result.is_ok() { 0 } else { 1 });
}

enum Inbound {
    Line(String),
    App(Value),
}

struct AppServer {
    child: Child,
    stdin: ChildStdin,
    next_id: u64,
    stderr: Arc<Mutex<String>>,
}

impl Drop for AppServer {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

impl AppServer {
    fn spawn(
        cwd: &Path,
        provider: Option<&ProviderConfig>,
        tx: mpsc::UnboundedSender<Inbound>,
    ) -> Result<Self> {
        let mut command = Command::new(codex_binary_path());
        command
            .args(["app-server", "--listen", "stdio://"])
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(provider) = provider {
            let quoted = |value: &str| {
                serde_json::to_string(value).expect("provider value serializes")
            };
            let name = &provider.name;
            let quoted_name = quoted(name);
            command.args(["-c", &format!("model_provider={quoted_name}")]);
            command.args([
                "-c",
                &format!("model_providers.{name}.name={quoted_name}"),
            ]);
            if !provider.base_url.is_empty() {
                command.args([
                    "-c",
                    &format!(
                        "model_providers.{name}.base_url={}",
                        quoted(&provider.base_url)
                    ),
                ]);
            }
            command.args([
                "-c",
                &format!("model_providers.{name}.requires_openai_auth=false"),
            ]);
            if !provider.api_key.is_empty() {
                command.env("OMNI_CODEX_PROVIDER_KEY", &provider.api_key);
                command.args([
                    "-c",
                    &format!(
                        "model_providers.{name}.env_key={}",
                        quoted("OMNI_CODEX_PROVIDER_KEY")
                    ),
                ]);
            }
        }
        let mut child = command
            .spawn()
            .context("failed to spawn `codex app-server`")?;
        let stdin = child.stdin.take().context("codex stdin unavailable")?;
        let stdout = child.stdout.take().context("codex stdout unavailable")?;
        let stderr = child.stderr.take().context("codex stderr unavailable")?;
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let tail = Arc::clone(&stderr_tail);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = strip_ansi(&line);
                let mut output = tail.lock().await;
                if output.len() < 8 * 1024 {
                    if !output.is_empty() {
                        output.push('\n');
                    }
                    output.push_str(&line);
                }
            }
        });
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(value) = serde_json::from_str::<Value>(&line)
                    && tx.send(Inbound::App(value)).is_err()
                {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            stdin,
            next_id: 1,
            stderr: stderr_tail,
        })
    }

    async fn send(&mut self, value: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(value)?;
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await?;
        self.stdin.flush().await?;
        Ok(())
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<u64> {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .await?;
        Ok(id)
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<()> {
        self.send(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await
    }

    async fn stderr_tail(&self) -> String {
        self.stderr.lock().await.clone()
    }
}

async fn call_app(
    app: &mut AppServer,
    rx: &mut mpsc::UnboundedReceiver<Inbound>,
    deferred: &mut VecDeque<Inbound>,
    method: &str,
    params: Value,
    wait: Duration,
) -> Result<Value> {
    let id = app.request(method, params).await?;
    let deadline = Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("codex app-server timed out during `{method}`");
        }
        match timeout(remaining, rx.recv()).await {
            Ok(Some(Inbound::App(value))) => {
                if value.get("method").is_none()
                    && jsonrpc_id_to_string(value.get("id").unwrap_or(&Value::Null))
                        == Some(id.to_string())
                {
                    if let Some(error) = value.get("error") {
                        bail!("codex app-server `{method}`: {}", error_text(error));
                    }
                    return Ok(value.get("result").cloned().unwrap_or(Value::Null));
                }
                deferred.push_back(Inbound::App(value));
            }
            Ok(Some(other)) => deferred.push_back(other),
            Ok(None) => bail!(
                "codex app-server closed during `{method}`: {}",
                app.stderr_tail().await
            ),
            Err(_) => bail!("codex app-server timed out during `{method}`"),
        }
    }
}

fn error_text(value: &Value) -> String {
    value
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

struct Session {
    session_id: String,
    native_id: String,
    cwd: PathBuf,
    approval_policy: String,
    model: Option<String>,
    reasoning_effort: Option<String>,
    mode: Option<String>,
}

/// Bridge-resolved model provider for a session. The app-server keeps the
/// user's CODEX_HOME, so the provider is supplied as `-c` overrides instead of
/// relying on the default `model_provider` in the user's Codex config.
struct ProviderConfig {
    name: String,
    base_url: String,
    api_key: String,
}

impl ProviderConfig {
    fn from_params(params: &Value) -> Option<Self> {
        let provider = params.get("provider")?;
        let name = provider.get("name").and_then(Value::as_str)?.trim();
        if name.is_empty() {
            return None;
        }
        Some(Self {
            name: codex_provider_key(name),
            base_url: provider
                .get("base_url")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            api_key: provider
                .get("api_key")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        })
    }
}

fn codex_provider_key(name: &str) -> String {
    let key: String = name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if key.is_empty() {
        "omni-bridge".to_string()
    } else {
        key
    }
}

struct Turn {
    id: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ApprovalProtocol {
    Item,
    Exec,
    Patch,
    Permissions,
}

struct PendingApproval {
    client_request_id: u64,
    app_request_id: Value,
    protocol: ApprovalProtocol,
    permissions: Option<Value>,
}

struct Adapter {
    out: BufWriter<Stdout>,
    inbound_tx: mpsc::UnboundedSender<Inbound>,
    app: Option<AppServer>,
    session: Option<Session>,
    provider: Option<ProviderConfig>,
    turn: Option<Turn>,
    approvals: HashMap<String, PendingApproval>,
    approval_by_client_request: HashMap<u64, String>,
    next_client_request: u64,
    seq: u64,
    last_error: Option<(String, String)>,
    last_activity: Instant,
    commands: Vec<Value>,
    command_skills: HashMap<String, SkillRef>,
    commands_dirty: bool,
    commands_revision: u64,
    goal_revision: u64,
    modes_revision: u64,
    subagents: HashMap<String, Value>,
    subagents_revision: u64,
    tasks_revision: u64,
    tasks_count: usize,
    auth_login: Option<String>,
    auth_last_status: Option<String>,
    auth_next_poll: Instant,
}

impl Adapter {
    fn new(inbound_tx: mpsc::UnboundedSender<Inbound>) -> Self {
        Self {
            out: BufWriter::new(tokio::io::stdout()),
            inbound_tx,
            app: None,
            session: None,
            provider: None,
            turn: None,
            approvals: HashMap::new(),
            approval_by_client_request: HashMap::new(),
            next_client_request: CLIENT_REQUEST_BASE,
            seq: 0,
            last_error: None,
            last_activity: Instant::now(),
            commands: Vec::new(),
            command_skills: HashMap::new(),
            commands_dirty: false,
            commands_revision: 0,
            goal_revision: 0,
            modes_revision: 0,
            subagents: HashMap::new(),
            subagents_revision: 0,
            tasks_revision: 1,
            tasks_count: 0,
            auth_login: None,
            auth_last_status: None,
            auth_next_poll: Instant::now(),
        }
    }

    async fn write(&mut self, value: Value) -> Result<()> {
        write_json_line(&mut self.out, &value).await
    }

    async fn respond(&mut self, id: &Value, result: Value) -> Result<()> {
        self.write(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
            .await
    }

    async fn respond_error(&mut self, id: &Value, code: i64, message: &str) -> Result<()> {
        self.write(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        }))
        .await
    }

    async fn respond_contract_error(&mut self, id: &Value, error: &ContractError) -> Result<()> {
        self.respond_coded_error(id, -32001, &error.message, error.code, error.retryable)
            .await
    }

    async fn respond_coded_error(
        &mut self,
        id: &Value,
        code: i64,
        message: &str,
        contract_code: &str,
        retryable: bool,
    ) -> Result<()> {
        self.write(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message,
                "data": { "code": contract_code, "retryable": retryable },
            },
        }))
        .await
    }

    async fn serve(mut self, mut rx: mpsc::UnboundedReceiver<Inbound>) -> Result<()> {
        let stdin_tx = self.inbound_tx.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(tokio::io::stdin()).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if stdin_tx.send(Inbound::Line(line)).is_err() {
                    break;
                }
            }
        });
        let mut deferred = VecDeque::new();
        let mut heartbeat = interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let inbound = if let Some(value) = deferred.pop_front() {
                value
            } else {
                tokio::select! {
                    value = rx.recv() => match value {
                        Some(value) => value,
                        None => break,
                    },
                    _ = heartbeat.tick() => {
                        self.tick().await?;
                        continue;
                    }
                }
            };
            let shutdown = match inbound {
                Inbound::Line(line) => {
                    self.last_activity = Instant::now();
                    self.handle_line(&line, &mut rx, &mut deferred).await?
                }
                Inbound::App(value) => {
                    self.last_activity = Instant::now();
                    self.handle_app(value).await?;
                    if self.commands_dirty {
                        self.commands_dirty = false;
                        let _ = self.refresh_commands(&mut rx, &mut deferred).await;
                    }
                    false
                }
            };
            if shutdown {
                break;
            }
        }
        Ok(())
    }

    async fn handle_line(
        &mut self,
        line: &str,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<bool> {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Ok(false);
        };
        if value.get("method").is_none() {
            self.handle_client_response(&value).await?;
            return Ok(false);
        }
        let method = value
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let id = value.get("id").cloned();
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        match method.as_str() {
            "initialize" => {
                if let Some(id) = &id {
                    self.respond(
                        id,
                        json!({
                            "contract": CONTRACT,
                            "adapter": {
                                "name": APP_SERVER_CLIENT,
                                "version": env!("CARGO_PKG_VERSION"),
                            },
                            "capabilities": capabilities(),
                            "session": { "resume": true, "list": false },
                            "limits": { "max_event_bytes": 256 * 1024 },
                        }),
                    )
                    .await?;
                }
            }
            "health" => {
                if let Some(id) = &id {
                    self.respond(id, json!({ "status": "ok" })).await?;
                }
            }
            "shutdown" => {
                if let Some(id) = &id {
                    self.respond(id, json!({})).await?;
                }
                return Ok(true);
            }
            "session/new" => {
                let result = self.session_new(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "session/load" | "session/resume" => {
                let result = self.session_load(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "session/configure" => {
                let result = self.session_configure(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "session/fork" => {
                let result = self.session_fork(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "session/compact" => {
                let result = self.session_compact(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "turn/start" => {
                let result = self.turn_start(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "turn/steer" => {
                let result = self.turn_steer(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "turn/revert" => {
                let result = self.turn_revert(params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "turn/cancel" => {
                self.turn_cancel(&params).await?;
            }
            "goal/get" | "goal/set" | "goal/clear" => {
                let result = self.goal_command(&method, params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "tasks/list" | "task/output" | "task/stop" => {
                let result = self.task_command(&method, params, rx, deferred).await;
                self.reply(id, result).await?;
            }
            "subagents/list" => {
                if let Some(id) = &id {
                    let mut list = self
                        .subagents
                        .values()
                        .cloned()
                        .collect::<Vec<_>>();
                    list.sort_by_key(|entry| {
                        entry
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    });
                    self.respond(
                        id,
                        json!({ "revision": self.subagents_revision, "subagents": list }),
                    )
                    .await?;
                }
            }
            "scheduled_tasks/list" => {
                if let Some(id) = &id {
                    self.respond(
                        id,
                        json!({ "revision": 1, "incomplete": false, "tasks": [] }),
                    )
                    .await?;
                }
            }
            "scheduled_tasks/update" => {
                let result: Result<Value> = Err(contract_error(
                    "unsupported_action",
                    "Codex app-server does not expose scheduled tasks",
                ));
                self.reply(id, result).await?;
            }
            "approval/respond" => {
                self.handle_approval_notification(&params).await?;
            }
            "auth/status" => {
                let status = auth::status().await;
                if let Some(id) = &id {
                    self.respond(id, serde_json::to_value(status)?).await?;
                }
            }
            "auth/start" => {
                match auth::start().await {
                    Ok(info) => {
                        if let Some(id) = &id {
                            self.respond(id, serde_json::to_value(&info)?).await?;
                        }
                        self.auth_login = Some(info.login_id.clone());
                        self.auth_last_status = Some("pending".into());
                        self.auth_next_poll = Instant::now() + AUTH_POLL_INTERVAL;
                        self.write(json!({
                            "jsonrpc": "2.0",
                            "method": "auth/event",
                            "params": { "login_id": info.login_id, "status": "pending" },
                        }))
                        .await?;
                    }
                    Err(error) => {
                        if let Some(id) = &id {
                            self.respond_error(id, -32000, &error.to_string()).await?;
                        }
                    }
                }
            }
            "auth/cancel" => {
                let login_id = params
                    .get("login_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let result = auth::cancel(login_id);
                self.reply(id, result.map(|()| json!({}))).await?;
            }
            "auth/logout" => {
                let result = auth::logout().await;
                self.reply(id, result.map(|()| json!({}))).await?;
            }
            "models/list" => {
                let result = self.models_list(rx, deferred).await;
                self.reply(id, result).await?;
            }
            "commands/list" => {
                let result = self.commands_list(rx, deferred).await;
                self.reply(id, result).await?;
            }
            "turn/ack" | "ping" => {
                if let Some(id) = &id {
                    self.respond(id, json!({})).await?;
                }
            }
            _ => {
                if let Some(id) = &id {
                    self.respond_error(id, -32601, &format!("Unknown method: {method}"))
                        .await?;
                }
            }
        }
        Ok(false)
    }

    async fn reply(&mut self, id: Option<Value>, result: Result<Value>) -> Result<()> {
        let Some(id) = id else { return Ok(()) };
        match result {
            Ok(value) => self.respond(&id, value).await,
            Err(error) => {
                if let Some(contract) = error.downcast_ref::<ContractError>() {
                    self.respond_contract_error(&id, contract).await
                } else {
                    let message = error.to_string();
                    let code = error_code_for(&message);
                    self.respond_coded_error(
                        &id,
                        -32000,
                        &message,
                        &code,
                        code == "rate_limited" || code == "timeout",
                    )
                    .await?;
                    if self.turn.is_some() && code == "auth_required" {
                        self.emit("auth/required", json!({ "reason": message }))
                            .await?;
                    }
                    Ok(())
                }
            }
        }
    }

    /// Periodic liveness and login polling. Runs only while the adapter is idle
    /// between protocol messages.
    async fn tick(&mut self) -> Result<()> {
        if let Some(turn) = self.turn.as_ref()
            && turn.id != ""
            && self.last_activity.elapsed() >= HEARTBEAT_IDLE
        {
            self.last_activity = Instant::now();
            self.emit("turn/heartbeat", json!({ "status": "running" }))
                .await?;
        }
        if self.auth_login.is_some() && Instant::now() >= self.auth_next_poll {
            self.auth_next_poll = Instant::now() + AUTH_POLL_INTERVAL;
            let status = auth::status().await;
            self.observe_auth(status).await?;
        }
        Ok(())
    }

    async fn observe_auth(&mut self, status: auth::AuthStatus) -> Result<()> {
        let Some(login_id) = self.auth_login.clone() else {
            return Ok(());
        };
        let current = status.status.clone();
        if self.auth_last_status.as_deref() == Some(current.as_str()) {
            return Ok(());
        }
        self.auth_last_status = Some(current.clone());
        let event_status = match current.as_str() {
            "pending" => "pending",
            "authenticated" => "authorized",
            "expired" => "expired",
            _ => "failed",
        };
        let mut event = json!({
            "login_id": login_id,
            "status": event_status,
        });
        if let Some(message) = &status.message {
            event["message"] = json!(message);
        }
        self.write(json!({
            "jsonrpc": "2.0",
            "method": "auth/event",
            "params": event,
        }))
        .await?;
        if event_status != "pending" {
            self.auth_login = None;
            self.auth_last_status = None;
        }
        Ok(())
    }

    async fn ensure_app(
        &mut self,
        cwd: &Path,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<()> {
        if self.app.is_some() {
            return Ok(());
        }
        let mut app = AppServer::spawn(cwd, self.provider.as_ref(), self.inbound_tx.clone())?;
        call_app(
            &mut app,
            rx,
            deferred,
            "initialize",
            json!({
                "clientInfo": {
                    "name": APP_SERVER_CLIENT,
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": { "experimentalApi": true },
            }),
            Duration::from_secs(20),
        )
        .await?;
        app.notify("initialized", json!({})).await?;
        self.app = Some(app);
        Ok(())
    }

    async fn session_new(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let session_id = params
            .get("session_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let instructions = params
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reasoning_effort = params
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let approval_policy =
            approval_policy_for(params.get("approval_policy").and_then(Value::as_str)).to_string();
        let provider = ProviderConfig::from_params(&params);
        let provider_name = provider.as_ref().map(|provider| provider.name.clone());
        let sandbox = params
            .get("sandbox")
            .and_then(Value::as_str)
            .unwrap_or("workspace-write")
            .to_string();
        tokio::fs::create_dir_all(&cwd).await.ok();
        self.provider = provider;
        self.ensure_app(&cwd, rx, deferred).await?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let mode = params
            .get("mode")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut request = json!({
            "cwd": cwd.clone(),
            "approvalPolicy": approval_policy.clone(),
            "approvalsReviewer": "user",
            "sandbox": sandbox,
            "persistExtendedHistory": false,
        });
        if let Some(instructions) = &instructions {
            request["developerInstructions"] = json!(instructions);
        }
        if let Some(model) = &model {
            request["model"] = json!(model);
        }
        if let Some(effort) = &reasoning_effort {
            request["effort"] = json!(effort);
        }
        if let Some(provider_name) = &provider_name {
            request["modelProvider"] = json!(provider_name);
        }
        let result = call_app(app, rx, deferred, "thread/start", request, APP_CALL_TIMEOUT).await?;
        let native_id = result
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .context("codex app-server did not return a thread id")?
            .to_string();
        let resolved_model = result
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(model.clone());
        if let Some(mode) = &mode
            && let Some(app) = self.app.as_mut()
        {
            let settings = collaboration_mode(mode, resolved_model.clone());
            let _ = call_app(
                app,
                rx,
                deferred,
                "thread/settings/update",
                json!({ "threadId": native_id, "collaborationMode": settings }),
                APP_CALL_TIMEOUT,
            )
            .await;
        }
        self.session = Some(Session {
            session_id,
            native_id: native_id.clone(),
            cwd,
            approval_policy,
            model: resolved_model,
            reasoning_effort,
            mode,
        });
        Ok(json!({ "native_id": native_id }))
    }

    async fn session_load(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let session_id = params
            .get("session_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let native_id = params
            .get("native_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .context("session/load requires native_id")?;
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let instructions = params
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reasoning_effort = params
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let approval_policy =
            approval_policy_for(params.get("approval_policy").and_then(Value::as_str)).to_string();
        let provider = ProviderConfig::from_params(&params);
        let provider_name = provider.as_ref().map(|provider| provider.name.clone());
        let sandbox = params
            .get("sandbox")
            .and_then(Value::as_str)
            .unwrap_or("workspace-write")
            .to_string();
        tokio::fs::create_dir_all(&cwd).await.ok();
        self.provider = provider;
        self.ensure_app(&cwd, rx, deferred).await?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let mut request = json!({
            "threadId": native_id,
            "approvalPolicy": approval_policy.clone(),
            "approvalsReviewer": "user",
            "sandbox": sandbox,
            "persistExtendedHistory": false,
        });
        if let Some(instructions) = &instructions {
            request["developerInstructions"] = json!(instructions);
        }
        if let Some(model) = &model {
            request["model"] = json!(model);
        }
        if let Some(effort) = &reasoning_effort {
            request["effort"] = json!(effort);
        }
        if let Some(provider_name) = &provider_name {
            request["modelProvider"] = json!(provider_name);
        }
        let resumed = call_app(
            app,
            rx,
            deferred,
            "thread/resume",
            request,
            APP_CALL_TIMEOUT,
        )
        .await;
        let resumed = match resumed {
            // Codex refuses to resume a thread under a different model provider.
            // Forking keeps the conversation history while creating a new thread
            // that is allowed to use the provider selected for this session.
            Err(error)
                if provider_name.is_some() && error.to_string().contains("model provider") =>
            {
                let mut fork = json!({
                    "threadId": native_id,
                    "ephemeral": false,
                    "excludeTurns": false,
                    "cwd": cwd,
                    "approvalPolicy": approval_policy.clone(),
                    "approvalsReviewer": "user",
                    "sandbox": sandbox,
                });
                if let Some(instructions) = &instructions {
                    fork["developerInstructions"] = json!(instructions);
                }
                if let Some(model) = &model {
                    fork["model"] = json!(model);
                }
                if let Some(provider_name) = &provider_name {
                    fork["modelProvider"] = json!(provider_name);
                }
                call_app(app, rx, deferred, "thread/fork", fork, APP_CALL_TIMEOUT).await
            }
            other => other,
        };
        match resumed {
            Ok(result) => {
                let resolved = result
                    .pointer("/thread/id")
                    .and_then(Value::as_str)
                    .unwrap_or(&native_id)
                    .to_string();
                let resolved_model = result
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or(model);
                self.session = Some(Session {
                    session_id,
                    native_id: resolved.clone(),
                    cwd,
                    approval_policy,
                    model: resolved_model,
                    reasoning_effort,
                    mode: None,
                });
                Ok(json!({ "native_id": resolved, "resumable": true }))
            }
            Err(error) => Ok(json!({
                "native_id": native_id,
                "resumable": false,
                "reason": error.to_string(),
            })),
        }
    }

    async fn session_configure(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let native_id = self
            .session
            .as_ref()
            .context("no active adapter session")?
            .native_id
            .clone();
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reasoning_effort = params
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let approval_policy = params
            .get("approval_policy")
            .and_then(Value::as_str)
            .map(|value| approval_policy_for(Some(value)).to_string());
        let mode = params.get("mode").and_then(Value::as_str).map(str::to_owned);
        let effective_model = model.clone().or_else(|| {
            self.session
                .as_ref()
                .and_then(|session| session.model.clone())
        });
        if mode.is_some() && effective_model.is_none() {
            return Err(contract_error(
                "unsupported_config",
                "Codex needs a model before switching collaboration mode",
            ));
        }
        if let Some(app) = self.app.as_mut() {
            let mut request = json!({ "threadId": native_id });
            let mut changed = false;
            if let Some(model) = &model {
                request["model"] = json!(model);
                changed = true;
            }
            if let Some(effort) = &reasoning_effort {
                request["effort"] = json!(effort);
                changed = true;
            }
            if let Some(policy) = &approval_policy {
                request["approvalPolicy"] = json!(policy);
                changed = true;
            }
            if let Some(mode) = &mode {
                request["collaborationMode"] =
                    collaboration_mode(mode, effective_model.clone());
                changed = true;
            }
            if changed {
                // App-server may not expose every field on every version; the
                // stored values still apply to subsequent turns.
                let _ = call_app(
                    app,
                    rx,
                    deferred,
                    "thread/settings/update",
                    request,
                    APP_CALL_TIMEOUT,
                )
                .await;
            }
        }
        if let Some(session) = self.session.as_mut() {
            if let Some(model) = model {
                session.model = Some(model);
            }
            if let Some(effort) = reasoning_effort {
                session.reasoning_effort = Some(effort);
            }
            if let Some(policy) = approval_policy {
                session.approval_policy = policy;
            }
            if let Some(mode) = mode {
                session.mode = Some(mode);
            }
        }
        let session = self.session.as_ref().expect("session still set");
        Ok(json!({
            "model": session.model,
            "reasoning_effort": session.reasoning_effort,
            "approval_policy": session.approval_policy,
            "mode": session.mode,
        }))
    }

    fn session_native_id(&self) -> Result<String> {
        Ok(self
            .session
            .as_ref()
            .context("no active adapter session")?
            .native_id
            .clone())
    }

    async fn session_fork(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        if self.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Fork a session only after the running turn finishes",
            ));
        }
        let native_id = self.session_native_id()?;
        let mut request = json!({ "threadId": native_id, "ephemeral": false });
        if let Some(turn_id) = params
            .get("at_turn_id")
            .or_else(|| params.get("turn_id"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
        {
            request["lastTurnId"] = json!(turn_id);
        }
        if let Some(cwd) = params.get("cwd").and_then(Value::as_str) {
            request["cwd"] = json!(cwd);
        }
        if let Some(policy) = params.get("approval_policy").and_then(Value::as_str) {
            request["approvalPolicy"] = json!(approval_policy_for(Some(policy)));
        }
        let app = self.app.as_mut().context("codex app-server missing")?;
        let result = call_app(app, rx, deferred, "thread/fork", request, APP_CALL_TIMEOUT)
            .await
            .map_err(|error| {
                let message = error.to_string();
                let lower = message.to_ascii_lowercase();
                if lower.contains("not found")
                    || lower.contains("unknown turn")
                    || lower.contains("no rollout")
                {
                    contract_error("not_found", message)
                } else {
                    error
                }
            })?;
        let forked = result
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .context("codex app-server did not return a forked thread id")?
            .to_string();
        Ok(json!({
            "native_id": forked,
            "resumable": true,
            "positional": params.get("at_turn_id").is_some(),
        }))
    }

    async fn session_compact(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        if self.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Compact the context only after the running turn finishes",
            ));
        }
        if params
            .get("instructions")
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        {
            return Err(contract_error(
                "unsupported_config",
                "Codex app-server compaction does not take custom instructions",
            ));
        }
        let native_id = self.session_native_id()?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        call_app(
            app,
            rx,
            deferred,
            "thread/compact/start",
            json!({ "threadId": native_id }),
            APP_CALL_TIMEOUT,
        )
        .await?;
        Ok(json!({}))
    }

    async fn turn_steer(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let Some(turn) = self.turn.as_ref() else {
            return Err(contract_error(
                "unsupported_action",
                "There is no running turn to steer",
            ));
        };
        let native_id = self.session_native_id()?;
        let expected = params
            .get("turn_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or(&turn.id)
            .to_string();
        let client_turn_id = params
            .get("client_turn_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let input = app_input(&params)?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let result = call_app(
            app,
            rx,
            deferred,
            "turn/steer",
            json!({
                "threadId": native_id,
                "expectedTurnId": expected,
                "clientUserMessageId": client_turn_id,
                "input": input,
            }),
            APP_CALL_TIMEOUT,
        )
        .await?;
        let turn_id = result
            .get("turnId")
            .and_then(Value::as_str)
            .unwrap_or(&expected)
            .to_string();
        Ok(json!({ "turn_id": turn_id }))
    }

    async fn turn_revert(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        if self.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Revert the conversation only after the running turn finishes",
            ));
        }
        let native_id = self.session_native_id()?;
        let before_turn_id = params
            .get("turn_id")
            .or_else(|| params.get("at_turn_id"))
            .or_else(|| params.get("before_turn_id"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .context("turn/revert requires turn_id")?
            .to_string();
        let app = self.app.as_mut().context("codex app-server missing")?;
        call_app(
            app,
            rx,
            deferred,
            "thread/revert",
            json!({ "threadId": native_id, "beforeTurnId": before_turn_id }),
            APP_CALL_TIMEOUT,
        )
        .await?;
        Ok(json!({ "reverted": true }))
    }

    async fn goal_command(
        &mut self,
        method: &str,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let native_id = self.session_native_id()?;
        if method == "goal/get" {
            let app = self.app.as_mut().context("codex app-server missing")?;
            let result = call_app(
                app,
                rx,
                deferred,
                "thread/goal/get",
                json!({ "threadId": native_id }),
                APP_CALL_TIMEOUT,
            )
            .await?;
            return Ok(result
                .get("goal")
                .filter(|value| !value.is_null())
                .map(|goal| map_goal(goal, self.goal_revision))
                .unwrap_or(Value::Null));
        }
        if method == "goal/set" {
            if self.turn.is_some() {
                return Err(contract_error(
                    "busy",
                    "Change the goal only while the session is idle",
                ));
            }
            if let Some(expected) = params.get("expected_revision").and_then(Value::as_u64)
                && expected != self.goal_revision
            {
                return Err(contract_error(
                    "stale_state",
                    "The goal changed on another client. Refresh, then retry.",
                ));
            }
            let status = params.get("status").and_then(Value::as_str);
            if matches!(status, Some("blocked" | "usage_limited")) {
                return Err(contract_error(
                    "unsupported_action",
                    "blocked and usage_limited goals are read-only",
                ));
            }
            let mut request = json!({ "threadId": native_id });
            if let Some(objective) = params.get("objective").and_then(Value::as_str) {
                request["objective"] = json!(objective);
            }
            if let Some(status) = status {
                request["status"] = json!(match status {
                    "paused" => "paused",
                    "complete" => "complete",
                    _ => "active",
                });
            }
            let app = self.app.as_mut().context("codex app-server missing")?;
            let result = call_app(
                app,
                rx,
                deferred,
                "thread/goal/set",
                request,
                APP_CALL_TIMEOUT,
            )
            .await?;
            self.goal_revision += 1;
            return Ok(result
                .get("goal")
                .filter(|value| !value.is_null())
                .map(|goal| map_goal(goal, self.goal_revision))
                .unwrap_or(Value::Null));
        }
        if self.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Clear the goal only while the session is idle",
            ));
        }
        if let Some(expected) = params.get("expected_revision").and_then(Value::as_u64)
            && expected != self.goal_revision
        {
            return Err(contract_error(
                "stale_state",
                "The goal changed on another client. Refresh, then retry.",
            ));
        }
        let app = self.app.as_mut().context("codex app-server missing")?;
        call_app(
            app,
            rx,
            deferred,
            "thread/goal/clear",
            json!({ "threadId": native_id }),
            APP_CALL_TIMEOUT,
        )
        .await?;
        self.goal_revision += 1;
        Ok(json!({ "cleared": true, "revision": self.goal_revision }))
    }

    async fn task_command(
        &mut self,
        method: &str,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let native_id = self.session_native_id()?;
        match method {
            "tasks/list" => {
                let app = self.app.as_mut().context("codex app-server missing")?;
                let result = call_app(
                    app,
                    rx,
                    deferred,
                    "thread/backgroundTerminals/list",
                    json!({ "threadId": native_id }),
                    APP_CALL_TIMEOUT,
                )
                .await?;
                let tasks = result
                    .get("data")
                    .and_then(Value::as_array)
                    .map(|items| items.iter().map(map_task).collect::<Vec<_>>())
                    .unwrap_or_default();
                if tasks.len() != self.tasks_count {
                    self.tasks_count = tasks.len();
                    self.tasks_revision += 1;
                }
                Ok(json!({ "revision": self.tasks_revision, "tasks": tasks }))
            }
            "task/output" => {
                let task_id = params
                    .get("task_id")
                    .and_then(Value::as_str)
                    .context("task/output requires task_id")?;
                let app = self.app.as_mut().context("codex app-server missing")?;
                let terminals = call_app(
                    app,
                    rx,
                    deferred,
                    "thread/backgroundTerminals/list",
                    json!({ "threadId": native_id }),
                    APP_CALL_TIMEOUT,
                )
                .await?;
                let item_id = terminals
                    .get("data")
                    .and_then(Value::as_array)
                    .and_then(|items| {
                        items.iter().find(|item| {
                            item.get("processId").and_then(Value::as_str) == Some(task_id)
                        })
                    })
                    .and_then(|item| item.get("itemId"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let Some(item_id) = item_id else {
                    return Err(contract_error("not_found", "No such background task"));
                };
                let app = self.app.as_mut().context("codex app-server missing")?;
                let items = call_app(
                    app,
                    rx,
                    deferred,
                    "thread/items/list",
                    json!({
                        "threadId": native_id,
                        "limit": 100,
                        "sortDirection": "desc",
                        "deferOutput": false,
                    }),
                    APP_CALL_TIMEOUT,
                )
                .await?;
                let output = items
                    .get("data")
                    .and_then(Value::as_array)
                    .and_then(|items| {
                        items.iter().find(|item| {
                            item.get("id").and_then(Value::as_str) == Some(item_id.as_str())
                        })
                    })
                    .and_then(|item| item.get("aggregatedOutput"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                Ok(json!({
                    "cursor": params.get("cursor").cloned().unwrap_or(json!("0")),
                    "output": output,
                    "truncated": false,
                    "next_cursor": Value::Null,
                }))
            }
            _ => {
                let task_id = params
                    .get("task_id")
                    .and_then(Value::as_str)
                    .context("task/stop requires task_id")?;
                let app = self.app.as_mut().context("codex app-server missing")?;
                let result = call_app(
                    app,
                    rx,
                    deferred,
                    "thread/backgroundTerminals/terminate",
                    json!({ "threadId": native_id, "processId": task_id }),
                    APP_CALL_TIMEOUT,
                )
                .await?;
                Ok(json!({
                    "status": if result.get("terminated").and_then(Value::as_bool) == Some(true) {
                        "stopped"
                    } else {
                        "failed"
                    },
                }))
            }
        }
    }

    async fn commands_list(
        &mut self,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        self.refresh_commands(rx, deferred).await?;
        Ok(json!({
            "revision": self.commands_revision,
            "commands": self.commands.clone(),
        }))
    }

    /// Rebuild the slash-command catalog from Codex skills. Only skills that can
    /// actually be invoked through `turn/start.command` are listed.
    async fn refresh_commands(
        &mut self,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<()> {
        let cwd = self
            .session
            .as_ref()
            .map(|session| session.cwd.clone())
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        self.ensure_app(&cwd, rx, deferred).await?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let result = call_app(
            app,
            rx,
            deferred,
            "skills/list",
            json!({ "cwds": [cwd], "forceReload": false }),
            APP_CALL_TIMEOUT,
        )
        .await?;
        let mut commands = Vec::new();
        let mut skills = HashMap::new();
        let mut used = std::collections::HashSet::new();
        for entry in result
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
        {
            for skill in entry
                .get("skills")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
            {
                if skill.get("enabled").and_then(Value::as_bool) == Some(false) {
                    continue;
                }
                let native_name = skill.get("name").and_then(Value::as_str).unwrap_or_default();
                let path = skill.get("path").and_then(Value::as_str).unwrap_or_default();
                if native_name.is_empty() || path.is_empty() {
                    continue;
                }
                let name = unique_command_name(native_name, &mut used);
                let description = skill
                    .get("shortDescription")
                    .and_then(Value::as_str)
                    .or_else(|| skill.get("description").and_then(Value::as_str))
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("")
                    .to_string();
                let source = if skill.get("pluginId").and_then(Value::as_str).is_some() {
                    "plugin"
                } else {
                    "agent"
                };
                commands.push(json!({
                    "name": name,
                    "description": description,
                    "source": source,
                    "available": "idle",
                    "accepts_arguments": true,
                }));
                skills.insert(
                    name,
                    SkillRef {
                        native_name: native_name.to_string(),
                        path: path.to_string(),
                    },
                );
            }
        }
        commands.sort_by_key(|command| {
            command
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        });
        if commands != self.commands {
            self.commands_revision += 1;
            self.commands = commands;
            let revision = self.commands_revision;
            let commands = self.commands.clone();
            self.command_skills = skills;
            self.emit("commands/updated", json!({ "revision": revision, "commands": commands }))
                .await?;
        } else {
            self.command_skills = skills;
        }
        Ok(())
    }

    async fn models_list(
        &mut self,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        self.ensure_app(&cwd, rx, deferred).await?;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let result = call_app(app, rx, deferred, "model/list", json!({}), APP_CALL_TIMEOUT).await?;
        let raw = result
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .or_else(|| result.as_array().cloned())
            .unwrap_or_default();
        let mut models = Vec::new();
        for item in raw {
            let id = item
                .get("id")
                .or_else(|| item.get("model"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            if id.is_empty() || item.get("hidden").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let name = item
                .get("displayName")
                .or_else(|| item.get("name"))
                .and_then(Value::as_str)
                .unwrap_or(id);
            let description = item.get("description").and_then(Value::as_str).unwrap_or("");
            let reasoning_efforts = item
                .get("supportedReasoningEfforts")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|effort| {
                            let id = effort
                                .get("reasoningEffort")
                                .or_else(|| effort.get("id"))
                                .and_then(Value::as_str)?;
                            Some(json!({
                                "id": id,
                                "description": effort
                                    .get("description")
                                    .and_then(Value::as_str)
                                    .unwrap_or(""),
                            }))
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            models.push(json!({
                "id": id,
                "name": name,
                "description": description,
                "reasoning_efforts": reasoning_efforts,
            }));
        }
        Ok(json!({ "models": models.clone(), "data": models }))
    }

    async fn turn_start(
        &mut self,
        params: Value,
        rx: &mut mpsc::UnboundedReceiver<Inbound>,
        deferred: &mut VecDeque<Inbound>,
    ) -> Result<Value> {
        let (native_id, default_model, default_effort) = {
            let session = self.session.as_ref().context("no active adapter session")?;
            (
                session.native_id.clone(),
                session.model.clone(),
                session.reasoning_effort.clone(),
            )
        };
        let client_turn_id = params
            .get("client_turn_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let input = match params.get("command") {
            Some(command) if command.get("name").and_then(Value::as_str).is_some_and(|name| !name.is_empty()) => {
                let name = command
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let Some(skill) = self.command_skills.get(name).cloned() else {
                    return Err(contract_error(
                        "unsupported_command",
                        format!("Unknown or unavailable command `/{name}`"),
                    ));
                };
                let mut input = vec![json!({
                    "type": "skill",
                    "name": skill.native_name,
                    "path": skill.path,
                })];
                if let Some(arguments) = command
                    .get("arguments")
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                {
                    input.push(json!({ "type": "text", "text": arguments }));
                }
                input
            }
            _ => app_input(&params)?,
        };
        self.last_error = None;
        let app = self.app.as_mut().context("codex app-server missing")?;
        let mut request = json!({
            "threadId": native_id,
            "clientUserMessageId": client_turn_id,
            "input": input,
        });
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(default_model);
        if let Some(model) = model {
            request["model"] = json!(model);
        }
        let effort = params
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(default_effort);
        if let Some(effort) = effort {
            request["effort"] = json!(effort);
        }
        let result = call_app(app, rx, deferred, "turn/start", request, APP_CALL_TIMEOUT).await?;
        let turn_id = result
            .pointer("/turn/id")
            .and_then(Value::as_str)
            .unwrap_or(&client_turn_id)
            .to_string();
        self.turn = Some(Turn {
            id: turn_id.clone(),
        });
        Ok(json!({ "turn_id": turn_id }))
    }

    async fn turn_cancel(&mut self, params: &Value) -> Result<()> {
        let Some(session) = self.session.as_ref() else {
            return Ok(());
        };
        let turn_id = params
            .get("turn_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| self.turn.as_ref().map(|turn| turn.id.clone()));
        let Some(turn_id) = turn_id else {
            return Ok(());
        };
        if let Some(app) = self.app.as_mut() {
            let _ = app
                .notify(
                    "turn/interrupt",
                    json!({ "threadId": session.native_id, "turnId": turn_id }),
                )
                .await;
        }
        Ok(())
    }

    async fn handle_client_response(&mut self, value: &Value) -> Result<()> {
        let Some(id) = value
            .get("id")
            .and_then(jsonrpc_id_to_string)
            .and_then(|id| id.parse::<u64>().ok())
        else {
            return Ok(());
        };
        let Some(approval_id) = self.approval_by_client_request.remove(&id) else {
            return Ok(());
        };
        let Some(pending) = self.approvals.remove(&approval_id) else {
            return Ok(());
        };
        let result = value.get("result").cloned().unwrap_or(Value::Null);
        let decision = result
            .get("decision_id")
            .and_then(Value::as_str)
            .unwrap_or("cancel");
        self.finish_approval(pending, decision).await
    }

    async fn handle_approval_notification(&mut self, params: &Value) -> Result<()> {
        let Some(approval_id) = params.get("approval_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(pending) = self.approvals.remove(approval_id) else {
            return Ok(());
        };
        self.approval_by_client_request
            .remove(&pending.client_request_id);
        let decision = params
            .get("decision_id")
            .and_then(Value::as_str)
            .unwrap_or("cancel");
        self.finish_approval(pending, decision).await
    }

    async fn finish_approval(&mut self, pending: PendingApproval, decision: &str) -> Result<()> {
        let result = match pending.protocol {
            ApprovalProtocol::Item => json!({
                "decision": match decision {
                    "accept" | "always_allow" => "accept",
                    "accept_for_session" => "acceptForSession",
                    "decline" => "decline",
                    _ => "cancel",
                }
            }),
            ApprovalProtocol::Exec | ApprovalProtocol::Patch => json!({
                "decision": match decision {
                    "accept" | "always_allow" => "approved",
                    "accept_for_session" => "approved_for_session",
                    "decline" => "denied",
                    _ => "abort",
                }
            }),
            ApprovalProtocol::Permissions => match decision {
                "accept" | "always_allow" => json!({
                    "permissions": pending.permissions.clone().unwrap_or_else(|| json!({})),
                    "scope": "turn",
                }),
                "accept_for_session" => json!({
                    "permissions": pending.permissions.clone().unwrap_or_else(|| json!({})),
                    "scope": "session",
                }),
                _ => json!({ "permissions": {}, "scope": "turn" }),
            },
        };
        if let Some(app) = self.app.as_mut() {
            let _ = app
                .send(&json!({
                    "jsonrpc": "2.0",
                    "id": pending.app_request_id,
                    "result": result,
                }))
                .await;
        }
        Ok(())
    }

    async fn handle_app(&mut self, value: Value) -> Result<()> {
        let method = value
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        if value.get("id").is_some() && !method.is_empty() {
            return self.forward_app_request(&value).await;
        }
        match method.as_str() {
            "item/agentMessage/delta" => {
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let delta = params
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() && !delta.is_empty() {
                    self.emit(
                        "item/delta",
                        json!({ "item_id": item_id, "channel": "text", "delta": delta }),
                    )
                    .await?;
                }
            }
            "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let delta = params
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() && !delta.is_empty() {
                    self.emit(
                        "item/delta",
                        json!({ "item_id": item_id, "channel": "reasoning", "delta": delta }),
                    )
                    .await?;
                }
            }
            "item/commandExecution/outputDelta" | "item/fileChange/outputDelta" => {
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let delta = params
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() && !delta.is_empty() {
                    self.emit(
                        "item/delta",
                        json!({ "item_id": item_id, "channel": "stdout", "delta": delta }),
                    )
                    .await?;
                }
            }
            "item/plan/delta" => {
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let delta = params
                    .get("delta")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() && !delta.is_empty() {
                    self.emit(
                        "item/delta",
                        json!({ "item_id": item_id, "channel": "text", "delta": delta }),
                    )
                    .await?;
                }
            }
            "item/started" | "item/updated" | "item/completed" => {
                if let Some(item) = params.get("item") {
                    self.emit_item(item, &method).await?;
                }
            }
            "item/fileChange/patchUpdated" => {
                let item_id = params
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if !item_id.is_empty() {
                    let changes = map_file_changes(params.get("changes").unwrap_or(&Value::Null));
                    self.emit(
                        "item/updated",
                        json!({
                            "item": {
                                "id": item_id,
                                "kind": "file_change",
                                "status": "running",
                                "title": "Edit files",
                                "changes": changes,
                                "applied": "partial",
                            }
                        }),
                    )
                    .await?;
                }
            }
            "turn/diff/updated" => {
                if let Some(diff) = diff_event(&params) {
                    self.emit("diff/updated", diff).await?;
                }
            }
            "error" => {
                if params.get("willRetry").and_then(Value::as_bool) != Some(true) {
                    let message = params
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or("Codex reported an error")
                        .to_string();
                    let code = error_code_for(&message);
                    if code == "auth_required" && self.turn.is_some() {
                        self.emit("auth/required", json!({ "reason": message }))
                            .await?;
                    }
                    self.last_error = Some((code, message));
                }
            }
            "thread/compacted" => {
                let turn_id = params.get("turnId").and_then(Value::as_str);
                let replaced: Vec<String> = turn_id
                    .filter(|value| !value.is_empty())
                    .map(|value| vec![value.to_string()])
                    .unwrap_or_default();
                self.emit(
                    "context/compacted",
                    json!({ "replaced_turn_ids": replaced, "summary": Value::Null }),
                )
                .await?;
            }
            "thread/goal/updated" => {
                if let Some(goal) = params.get("goal") {
                    self.goal_revision += 1;
                    let revision = self.goal_revision;
                    self.emit(
                        "goal/updated",
                        json!({ "goal": map_goal(goal, revision), "revision": revision }),
                    )
                    .await?;
                }
            }
            "thread/goal/cleared" => {
                self.goal_revision += 1;
                let revision = self.goal_revision;
                self.emit(
                    "goal/updated",
                    json!({ "goal": Value::Null, "revision": revision }),
                )
                .await?;
            }
            "thread/settings/updated" => {
                self.modes_revision += 1;
                let revision = self.modes_revision;
                let mode = params
                    .pointer("/threadSettings/collaborationMode/mode")
                    .and_then(Value::as_str)
                    .unwrap_or("default")
                    .to_string();
                if let Some(session) = self.session.as_mut() {
                    session.mode = Some(mode.clone());
                }
                self.emit(
                    "modes/updated",
                    json!({
                        "revision": revision,
                        "current": mode,
                        "modes": [
                            { "id": "default", "name": "Default", "description": "" },
                            { "id": "plan", "name": "Plan", "description": "" }
                        ],
                    }),
                )
                .await?;
            }
            "skills/changed" => {
                self.commands_dirty = true;
            }
            "thread/tokenUsage/updated" => {
                let usage = params
                    .get("tokenUsage")
                    .or_else(|| params.get("usage"))
                    .cloned()
                    .unwrap_or_else(|| params.clone());
                self.emit("usage/updated", json!({ "usage": usage })).await?;
            }
            "account/rateLimits/updated" => {
                let limits = params
                    .get("rateLimits")
                    .or_else(|| params.get("rate_limit"))
                    .cloned()
                    .unwrap_or_else(|| params.clone());
                let mut event = json!({ "scope": "account", "rate_limit": limits });
                if let Some(retry) = params
                    .pointer("/rateLimits/retryAfterMs")
                    .or_else(|| params.pointer("/retry_after_ms"))
                    .and_then(Value::as_u64)
                {
                    event["retry_after_ms"] = json!(retry);
                }
                self.emit("rate_limit", event).await?;
            }
            "turn/completed" => {
                let status = params
                    .pointer("/turn/status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");
                let mut event = json!({
                    "status": match status {
                        "completed" => "completed",
                        "interrupted" => "cancelled",
                        "failed" => "failed",
                        _ => status,
                    }
                });
                if status == "failed" {
                    if let Some((code, message)) = self.last_error.take() {
                        event["error"] = json!({ "code": code, "message": message });
                    } else if let Some(error) = params
                        .pointer("/turn/error/message")
                        .and_then(Value::as_str)
                    {
                        event["error"] = json!({
                            "code": error_code_for(error),
                            "message": error,
                        });
                    }
                }
                self.emit("turn/completed", event).await?;
                self.turn = None;
                self.approvals.clear();
                self.approval_by_client_request.clear();
            }
            _ => {}
        }
        Ok(())
    }

    async fn emit_item(&mut self, item: &Value, phase: &str) -> Result<()> {
        let item_type = item.get("type").and_then(Value::as_str).unwrap_or_default();
        let item_id = item.get("id").and_then(Value::as_str).unwrap_or_default();
        if item_id.is_empty() {
            return Ok(());
        }
        let completed = phase == "item/completed";
        match item_type {
            "agentMessage" => {
                if completed && let Some(text) = item.get("text").and_then(Value::as_str) {
                    self.emit(
                        "item/completed",
                        json!({
                            "item": {
                                "id": item_id,
                                "kind": "message",
                                "status": "completed",
                                "text": text,
                            }
                        }),
                    )
                    .await?;
                }
            }
            "reasoning" => {
                let text = item
                    .get("summary")
                    .or_else(|| item.get("text"))
                    .or_else(|| item.get("title"))
                    .and_then(display_text);
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({
                        "item": {
                            "id": item_id,
                            "kind": "reasoning",
                            "status": if completed { "completed" } else { "running" },
                            "text": text,
                        }
                    }),
                )
                .await?;
            }
            "commandExecution" => {
                let command = item
                    .get("command")
                    .and_then(Value::as_str)
                    .unwrap_or("command");
                let status = match item
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                {
                    "inProgress" => "running",
                    "completed" => "completed",
                    "failed" | "declined" => "failed",
                    "interrupted" => "cancelled",
                    _ if completed => "completed",
                    _ => "running",
                };
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({
                        "item": {
                            "id": item_id,
                            "kind": "tool_call",
                            "status": status,
                            "title": command,
                            "command": command,
                            "exit_code": item.get("exitCode").cloned(),
                        }
                    }),
                )
                .await?;
            }
            "mcpToolCall" => {
                let server = item.get("server").and_then(Value::as_str).unwrap_or("MCP");
                let tool = item.get("tool").and_then(Value::as_str).unwrap_or("tool");
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({
                        "item": {
                            "id": item_id,
                            "kind": "tool_call",
                            "status": if completed { "completed" } else { "running" },
                            "title": format!("{server} / {tool}"),
                        }
                    }),
                )
                .await?;
            }
            "fileChange" => {
                let status = item
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or(if completed { "completed" } else { "inProgress" });
                let changes = map_file_changes(item.get("changes").unwrap_or(&Value::Null));
                let mut mapped = json!({
                    "id": item_id,
                    "kind": "file_change",
                    "status": match status {
                        "completed" => "completed",
                        "failed" | "declined" => "failed",
                        _ if completed => "completed",
                        _ => "running",
                    },
                    "title": "Edit files",
                    "changes": changes,
                    "applied": applied_state(status),
                    "extensions": { "native_name": "apply_patch" },
                });
                if status == "failed" {
                    mapped["apply_error"] = item
                        .get("error")
                        .cloned()
                        .unwrap_or_else(|| json!("Codex could not apply the change"));
                }
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({ "item": mapped }),
                )
                .await?;
                if completed
                    && let Some(diff) = file_change_diff(item)
                {
                    self.emit("diff/updated", diff).await?;
                }
            }
            "collabAgentToolCall" => {
                let tool = item.get("tool").and_then(Value::as_str).unwrap_or("agent");
                if let Some(states) = item.get("agentsStates").and_then(Value::as_object) {
                    for (agent_id, state) in states {
                        let status = state
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or("running");
                        self.subagents.insert(
                            agent_id.clone(),
                            json!({
                                "id": agent_id,
                                "name": agent_id,
                                "role": item.get("model").cloned().unwrap_or(Value::Null),
                                "status": match status {
                                    "completed" => "completed",
                                    "interrupted" | "shutdown" => "cancelled",
                                    "errored" | "notFound" | "failed" => "failed",
                                    _ => "running",
                                },
                                "result": state.get("message").cloned().unwrap_or(Value::Null),
                                "parent_item_id": item_id,
                            }),
                        );
                    }
                    self.subagents_revision += 1;
                    let revision = self.subagents_revision;
                    let mut list = self.subagents.values().cloned().collect::<Vec<_>>();
                    list.sort_by_key(|entry| {
                        entry
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    });
                    self.emit(
                        "subagents/updated",
                        json!({ "revision": revision, "subagents": list }),
                    )
                    .await?;
                }
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({
                        "item": {
                            "id": item_id,
                            "kind": "subagent",
                            "status": if completed { "completed" } else { "running" },
                            "title": format!("Subagent: {tool}"),
                            "extensions": { "native_name": tool },
                        }
                    }),
                )
                .await?;
            }
            "webSearch" => {
                let query = item
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                self.emit(
                    if completed {
                        "item/completed"
                    } else {
                        "item/started"
                    },
                    json!({
                        "item": {
                            "id": item_id,
                            "kind": "tool_call",
                            "status": if completed { "completed" } else { "running" },
                            "title": format!("Web search: {query}"),
                        }
                    }),
                )
                .await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn forward_app_request(&mut self, value: &Value) -> Result<()> {
        let method = value
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = value.get("params").cloned().unwrap_or(Value::Null);
        let app_request_id = value.get("id").cloned().unwrap_or(Value::Null);
        let (protocol, kind, proposal, permissions, allow_session) = match method {
            "item/commandExecution/requestApproval" => (
                ApprovalProtocol::Item,
                "command",
                json!({
                    "command": params.get("command").cloned().unwrap_or(Value::Null),
                    "cwd": params.get("cwd").cloned().unwrap_or(Value::Null),
                    "reason": params.get("reason").cloned().unwrap_or(Value::Null),
                }),
                None,
                decisions_allow_session(params.get("availableDecisions")),
            ),
            "item/fileChange/requestApproval" => (
                ApprovalProtocol::Item,
                "file_change",
                json!({
                    "command": params
                        .get("changes")
                        .map(file_change_summary)
                        .unwrap_or_else(|| "Apply proposed edits".to_string()),
                    "cwd": params.get("cwd").cloned().unwrap_or(Value::Null),
                    "reason": params
                        .get("reason")
                        .cloned()
                        .unwrap_or_else(|| json!("Apply proposed edits")),
                }),
                None,
                decisions_allow_session(params.get("availableDecisions")),
            ),
            "item/permissions/requestApproval" => (
                ApprovalProtocol::Permissions,
                "tool",
                json!({
                    "title": "Requested permissions",
                    "permissions": params.get("permissions").cloned().unwrap_or(Value::Null),
                    "reason": params.get("reason").cloned().unwrap_or(Value::Null),
                }),
                params.get("permissions").cloned(),
                false,
            ),
            "execCommandApproval" => (
                ApprovalProtocol::Exec,
                "command",
                json!({
                    "command": params.get("command").map(command_array).unwrap_or_default(),
                    "cwd": params.get("cwd").cloned().unwrap_or(Value::Null),
                    "reason": params.get("reason").cloned().unwrap_or(Value::Null),
                }),
                None,
                true,
            ),
            "applyPatchApproval" => (
                ApprovalProtocol::Patch,
                "file_change",
                json!({
                    "command": "Apply proposed edits",
                    "cwd": params.get("cwd").cloned().unwrap_or(Value::Null),
                    "reason": params.get("reason").cloned().unwrap_or(Value::Null),
                }),
                None,
                true,
            ),
            _ => {
                let _ = self
                    .write(json!({
                        "jsonrpc": "2.0",
                        "id": app_request_id,
                        "error": {
                            "code": -32601,
                            "message": format!("Unsupported app-server request `{method}`"),
                        },
                    }))
                    .await;
                return Ok(());
            }
        };
        let client_request_id = self.next_client_request;
        self.next_client_request += 1;
        let approval_id = format!("approval-{client_request_id}");
        let mut options = vec![
            json!({ "id": "accept", "label": "允许一次", "scope": "once" }),
            json!({ "id": "decline", "label": "拒绝" }),
            json!({ "id": "cancel", "label": "取消" }),
        ];
        if allow_session {
            options.insert(
                1,
                json!({ "id": "accept_for_session", "label": "本会话允许", "scope": "session" }),
            );
        }
        let pending = PendingApproval {
            client_request_id,
            app_request_id,
            protocol,
            permissions,
        };
        self.approvals.insert(approval_id.clone(), pending);
        self.approval_by_client_request
            .insert(client_request_id, approval_id.clone());
        self.write(json!({
            "jsonrpc": "2.0",
            "id": client_request_id,
            "method": "approval/request",
            "params": {
                "approval_id": approval_id,
                "kind": kind,
                "proposal": proposal,
                "options": options,
                "expires_at": (chrono::Utc::now() + chrono::Duration::minutes(10))
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            },
        }))
        .await?;
        Ok(())
    }

    async fn emit(&mut self, kind: &str, extra: Value) -> Result<()> {
        let session_id = self
            .session
            .as_ref()
            .map(|session| session.session_id.clone())
            .unwrap_or_default();
        let turn_id = self
            .turn
            .as_ref()
            .map(|turn| turn.id.clone())
            .unwrap_or_default();
        self.seq += 1;
        let mut event = json!({
            "session_id": session_id,
            "turn_id": turn_id,
            "seq": self.seq,
            "kind": kind,
        });
        if let (Some(event), Some(extra)) = (event.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                event.insert(key.clone(), value.clone());
            }
        }
        self.write(json!({
            "jsonrpc": "2.0",
            "method": kind,
            "params": event,
        }))
        .await
    }
}

/// Map the Bridge's `ApprovalMode` values onto Codex app-server policies.
fn map_goal(goal: &Value, revision: u64) -> Value {
    let status = match goal.get("status").and_then(Value::as_str).unwrap_or_default() {
        "active" => "active",
        "paused" => "paused",
        "blocked" => "blocked",
        "complete" => "complete",
        "usageLimited" | "budgetLimited" => "usage_limited",
        other => other,
    };
    let mut mapped = json!({
        "objective": goal.get("objective").and_then(Value::as_str).unwrap_or_default(),
        "status": status,
        "revision": revision,
        "usage": {
            "tokens_used": goal.get("tokensUsed").cloned().unwrap_or(json!(0)),
            "token_budget": goal.get("tokenBudget").cloned().unwrap_or(Value::Null),
            "time_used_seconds": goal.get("timeUsedSeconds").cloned().unwrap_or(json!(0)),
        },
    });
    if let Some(updated_at) = goal.get("updatedAt").and_then(Value::as_i64) {
        mapped["updated_at"] = json!(updated_at);
    }
    mapped
}

fn map_task(task: &Value) -> Value {
    let command = task.get("command").and_then(Value::as_str).unwrap_or("");
    json!({
        "id": task.get("processId").cloned().unwrap_or(Value::Null),
        "kind": "terminal",
        "title": command,
        "command": command,
        "cwd": task.get("cwd").cloned().unwrap_or(Value::Null),
        "status": "running",
        "can_stop": true,
        "extensions": { "item_id": task.get("itemId").cloned().unwrap_or(Value::Null) },
    })
}

fn unique_command_name(native: &str, used: &mut std::collections::HashSet<String>) -> String {
    let mut name = String::new();
    for ch in native.chars().flat_map(char::to_lowercase) {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            name.push(ch);
        } else if !name.ends_with('-') {
            name.push('-');
        }
    }
    let name = name.trim_matches('-');
    let mut name = name.chars().take(64).collect::<String>();
    if name.is_empty() || !name.starts_with(|ch: char| ch.is_ascii_alphanumeric()) {
        name = format!("skill-{name}");
    }
    let mut candidate = name.clone();
    let mut index = 2;
    while !used.insert(candidate.clone()) {
        let suffix = format!("-{index}");
        let base = name
            .chars()
            .take(64usize.saturating_sub(suffix.len()))
            .collect::<String>();
        candidate = format!("{base}{suffix}");
        index += 1;
    }
    candidate
}

fn map_file_changes(changes: &Value) -> Vec<Value> {
    changes
        .as_array()
        .map(|changes| changes.iter().map(map_file_change).collect())
        .unwrap_or_default()
}

fn map_file_change(change: &Value) -> Value {
    let path = change
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let kind = change.get("kind").cloned().unwrap_or(Value::Null);
    let kind_name = kind
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("update");
    let move_path = kind.get("movePath").and_then(Value::as_str);
    let diff = change
        .get("diff")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let (additions, deletions) = diff_stats(diff);
    let mut mapped = json!({
        "path": move_path.unwrap_or(path),
        "change_kind": match (kind_name, move_path) {
            ("add", _) => "add",
            ("delete", _) => "delete",
            ("update", Some(_)) => "rename",
            _ => "update",
        },
        "diff": diff,
        "additions": additions,
        "deletions": deletions,
        "binary": false,
    });
    if let Some(old) = move_path.map(|_| path) {
        mapped["old_path"] = json!(old);
    }
    mapped
}

fn diff_stats(diff: &str) -> (u64, u64) {
    let mut additions = 0;
    let mut deletions = 0;
    for line in diff.lines() {
        if line.starts_with("+++") || line.starts_with("---") {
            continue;
        }
        if line.starts_with('+') {
            additions += 1;
        } else if line.starts_with('-') {
            deletions += 1;
        }
    }
    (additions, deletions)
}

fn applied_state(status: &str) -> &'static str {
    match status {
        "completed" => "applied",
        "declined" => "not_applied",
        _ => "partial",
    }
}

fn collaboration_mode(mode: &str, model: Option<String>) -> Value {
    json!({
        "mode": if mode.eq_ignore_ascii_case("plan") { "plan" } else { "default" },
        "settings": { "model": model.unwrap_or_default() },
    })
}

fn approval_policy_for(value: Option<&str>) -> &'static str {
    match value.map(str::trim) {
        Some("manual") => "untrusted",
        Some("auto") => "never",
        _ => "on-request",
    }
}

/// Best-effort mapping from upstream error text to contract error codes.
fn error_code_for(message: &str) -> String {
    let lower = message.to_ascii_lowercase();
    if lower.contains("rate limit") || lower.contains("429") {
        "rate_limited"
    } else if lower.contains("context") && lower.contains("length") {
        "context_length"
    } else if lower.contains("auth") || lower.contains("login") || lower.contains("401") {
        "auth_required"
    } else if lower.contains("model") && (lower.contains("unavailable") || lower.contains("not found")) {
        "model_unavailable"
    } else if lower.contains("permission") || lower.contains("denied") {
        "permission_denied"
    } else if lower.contains("timeout") || lower.contains("timed out") {
        "timeout"
    } else {
        "internal"
    }
    .to_string()
}

fn app_input(params: &Value) -> Result<Vec<Value>> {
    let Some(items) = params.get("input").and_then(Value::as_array) else {
        return Ok(vec![json!({ "type": "text", "text": "" })]);
    };
    let mut input = Vec::with_capacity(items.len());
    for item in items {
        match item.get("type").and_then(Value::as_str) {
            Some("text") => {
                let text = item
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| contract_error("protocol_error", "text input is missing text"))?;
                input.push(json!({ "type": "text", "text": text }));
            }
            Some(kind @ ("image" | "file")) => {
                return Err(contract_error(
                    "unsupported_config",
                    format!("{kind} attachments are not supported by this adapter"),
                ));
            }
            Some(kind) => {
                return Err(contract_error(
                    "unsupported_config",
                    format!("input item type `{kind}` is not supported by this adapter"),
                ));
            }
            None => {
                return Err(contract_error(
                    "protocol_error",
                    "input item is missing its type",
                ));
            }
        }
    }
    if input.is_empty() {
        input.push(json!({ "type": "text", "text": "" }));
    }
    Ok(input)
}

fn display_text(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            value.as_array().map(|items| {
                items
                    .iter()
                    .filter_map(display_text)
                    .collect::<Vec<_>>()
                    .join("\n")
            })
        })
        .or_else(|| value.get("text").and_then(Value::as_str).map(str::to_owned))
        .filter(|text| !text.trim().is_empty())
}

fn file_change_diff(item: &Value) -> Option<Value> {
    let changes = item.get("changes")?.as_array()?;
    if changes.is_empty() {
        return None;
    }
    let files = changes
        .iter()
        .filter_map(|change| change.get("path").and_then(Value::as_str))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let patch = changes
        .iter()
        .filter_map(|change| change.get("diff").and_then(Value::as_str))
        .filter(|diff| !diff.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let (additions, deletions) = changes.iter().fold((0, 0), |(added, removed), change| {
        let diff = change.get("diff").and_then(Value::as_str).unwrap_or_default();
        let (add, del) = diff_stats(diff);
        (added + add, removed + del)
    });
    Some(json!({
        "files": files,
        "patch": (!patch.is_empty()).then_some(patch),
        "additions": additions,
        "deletions": deletions,
    }))
}

fn diff_event(params: &Value) -> Option<Value> {
    let patch = params
        .get("diff")
        .or_else(|| params.get("patch"))
        .or_else(|| params.get("unifiedDiff"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let files = params
        .get("files")
        .and_then(Value::as_array)
        .map(|files| {
            files
                .iter()
                .filter_map(|file| file.as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if files.is_empty() && patch.is_none() {
        return None;
    }
    Some(json!({
        "files": files,
        "patch": patch,
        "additions": params.get("additions").or_else(|| params.get("added")).cloned(),
        "deletions": params.get("deletions").or_else(|| params.get("removed")).cloned(),
        "summary": params.get("summary").cloned(),
    }))
}

fn decisions_allow_session(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items.iter().any(|item| {
                item.as_str() == Some("acceptForSession")
                    || item.get("decision").and_then(Value::as_str) == Some("acceptForSession")
                    || item.get("id").and_then(Value::as_str) == Some("acceptForSession")
            })
        })
        .unwrap_or(true)
}

fn command_array(value: &Value) -> String {
    value
        .as_array()
        .map(|parts| {
            parts
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_else(|| value.as_str().unwrap_or_default().to_string())
}

fn file_change_summary(changes: &Value) -> String {
    let paths = changes
        .as_array()
        .map(|changes| {
            changes
                .iter()
                .filter_map(|change| change.get("path").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    if paths.is_empty() {
        "Apply proposed edits".to_string()
    } else {
        format!("Apply proposed edits: {paths}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initialize_advertises_the_documented_capabilities() {
        let capabilities = capabilities();
        for expected in [
            "streaming",
            "approvals",
            "diff",
            "reasoning",
            "auth",
            "model_catalog",
            "usage",
            "approval_policy",
            "fork",
            "compact",
            "conversation_revert",
            "steer",
            "commands",
            "goal",
            "background_tasks",
            "modes",
            "subagents",
            "scheduled_tasks",
        ] {
            assert!(
                capabilities.iter().any(|value| value == expected),
                "missing capability {expected}"
            );
        }
    }

    #[test]
    fn approval_policy_maps_bridge_modes() {
        assert_eq!(approval_policy_for(Some("manual")), "untrusted");
        assert_eq!(approval_policy_for(Some("auto")), "never");
        assert_eq!(approval_policy_for(Some("smart")), "on-request");
        assert_eq!(approval_policy_for(None), "on-request");
    }

    #[test]
    fn adapter_input_rejects_attachments_instead_of_dropping_them() {
        let input = app_input(&json!({
            "input": [
                { "type": "text", "text": "hello" },
                { "type": "image", "url": "file:///tmp/a.png" }
            ]
        }));
        assert!(input.is_err(), "attachments must not be dropped silently");
    }

    #[test]
    fn command_names_are_contract_safe_and_unique() {
        let mut used = std::collections::HashSet::new();
        assert_eq!(unique_command_name("documents:documents", &mut used), "documents-documents");
        assert_eq!(unique_command_name("documents:documents", &mut used), "documents-documents-2");
        assert_eq!(unique_command_name("/Review!", &mut used), "review");
    }

    #[test]
    fn file_changes_map_to_contract_changes() {
        let changes = json!([
            {
                "path": "src/main.rs",
                "kind": { "type": "update" },
                "diff": "--- a/src/main.rs\n+++ b/src/main.rs\n@@ -1 +1 @@\n-old\n+new"
            },
            {
                "path": "old.txt",
                "kind": { "type": "update", "movePath": "new.txt" },
                "diff": ""
            }
        ]);
        let mapped = map_file_changes(&changes);
        assert_eq!(mapped[0]["change_kind"], "update");
        assert_eq!(mapped[0]["additions"], 1);
        assert_eq!(mapped[0]["deletions"], 1);
        assert_eq!(mapped[1]["change_kind"], "rename");
        assert_eq!(mapped[1]["path"], "new.txt");
        assert_eq!(mapped[1]["old_path"], "old.txt");
    }

    #[test]
    fn goals_map_codex_statuses_and_usage() {
        let goal = map_goal(
            &json!({
                "objective": "Ship it",
                "status": "budgetLimited",
                "tokensUsed": 12,
                "tokenBudget": 100,
                "timeUsedSeconds": 3
            }),
            4,
        );
        assert_eq!(goal["objective"], "Ship it");
        assert_eq!(goal["status"], "usage_limited");
        assert_eq!(goal["revision"], 4);
        assert_eq!(goal["usage"]["tokens_used"], 12);
    }

    #[test]
    fn permission_decisions_keep_the_requested_scope() {
        assert!(decisions_allow_session(Some(&json!([
            "accept",
            "acceptForSession"
        ]))));
        assert!(!decisions_allow_session(Some(&json!(["accept", "cancel"]))));
        assert!(decisions_allow_session(None));
    }

    #[test]
    fn upstream_errors_map_to_contract_codes() {
        assert_eq!(error_code_for("last status: 429 Too Many Requests"), "rate_limited");
        assert_eq!(error_code_for("context length exceeded"), "context_length");
        assert_eq!(error_code_for("login required"), "auth_required");
        assert_eq!(error_code_for("model unavailable"), "model_unavailable");
        assert_eq!(error_code_for("request timed out"), "timeout");
    }
}
