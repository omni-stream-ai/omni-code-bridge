use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::mpsc,
    time::{Duration, timeout},
};

use crate::protocol::{
    Backend, EventSink, Meta, contract_error, error_code_for, generated_id, lock, string_param,
    text_input,
};

pub struct PiBackend {
    state: Arc<Mutex<Session>>,
}

struct Session {
    session_id: String,
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    thinking: Option<String>,
    instructions: Option<String>,
    approval: String,
    turn: Option<TurnControl>,
}

struct TurnControl {
    id: String,
    commands: mpsc::UnboundedSender<Value>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            session_id: String::new(),
            native_id: String::new(),
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            model: None,
            thinking: None,
            instructions: None,
            approval: "on-request".into(),
            turn: None,
        }
    }
}

impl PiBackend {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(Session::default())),
        }
    }
}

#[async_trait]
impl Backend for PiBackend {
    fn meta(&self) -> Meta {
        Meta {
            name: "omni-pi-adapter",
            capabilities: vec![
                "streaming",
                "reasoning",
                "usage",
                "model_catalog",
                "steer",
                "auth",
            ],
            session_resume: true,
        }
    }

    async fn models(&self) -> Result<Value> {
        let value = rpc_request_once(json!({ "type": "get_available_models" })).await?;
        let models = value
            .pointer("/data/models")
            .and_then(Value::as_array)
            .map(|models| {
                models
                    .iter()
                    .map(|model| {
                        let efforts = model
                            .get("thinkingLevelMap")
                            .and_then(Value::as_object)
                            .map(|levels| {
                                levels
                                    .keys()
                                    .filter(|level| level.as_str() != "off")
                                    .map(|level| json!({ "id": level, "description": level }))
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default();
                        json!({
                            "id": format!(
                                "{}/{}",
                                model.get("provider").and_then(Value::as_str).unwrap_or_default(),
                                model.get("id").and_then(Value::as_str).unwrap_or_default(),
                            ),
                            "name": model.get("name").cloned().unwrap_or(Value::Null),
                            "reasoning_efforts": efforts,
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(json!({ "data": models }))
    }

    async fn session_new(&self, params: Value) -> Result<Value> {
        let session_id = string_param(&params, "session_id").unwrap_or_else(|| generated_id("pi"));
        let cwd = string_param(&params, "cwd")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let native_id = format!("pi-{}", uuid::Uuid::new_v4().simple());
        let mut state = lock(&self.state);
        *state = Session {
            session_id,
            native_id: native_id.clone(),
            cwd,
            model: string_param(&params, "model"),
            thinking: string_param(&params, "reasoning_effort"),
            instructions: string_param(&params, "instructions"),
            approval: string_param(&params, "approval_policy")
                .unwrap_or_else(|| "on-request".into()),
            turn: None,
        };
        Ok(json!({ "native_id": native_id, "resumable": true }))
    }

    async fn session_load(&self, params: Value) -> Result<Value> {
        let native_id = string_param(&params, "native_id")
            .ok_or_else(|| contract_error("protocol_error", "session/load requires native_id"))?;
        let mut state = lock(&self.state);
        state.session_id =
            string_param(&params, "session_id").unwrap_or_else(|| state.session_id.clone());
        state.native_id = native_id.clone();
        if let Some(cwd) = string_param(&params, "cwd") {
            state.cwd = PathBuf::from(cwd);
        }
        if let Some(model) = string_param(&params, "model") {
            state.model = Some(model);
        }
        if let Some(thinking) = string_param(&params, "reasoning_effort") {
            state.thinking = Some(thinking);
        }
        if let Some(instructions) = string_param(&params, "instructions") {
            state.instructions = Some(instructions);
        }
        if let Some(approval) = string_param(&params, "approval_policy") {
            state.approval = approval;
        }
        Ok(json!({ "native_id": native_id, "resumable": true }))
    }

    async fn session_configure(&self, params: Value) -> Result<Value> {
        let mut state = lock(&self.state);
        if state.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Change Pi configuration only while the session is idle",
            ));
        }
        if let Some(model) = string_param(&params, "model") {
            state.model = Some(model);
        }
        if let Some(thinking) = string_param(&params, "reasoning_effort") {
            state.thinking = Some(thinking);
        }
        if let Some(approval) = string_param(&params, "approval_policy") {
            state.approval = approval;
        }
        Ok(json!({ "updated": true }))
    }

    async fn turn_start(&self, params: Value, events: EventSink) -> Result<Value> {
        let prompt = text_input(&params)?;
        if prompt.trim().is_empty() {
            return Err(contract_error("protocol_error", "Turn input is empty"));
        }
        let (commands, command_rx) = mpsc::unbounded_channel();
        let snapshot = {
            let mut state = lock(&self.state);
            if state.turn.is_some() {
                return Err(contract_error(
                    "busy",
                    "This Pi session already has a running turn",
                ));
            }
            if state.native_id.is_empty() {
                state.native_id = format!("pi-{}", uuid::Uuid::new_v4().simple());
            }
            let turn_id =
                string_param(&params, "client_turn_id").unwrap_or_else(|| generated_id("pi-turn"));
            state.turn = Some(TurnControl {
                id: turn_id.clone(),
                commands: commands.clone(),
            });
            RunSnapshot {
                native_id: state.native_id.clone(),
                cwd: state.cwd.clone(),
                model: string_param(&params, "model").or_else(|| state.model.clone()),
                thinking: string_param(&params, "reasoning_effort")
                    .or_else(|| state.thinking.clone()),
                instructions: state.instructions.clone(),
                approval: state.approval.clone(),
                turn_id,
                prompt,
            }
        };
        let turn_id = snapshot.turn_id.clone();
        let state = Arc::clone(&self.state);
        tokio::spawn(async move {
            run_turn(state, snapshot, events, commands, command_rx).await;
        });
        Ok(json!({ "turn_id": turn_id }))
    }

    async fn auth_status(&self) -> Result<Value> {
        let provider = auth_provider().await?;
        let binary = pi_binary();
        let output = timeout(
            Duration::from_secs(20),
            Command::new(&binary)
                .args(["auth", "check", "--provider", &provider, "--json"])
                .output(),
        )
        .await
        .map_err(|_| contract_error("timeout", "Pi auth check timed out"))?
        .with_context(|| format!("failed to run `{binary} auth check`"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let detail = serde_json::from_str::<Value>(stdout.trim()).unwrap_or(Value::Null);
        let status = detail
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        Ok(json!({
            "authenticated": status == "ready",
            "status": if status == "ready" { "authenticated" } else { "signed_out" },
            "provider": provider,
            "method": detail.get("authType").cloned().unwrap_or(Value::Null),
            "detail": detail,
        }))
    }

    async fn auth_start(&self, _params: Value) -> Result<Value> {
        let provider = auth_provider().await?;
        let binary = pi_binary();
        Command::new(&binary)
            .args(["auth", "login", &provider])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("failed to run `{binary} auth login {provider}`"))?;
        Ok(json!({
            "login_id": generated_id("pi-login"),
            "status": "started",
            "mode": "browser",
            "provider": provider,
            "message": "Complete the sign-in in the browser window opened by Pi.",
        }))
    }

    async fn auth_cancel(&self, _params: Value) -> Result<Value> {
        Ok(json!({ "status": "cancelled" }))
    }

    async fn auth_logout(&self, _params: Value) -> Result<Value> {
        let provider = auth_provider().await?;
        let binary = pi_binary();
        let output = timeout(
            Duration::from_secs(20),
            Command::new(&binary)
                .args(["auth", "logout", &provider])
                .output(),
        )
        .await
        .map_err(|_| contract_error("timeout", "Pi logout timed out"))?
        .with_context(|| format!("failed to run `{binary} auth logout`"))?;
        Ok(json!({
            "status": if output.status.success() { "signed_out" } else { "failed" },
            "provider": provider,
            "stderr": String::from_utf8_lossy(&output.stderr).trim(),
        }))
    }

    async fn turn_steer(&self, params: Value) -> Result<Value> {
        let message = string_param(&params, "input")
            .or_else(|| string_param(&params, "message"))
            .ok_or_else(|| contract_error("protocol_error", "turn/steer requires input"))?;
        let state = lock(&self.state);
        let turn = state
            .turn
            .as_ref()
            .ok_or_else(|| contract_error("not_found", "There is no running Pi turn"))?;
        turn.commands
            .send(json!({ "type": "steer", "message": message }))
            .map_err(|_| contract_error("internal", "Pi session is no longer running"))?;
        Ok(json!({ "steered": true }))
    }

    async fn turn_cancel(&self, params: Value) -> Result<Value> {
        let turn_id = string_param(&params, "turn_id");
        let state = lock(&self.state);
        let turn = state
            .turn
            .as_ref()
            .ok_or_else(|| contract_error("not_found", "There is no running Pi turn"))?;
        if let Some(expected) = turn_id
            && expected != turn.id
        {
            return Err(contract_error(
                "not_found",
                "The requested Pi turn is not running",
            ));
        }
        turn.commands
            .send(json!({ "type": "abort" }))
            .map_err(|_| contract_error("internal", "Pi session is no longer running"))?;
        Ok(json!({ "cancelled": true }))
    }
}

struct RunSnapshot {
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    thinking: Option<String>,
    instructions: Option<String>,
    approval: String,
    turn_id: String,
    prompt: String,
}

async fn run_turn(
    state: Arc<Mutex<Session>>,
    run: RunSnapshot,
    events: EventSink,
    commands: mpsc::UnboundedSender<Value>,
    command_rx: mpsc::UnboundedReceiver<Value>,
) {
    let outcome = execute_turn(&run, &events, commands, command_rx).await;
    let (status, error) = match outcome {
        Ok(TurnOutcome::Completed) => ("completed", None),
        Ok(TurnOutcome::Cancelled) => ("cancelled", None),
        Ok(TurnOutcome::Failed(error)) => ("failed", Some(error)),
        Err(error) => {
            let message = format!("{error:#}");
            let code = error_code_for(&message);
            (
                "failed",
                Some(json!({
                    "code": code,
                    "message": message,
                    "retryable": code == "rate_limited",
                })),
            )
        }
    };
    events.completed(&run.turn_id, status, error);
    let mut guard = lock(&state);
    if guard
        .turn
        .as_ref()
        .is_some_and(|turn| turn.id == run.turn_id)
    {
        guard.turn = None;
    }
}

enum TurnOutcome {
    Completed,
    Cancelled,
    Failed(Value),
}

async fn execute_turn(
    run: &RunSnapshot,
    events: &EventSink,
    commands: mpsc::UnboundedSender<Value>,
    mut command_rx: mpsc::UnboundedReceiver<Value>,
) -> Result<TurnOutcome> {
    let binary = pi_binary();
    let session_file = session_file(&run.native_id)?;
    if let Some(parent) = session_file.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let mut command = Command::new(&binary);
    command
        .current_dir(&run.cwd)
        .arg("--mode")
        .arg("rpc")
        .arg("--session")
        .arg(&session_file);
    if let Some(model) = &run.model {
        command.arg("--model").arg(model);
    }
    if let Some(thinking) = &run.thinking {
        command.arg("--thinking").arg(thinking);
    }
    if let Some(instructions) = &run.instructions {
        command.arg("--append-system-prompt").arg(instructions);
    }
    if let Ok(paths) = std::env::var("PI_EXTENSION_PATHS") {
        for path in paths
            .split(',')
            .map(str::trim)
            .filter(|path| !path.is_empty())
        {
            command.arg("--extension").arg(path);
        }
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = command
        .spawn()
        .with_context(|| format!("failed to spawn `{binary}`"))?;
    let mut stdin = child.stdin.take().context("Pi stdin unavailable")?;
    let stdout = child.stdout.take().context("Pi stdout unavailable")?;
    let stderr = child.stderr.take().context("Pi stderr unavailable")?;
    let stderr_task = tokio::spawn(async move {
        let mut stderr = stderr;
        let mut buffer = String::new();
        let _ = stderr.read_to_string(&mut buffer).await;
        buffer
    });

    let writer = tokio::spawn(async move {
        while let Some(value) = command_rx.recv().await {
            let Ok(mut bytes) = serde_json::to_vec(&value) else {
                continue;
            };
            bytes.push(b'\n');
            if stdin.write_all(&bytes).await.is_err() || stdin.flush().await.is_err() {
                break;
            }
        }
    });

    let _ = commands.send(json!({
        "id": "prompt",
        "type": "prompt",
        "message": run.prompt,
    }));

    let message_item = format!("pi-message-{}", run.turn_id);
    let reasoning_item = format!("pi-reasoning-{}", run.turn_id);
    let mut lines = BufReader::new(stdout).lines();
    let mut stream = StreamState::default();
    let auto_approve = run.approval == "auto";

    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(error) => return Err(error.into()),
        };
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        handle_event(
            &value,
            events,
            &message_item,
            &reasoning_item,
            &mut stream,
            &commands,
            auto_approve,
        );
        if stream.settled {
            break;
        }
    }

    let _ = child.kill().await;
    let _ = child.wait().await;
    writer.abort();
    drop(commands);
    let stderr = stderr_task.await.unwrap_or_default();
    let stderr = stderr.trim();

    if stream.aborted {
        return Ok(TurnOutcome::Cancelled);
    }
    if let Some(error) = stream.final_error {
        return Ok(TurnOutcome::Failed(error));
    }
    if !stream.settled {
        let message = if stderr.is_empty() {
            "pi exited before the turn settled".to_string()
        } else {
            stderr.to_string()
        };
        let code = error_code_for(&message);
        return Ok(TurnOutcome::Failed(json!({
            "code": code,
            "message": message,
            "retryable": code == "rate_limited",
        })));
    }
    if !stream.text.trim().is_empty() {
        events.item(
            "item/completed",
            json!({
                "id": message_item,
                "kind": "message",
                "status": "completed",
                "text": stream.text,
            }),
        );
    }
    Ok(TurnOutcome::Completed)
}

#[derive(Default)]
struct StreamState {
    text: String,
    settled: bool,
    aborted: bool,
    final_error: Option<Value>,
}

fn handle_event(
    value: &Value,
    events: &EventSink,
    message_item: &str,
    reasoning_item: &str,
    stream: &mut StreamState,
    commands: &mpsc::UnboundedSender<Value>,
    auto_approve: bool,
) {
    match value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "response" => {
            if value.get("success").and_then(Value::as_bool) == Some(false)
                && value.get("command").and_then(Value::as_str) == Some("prompt")
            {
                let message = value
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("Pi rejected the prompt");
                let code = error_code_for(message);
                stream.final_error = Some(json!({
                    "code": code,
                    "message": message,
                    "retryable": code == "rate_limited",
                }));
            }
        }
        "message_update" => {
            if let Some(event) = value.get("assistantMessageEvent") {
                match event
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                {
                    "text_delta" => {
                        if let Some(delta) = event.get("delta").and_then(Value::as_str) {
                            stream.text.push_str(delta);
                            events.delta(message_item, "text", delta);
                        }
                    }
                    "thinking_delta" => {
                        if let Some(delta) = event.get("delta").and_then(Value::as_str) {
                            events.delta(reasoning_item, "reasoning", delta);
                        }
                    }
                    "toolcall_start" => {
                        let id = event.get("id").and_then(Value::as_str).unwrap_or("pi-tool");
                        let name = event
                            .get("toolName")
                            .and_then(Value::as_str)
                            .unwrap_or("tool");
                        events.item(
                            "item/started",
                            json!({
                                "id": id,
                                "kind": "tool_call",
                                "status": "running",
                                "title": name,
                                "tool_name": name,
                            }),
                        );
                    }
                    _ => {}
                }
            }
        }
        "message_end" => {
            if let Some(message) = value.get("message")
                && message.get("role").and_then(Value::as_str) == Some("assistant")
            {
                let text = message_text(message);
                if !text.trim().is_empty() {
                    stream.text = text;
                }
                if let Some(stop) = message.get("stopReason").and_then(Value::as_str) {
                    if stop == "aborted" {
                        stream.aborted = true;
                    } else if stop == "error" {
                        let message = message
                            .get("errorMessage")
                            .and_then(Value::as_str)
                            .unwrap_or("Pi reported an error");
                        let code = error_code_for(message);
                        stream.final_error = Some(json!({
                            "code": code,
                            "message": message,
                            "retryable": code == "rate_limited",
                        }));
                    }
                }
                if let Some(usage) = message.get("usage") {
                    events.emit(
                        "usage/updated",
                        json!({
                            "usage": {
                                "input_tokens": usage.get("input").cloned().unwrap_or(json!(0)),
                                "output_tokens": usage.get("output").cloned().unwrap_or(json!(0)),
                                "cache_read_tokens": usage.get("cacheRead").cloned().unwrap_or(json!(0)),
                                "cache_write_tokens": usage.get("cacheWrite").cloned().unwrap_or(json!(0)),
                            },
                            "cost_usd": usage.pointer("/cost/total").cloned().unwrap_or(Value::Null),
                        }),
                    );
                }
            }
        }
        "tool_execution_start" => {
            let id = value
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("pi-tool");
            let name = value
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or("tool");
            events.item(
                "item/started",
                json!({
                    "id": id,
                    "kind": "tool_call",
                    "status": "running",
                    "title": name,
                    "tool_name": name,
                    "input": value.get("args").cloned().unwrap_or(Value::Null),
                }),
            );
        }
        "tool_execution_end" => {
            let id = value
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("pi-tool");
            let name = value
                .get("toolName")
                .and_then(Value::as_str)
                .unwrap_or("tool");
            let failed = value
                .get("isError")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            events.item(
                "item/completed",
                json!({
                    "id": id,
                    "kind": "tool_result",
                    "status": if failed { "failed" } else { "completed" },
                    "title": name,
                    "tool_name": name,
                    "output": value.get("result").cloned().unwrap_or(Value::Null),
                }),
            );
        }
        "agent_settled" => {
            stream.settled = true;
            stream.aborted = value
                .get("aborted")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        }
        "error" => {
            let message = value
                .get("message")
                .and_then(Value::as_str)
                .or_else(|| value.pointer("/error/message").and_then(Value::as_str))
                .unwrap_or("Pi reported an error");
            let code = error_code_for(message);
            stream.final_error = Some(json!({
                "code": code,
                "message": message,
                "retryable": code == "rate_limited",
            }));
        }
        "extension_ui_request" => {
            let id = value.get("id").cloned().unwrap_or(Value::Null);
            let method = value
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let response = match method {
                "confirm" => json!({
                    "type": "extension_ui_response",
                    "id": id,
                    "confirmed": auto_approve,
                }),
                "select" | "input" | "editor" => json!({
                    "type": "extension_ui_response",
                    "id": id,
                    "cancelled": true,
                }),
                _ => return,
            };
            let _ = commands.send(response);
        }
        _ => {}
    }
}

fn message_text(message: &Value) -> String {
    message
        .get("content")
        .and_then(Value::as_array)
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|block| match block.get("type").and_then(Value::as_str) {
                    Some("text") => block.get("text").and_then(Value::as_str),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("")
        })
        .unwrap_or_default()
}

fn pi_binary() -> String {
    if let Ok(value) = std::env::var("OMNI_PI_BIN")
        && !value.trim().is_empty()
    {
        return value;
    }
    let exe = std::env::current_exe().ok();
    let mut candidates = Vec::new();
    if let Some(dir) = exe.as_ref().and_then(|exe| exe.parent()) {
        candidates.push(dir.join("vendor/pi/pi"));
        candidates.push(dir.join("vendor/pi"));
        candidates.push(dir.join("pi"));
        candidates.push(dir.join("../vendor/pi/pi"));
    }
    if cfg!(windows) {
        let mut windows = Vec::new();
        for candidate in candidates {
            windows.push(candidate.with_extension("exe"));
            windows.push(candidate);
        }
        candidates = windows;
    }
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| {
            if cfg!(windows) {
                "pi.exe".to_string()
            } else {
                "pi".to_string()
            }
        })
}

fn session_file(native_id: &str) -> Result<PathBuf> {
    let dir = std::env::var_os("OMNI_PI_SESSION_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .map(PathBuf::from)
                .map(|home| home.join(".omni-code/pi-sessions"))
        })
        .unwrap_or_else(|| std::env::temp_dir().join("omni-code-pi-sessions"));
    let safe = sanitize_native_id(native_id);
    if safe.is_empty() {
        return Err(contract_error("protocol_error", "Pi native_id is empty"));
    }
    Ok(dir.join(format!("{safe}.jsonl")))
}

async fn auth_provider() -> Result<String> {
    let state = rpc_request_once(json!({ "type": "get_state" })).await?;
    state
        .pointer("/data/model/provider")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| contract_error("internal", "Pi did not report its default model provider"))
}

async fn rpc_request_once(command: Value) -> Result<Value> {
    let binary = pi_binary();
    let mut child = Command::new(&binary)
        .arg("--mode")
        .arg("rpc")
        .arg("--no-session")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("failed to spawn `{binary}`"))?;
    let mut stdin = child.stdin.take().context("Pi stdin unavailable")?;
    let stdout = child.stdout.take().context("Pi stdout unavailable")?;
    let mut request = command;
    request["id"] = json!("probe");
    let mut bytes = serde_json::to_vec(&request)?;
    bytes.push(b'\n');
    stdin.write_all(&bytes).await?;
    stdin.flush().await?;

    let mut lines = BufReader::new(stdout).lines();
    let result = timeout(Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await? {
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value.get("type").and_then(Value::as_str) == Some("response")
                && value.get("id").and_then(Value::as_str) == Some("probe")
            {
                if value.get("success").and_then(Value::as_bool) == Some(false) {
                    anyhow::bail!(
                        "{}",
                        value
                            .get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("Pi RPC request failed")
                    );
                }
                return Ok::<Value, anyhow::Error>(value);
            }
        }
        anyhow::bail!("Pi RPC process exited before responding")
    })
    .await;
    let _ = child.kill().await;
    match result {
        Ok(value) => value,
        Err(_) => Err(anyhow::anyhow!("Pi RPC request timed out")),
    }
}

fn sanitize_native_id(native_id: &str) -> String {
    native_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '-'
            }
        })
        .collect()
}

#[allow(dead_code)]
fn path_for(native_id: &str) -> Option<PathBuf> {
    session_file(native_id)
        .ok()
        .filter(|path| Path::new(path).exists())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_assistant_text() {
        let message = json!({
            "role": "assistant",
            "content": [
                {"type": "thinking", "thinking": "hmm"},
                {"type": "text", "text": "hello"},
                {"type": "text", "text": " world"}
            ]
        });
        assert_eq!(message_text(&message), "hello world");
    }

    #[test]
    fn sanitizes_native_id() {
        assert_eq!(sanitize_native_id("../bad/id"), "---bad-id");
    }
}
