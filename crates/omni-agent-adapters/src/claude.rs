use std::{
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::Command,
    sync::oneshot,
    time::{Duration, timeout},
};

use crate::protocol::{
    Backend, EventSink, Meta, contract_error, error_code_for, generated_id, lock, resolve_binary,
    retryable_error, string_param, text_input,
};

pub struct ClaudeBackend {
    state: Arc<Mutex<Session>>,
}

struct Session {
    session_id: String,
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    effort: Option<String>,
    approval: String,
    instructions: Option<String>,
    started: bool,
    turn: Option<TurnControl>,
}

struct TurnControl {
    id: String,
    cancel: Option<oneshot::Sender<()>>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            session_id: String::new(),
            native_id: String::new(),
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            model: None,
            effort: None,
            approval: "on-request".into(),
            instructions: None,
            started: false,
            turn: None,
        }
    }
}

impl ClaudeBackend {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(Session::default())),
        }
    }
}

#[async_trait]
impl Backend for ClaudeBackend {
    fn meta(&self) -> Meta {
        Meta {
            name: "omni-claude-adapter",
            capabilities: vec![
                "streaming",
                "reasoning",
                "usage",
                "model_catalog",
                "approval_policy",
                "auth",
            ],
            session_resume: true,
        }
    }

    async fn models(&self) -> Result<Value> {
        let efforts = json!([
            { "id": "low", "description": "Fast responses with lighter reasoning" },
            { "id": "medium", "description": "Balanced speed and reasoning" },
            { "id": "high", "description": "Greater reasoning depth" },
            { "id": "xhigh", "description": "Extra high reasoning depth" },
            { "id": "max", "description": "Maximum reasoning depth" }
        ]);
        let models = [
            ("claude-opus-5-5", "Claude Opus 5.5"),
            ("claude-sonnet-5-5", "Claude Sonnet 5.5"),
            ("claude-haiku-5-5", "Claude Haiku 5.5"),
            ("claude-fable-5", "Claude Fable 5"),
            ("claude-opus-4-8", "Claude Opus 4.8"),
            ("claude-sonnet-4-6", "Claude Sonnet 4.6"),
        ]
        .into_iter()
        .map(|(id, name)| {
            json!({
                "id": id,
                "name": name,
                "reasoning_efforts": efforts.clone(),
            })
        })
        .collect::<Vec<_>>();
        Ok(json!({ "data": models }))
    }

    async fn session_new(&self, params: Value) -> Result<Value> {
        let session_id =
            string_param(&params, "session_id").unwrap_or_else(|| generated_id("claude"));
        let cwd = string_param(&params, "cwd")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let native_id = uuid::Uuid::new_v4().to_string();
        let mut state = lock(&self.state);
        *state = Session {
            session_id,
            native_id: native_id.clone(),
            cwd,
            model: string_param(&params, "model"),
            effort: string_param(&params, "reasoning_effort"),
            approval: string_param(&params, "approval_policy")
                .unwrap_or_else(|| "on-request".into()),
            instructions: string_param(&params, "instructions"),
            started: false,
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
        if let Some(effort) = string_param(&params, "reasoning_effort") {
            state.effort = Some(effort);
        }
        if let Some(approval) = string_param(&params, "approval_policy") {
            state.approval = approval;
        }
        if let Some(instructions) = string_param(&params, "instructions") {
            state.instructions = Some(instructions);
        }
        state.started = true;
        Ok(json!({ "native_id": native_id, "resumable": true }))
    }

    async fn session_configure(&self, params: Value) -> Result<Value> {
        let mut state = lock(&self.state);
        if state.turn.is_some() {
            return Err(contract_error(
                "busy",
                "Change Claude configuration only while the session is idle",
            ));
        }
        if let Some(model) = string_param(&params, "model") {
            state.model = Some(model);
        }
        if let Some(effort) = string_param(&params, "reasoning_effort") {
            state.effort = Some(effort);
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
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let snapshot = {
            let mut state = lock(&self.state);
            if state.turn.is_some() {
                return Err(contract_error(
                    "busy",
                    "This Claude session already has a running turn",
                ));
            }
            if state.native_id.is_empty() {
                state.native_id = uuid::Uuid::new_v4().to_string();
            }
            let turn_id = string_param(&params, "client_turn_id")
                .unwrap_or_else(|| generated_id("claude-turn"));
            state.turn = Some(TurnControl {
                id: turn_id.clone(),
                cancel: Some(cancel_tx),
            });
            RunSnapshot {
                session_id: state.session_id.clone(),
                native_id: state.native_id.clone(),
                cwd: state.cwd.clone(),
                model: string_param(&params, "model").or_else(|| state.model.clone()),
                effort: string_param(&params, "reasoning_effort").or_else(|| state.effort.clone()),
                approval: state.approval.clone(),
                instructions: state.instructions.clone(),
                started: state.started,
                turn_id,
                prompt,
            }
        };
        let turn_id = snapshot.turn_id.clone();
        let state = Arc::clone(&self.state);
        let events = events.clone();
        tokio::spawn(async move {
            run_turn(state, snapshot, events, cancel_rx).await;
        });
        Ok(json!({ "turn_id": turn_id }))
    }

    async fn auth_status(&self) -> Result<Value> {
        let binary = resolve_binary("OMNI_CLAUDE_BIN", "claude");
        let output = timeout(
            Duration::from_secs(20),
            Command::new(&binary).args(["auth", "status"]).output(),
        )
        .await
        .map_err(|_| contract_error("timeout", "Claude auth status timed out"))?
        .with_context(|| format!("failed to run `{binary} auth status`"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let value = serde_json::from_str::<Value>(stdout.trim()).ok();
        let logged_in = value
            .as_ref()
            .and_then(|value| value.get("loggedIn"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(json!({
            "authenticated": logged_in,
            "status": if logged_in { "authenticated" } else { "signed_out" },
            "method": value.as_ref().and_then(|value| value.get("authMethod").cloned()).unwrap_or(Value::Null),
            "detail": value.unwrap_or(Value::Null),
        }))
    }

    async fn auth_start(&self, _params: Value) -> Result<Value> {
        let binary = resolve_binary("OMNI_CLAUDE_BIN", "claude");
        Command::new(&binary)
            .args(["auth", "login"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("failed to run `{binary} auth login`"))?;
        Ok(json!({
            "login_id": generated_id("claude-login"),
            "status": "started",
            "mode": "browser",
            "message": "Complete the sign-in in the browser window opened by Claude Code.",
        }))
    }

    async fn auth_cancel(&self, _params: Value) -> Result<Value> {
        Ok(json!({ "status": "cancelled" }))
    }

    async fn auth_logout(&self, _params: Value) -> Result<Value> {
        let binary = resolve_binary("OMNI_CLAUDE_BIN", "claude");
        let output = timeout(
            Duration::from_secs(20),
            Command::new(&binary).args(["auth", "logout"]).output(),
        )
        .await
        .map_err(|_| contract_error("timeout", "Claude logout timed out"))?
        .with_context(|| format!("failed to run `{binary} auth logout`"))?;
        Ok(json!({
            "status": if output.status.success() { "signed_out" } else { "failed" },
            "stderr": String::from_utf8_lossy(&output.stderr).trim(),
        }))
    }

    async fn turn_cancel(&self, params: Value) -> Result<Value> {
        let turn_id = string_param(&params, "turn_id");
        let mut state = lock(&self.state);
        let Some(turn) = state.turn.as_mut() else {
            return Err(contract_error(
                "unsupported_action",
                "There is no running Claude turn to cancel",
            ));
        };
        if let Some(expected) = turn_id
            && expected != turn.id
        {
            return Err(contract_error(
                "not_found",
                "The requested Claude turn is not running",
            ));
        }
        if let Some(cancel) = turn.cancel.take() {
            let _ = cancel.send(());
        }
        Ok(json!({ "cancelled": true }))
    }
}

struct RunSnapshot {
    session_id: String,
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    effort: Option<String>,
    approval: String,
    instructions: Option<String>,
    started: bool,
    turn_id: String,
    prompt: String,
}

async fn run_turn(
    state: Arc<Mutex<Session>>,
    run: RunSnapshot,
    events: EventSink,
    mut cancel_rx: oneshot::Receiver<()>,
) {
    let _ = &run.session_id;
    let outcome = execute_turn(&run, &events, &mut cancel_rx).await;
    let (status, error) = match outcome {
        Ok(TurnOutcome::Completed) => {
            let mut guard = lock(&state);
            if guard.native_id == run.native_id {
                guard.started = true;
            }
            ("completed", None)
        }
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
    cancel_rx: &mut oneshot::Receiver<()>,
) -> Result<TurnOutcome> {
    let binary = resolve_binary("OMNI_CLAUDE_BIN", "claude");
    let mut command = Command::new(&binary);
    command
        .current_dir(&run.cwd)
        .arg("-p")
        .arg("--output-format")
        .arg("stream-json")
        .arg("--include-partial-messages")
        .arg("--verbose")
        .arg("--permission-mode")
        .arg(claude_permission_mode(&run.approval));
    if run.started {
        command.arg("--resume").arg(&run.native_id);
    } else {
        command.arg("--session-id").arg(&run.native_id);
    }
    if let Some(model) = &run.model {
        command.arg("--model").arg(model);
    }
    if let Some(effort) = &run.effort {
        command.arg("--effort").arg(effort);
    }
    if let Some(instructions) = &run.instructions {
        command.arg("--append-system-prompt").arg(instructions);
    }
    command.arg(&run.prompt);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = command
        .spawn()
        .with_context(|| format!("failed to spawn `{binary}`"))?;
    let stdout = child.stdout.take().context("Claude stdout unavailable")?;
    let stderr = child.stderr.take().context("Claude stderr unavailable")?;
    let stderr_task = tokio::spawn(async move {
        let mut stderr = stderr;
        let mut buffer = String::new();
        let _ = stderr.read_to_string(&mut buffer).await;
        buffer
    });

    let message_item = format!("claude-message-{}", run.turn_id);
    let mut lines = BufReader::new(stdout).lines();
    let mut stream = StreamState::default();
    let mut cancelled = false;

    loop {
        tokio::select! {
            _ = &mut *cancel_rx => {
                cancelled = true;
                let _ = child.kill().await;
                break;
            }
            line = lines.next_line() => {
                match line {
                    Ok(Some(line)) => {
                        let Ok(value) = serde_json::from_str::<Value>(&line) else {
                            continue;
                        };
                        if handle_event(&value, events, &message_item, &mut stream) {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }

    let exit = match timeout(Duration::from_secs(5), child.wait()).await {
        Ok(result) => result.ok(),
        Err(_) => {
            let _ = child.kill().await;
            child.wait().await.ok()
        }
    };
    let stderr = stderr_task.await.unwrap_or_default();
    let stderr = stderr.trim();

    if cancelled {
        return Ok(TurnOutcome::Cancelled);
    }
    if let Some(error) = stream.final_error {
        return Ok(TurnOutcome::Failed(error));
    }
    if !stream.saw_result && !exit.as_ref().is_some_and(|status| status.success()) {
        let message = if stderr.is_empty() {
            format!(
                "claude exited with status {}",
                exit.and_then(|status| status.code()).unwrap_or(1)
            )
        } else {
            stderr.to_string()
        };
        let code = error_code_for(&message);
        return Err(retryable_error(code, message, code == "rate_limited"));
    }
    if !stream.saw_result && stream.text.trim().is_empty() {
        return Err(contract_error(
            "internal",
            "Claude Code returned no assistant text",
        ));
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
    saw_result: bool,
    final_error: Option<Value>,
    tool_items: std::collections::HashMap<String, String>,
}

fn handle_event(
    value: &Value,
    events: &EventSink,
    message_item: &str,
    stream: &mut StreamState,
) -> bool {
    match value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "stream_event" => {
            let Some(event) = value.get("event") else {
                return false;
            };
            match event
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "content_block_start" => {
                    if let Some(block) = event.get("content_block")
                        && block.get("type").and_then(Value::as_str) == Some("tool_use")
                    {
                        let id = block
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("claude-tool")
                            .to_string();
                        let name = block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("tool")
                            .to_string();
                        stream.tool_items.insert(id.clone(), name.clone());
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
                }
                "content_block_delta" => {
                    if let Some(delta) = event.get("delta") {
                        match delta
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                        {
                            "text_delta" => {
                                if let Some(text) = delta.get("text").and_then(Value::as_str) {
                                    stream.text.push_str(text);
                                    events.delta(message_item, "text", text);
                                }
                            }
                            "thinking_delta" => {
                                if let Some(text) = delta.get("thinking").and_then(Value::as_str) {
                                    events.delta("claude-reasoning", "reasoning", text);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        "assistant" => {
            if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                let mut text = String::new();
                for block in blocks {
                    match block
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                    {
                        "tool_use" => {
                            let id = block
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("claude-tool")
                                .to_string();
                            let name = block
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_string();
                            events.item(
                                "item/started",
                                json!({
                                    "id": id,
                                    "kind": "tool_call",
                                    "status": "running",
                                    "title": name,
                                    "tool_name": name,
                                    "input": block.get("input").cloned().unwrap_or(Value::Null),
                                }),
                            );
                        }
                        "text" => {
                            if let Some(chunk) = block.get("text").and_then(Value::as_str) {
                                text.push_str(chunk);
                            }
                        }
                        "thinking" => {
                            if let Some(text) = block.get("thinking").and_then(Value::as_str)
                                && !text.trim().is_empty()
                            {
                                events.item(
                                    "item/started",
                                    json!({
                                        "id": "claude-reasoning",
                                        "kind": "reasoning",
                                        "status": "running",
                                        "text": text,
                                    }),
                                );
                            }
                        }
                        _ => {}
                    }
                }
                if !text.is_empty() {
                    if stream.text.trim().is_empty() {
                        events.delta(message_item, "text", &text);
                    }
                    stream.text = text;
                }
            }
        }
        "user" => {
            if let Some(blocks) = value.pointer("/message/content").and_then(Value::as_array) {
                for block in blocks {
                    if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                        let id = block
                            .get("tool_use_id")
                            .and_then(Value::as_str)
                            .unwrap_or("tool-result");
                        let failed = block
                            .get("is_error")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        events.item(
                            "item/completed",
                            json!({
                                "id": id,
                                "kind": "tool_result",
                                "status": if failed { "failed" } else { "completed" },
                                "output": block.get("content").cloned().unwrap_or(Value::Null),
                            }),
                        );
                    }
                }
            }
        }
        "result" => {
            stream.saw_result = true;
            let is_error = value
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if stream.text.trim().is_empty()
                && let Some(text) = value.get("result").and_then(Value::as_str)
                && !text.trim().is_empty()
            {
                stream.text = text.to_string();
            }
            if let Some(usage) = value.get("usage") {
                events.emit(
                    "usage/updated",
                    json!({
                        "usage": {
                            "input_tokens": usage.get("input_tokens").cloned().unwrap_or(json!(0)),
                            "output_tokens": usage.get("output_tokens").cloned().unwrap_or(json!(0)),
                            "cache_read_tokens": usage.get("cache_read_input_tokens").cloned().unwrap_or(json!(0)),
                            "cache_write_tokens": usage.get("cache_creation_input_tokens").cloned().unwrap_or(json!(0)),
                        },
                        "cost_usd": value.get("total_cost_usd").cloned().unwrap_or(Value::Null),
                    }),
                );
            }
            if is_error {
                let message = value
                    .get("result")
                    .and_then(Value::as_str)
                    .or_else(|| value.get("api_error_status").and_then(Value::as_str))
                    .unwrap_or("Claude Code reported an error");
                let code = error_code_for(message);
                stream.final_error = Some(json!({
                    "code": code,
                    "message": message,
                    "retryable": code == "rate_limited",
                }));
            }
            return true;
        }
        "error" => {
            let message = value
                .pointer("/error/message")
                .or_else(|| value.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("Claude Code reported an error");
            let code = error_code_for(message);
            stream.final_error = Some(json!({
                "code": code,
                "message": message,
                "retryable": code == "rate_limited",
            }));
            return true;
        }
        _ => {}
    }
    false
}

fn claude_permission_mode(approval: &str) -> &'static str {
    match approval {
        "auto" => "bypassPermissions",
        "manual" | "never" => "dontAsk",
        _ => "acceptEdits",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_modes_map_to_claude_flags() {
        assert_eq!(claude_permission_mode("auto"), "bypassPermissions");
        assert_eq!(claude_permission_mode("manual"), "dontAsk");
        assert_eq!(claude_permission_mode("on-request"), "acceptEdits");
    }

    #[test]
    fn parses_text_and_tool_events() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sink = EventSink::test_sink("s", tx);
        let mut stream = StreamState::default();
        let item = "m1";
        assert!(!handle_event(
            &json!({"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}}),
            &sink,
            item,
            &mut stream,
        ));
        assert!(!handle_event(
            &json!({"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"tool_use","id":"t1","name":"Bash"}}}),
            &sink,
            item,
            &mut stream,
        ));
        assert!(handle_event(
            &json!({"type":"result","result":"hi","is_error":false,"usage":{"input_tokens":3,"output_tokens":1}}),
            &sink,
            item,
            &mut stream,
        ));
        assert_eq!(stream.text, "hi");
        assert!(stream.saw_result);
        let mut methods = Vec::new();
        while let Ok(value) = rx.try_recv() {
            methods.push(value["method"].as_str().unwrap_or_default().to_string());
        }
        assert!(methods.contains(&"item/delta".to_string()));
        assert!(methods.contains(&"item/started".to_string()));
        assert!(methods.contains(&"usage/updated".to_string()));
    }
}
