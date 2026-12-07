use std::{
    collections::HashMap,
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
    string_param, text_input,
};

pub struct OpenCodeBackend {
    state: Arc<Mutex<Session>>,
}

struct Session {
    session_id: String,
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    approval: String,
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
            approval: "on-request".into(),
            turn: None,
        }
    }
}

impl OpenCodeBackend {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(Session::default())),
        }
    }
}

#[async_trait]
impl Backend for OpenCodeBackend {
    fn meta(&self) -> Meta {
        Meta {
            name: "omni-opencode-adapter",
            capabilities: vec!["streaming", "reasoning", "usage", "model_catalog"],
            session_resume: true,
        }
    }

    async fn models(&self) -> Result<Value> {
        let binary = resolve_binary("OMNI_OPENCODE_BIN", "opencode");
        let output = timeout(
            Duration::from_secs(30),
            Command::new(&binary).arg("models").output(),
        )
        .await;
        let Ok(Ok(output)) = output else {
            return Ok(json!({ "data": [] }));
        };
        if !output.status.success() {
            return Ok(json!({ "data": [] }));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let models = stdout
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|line| json!({ "id": line, "name": line }))
            .collect::<Vec<_>>();
        Ok(json!({ "data": models }))
    }

    async fn session_new(&self, params: Value) -> Result<Value> {
        let session_id =
            string_param(&params, "session_id").unwrap_or_else(|| generated_id("opencode"));
        let cwd = string_param(&params, "cwd")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let native_id = format!("ses_{}", uuid::Uuid::new_v4().simple());
        let mut state = lock(&self.state);
        *state = Session {
            session_id,
            native_id: native_id.clone(),
            cwd,
            model: string_param(&params, "model"),
            approval: string_param(&params, "approval_policy")
                .unwrap_or_else(|| "on-request".into()),
            turn: None,
        };
        Ok(json!({ "native_id": native_id, "resumable": true }))
    }

    async fn session_load(&self, params: Value) -> Result<Value> {
        let native_id = string_param(&params, "native_id")
            .ok_or_else(|| contract_error("protocol_error", "session/load requires native_id"))?;
        if !native_id.starts_with("ses_") {
            return Err(contract_error(
                "protocol_error",
                "OpenCode native session ids must start with `ses_`",
            ));
        }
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
                "Change OpenCode configuration only while the session is idle",
            ));
        }
        if let Some(model) = string_param(&params, "model") {
            state.model = Some(model);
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
                    "This OpenCode session already has a running turn",
                ));
            }
            if state.native_id.is_empty() {
                state.native_id = format!("ses_{}", uuid::Uuid::new_v4().simple());
            }
            let turn_id = string_param(&params, "client_turn_id")
                .unwrap_or_else(|| generated_id("opencode-turn"));
            state.turn = Some(TurnControl {
                id: turn_id.clone(),
                cancel: Some(cancel_tx),
            });
            RunSnapshot {
                native_id: state.native_id.clone(),
                cwd: state.cwd.clone(),
                model: string_param(&params, "model").or_else(|| state.model.clone()),
                approval: state.approval.clone(),
                turn_id,
                prompt,
            }
        };
        let turn_id = snapshot.turn_id.clone();
        let state = Arc::clone(&self.state);
        tokio::spawn(async move {
            run_turn(state, snapshot, events, cancel_rx).await;
        });
        Ok(json!({ "turn_id": turn_id }))
    }

    async fn turn_cancel(&self, params: Value) -> Result<Value> {
        let turn_id = string_param(&params, "turn_id");
        let mut state = lock(&self.state);
        let Some(turn) = state.turn.as_mut() else {
            return Err(contract_error(
                "unsupported_action",
                "There is no running OpenCode turn to cancel",
            ));
        };
        if let Some(expected) = turn_id
            && expected != turn.id
        {
            return Err(contract_error(
                "not_found",
                "The requested OpenCode turn is not running",
            ));
        }
        if let Some(cancel) = turn.cancel.take() {
            let _ = cancel.send(());
        }
        Ok(json!({ "cancelled": true }))
    }
}

struct RunSnapshot {
    native_id: String,
    cwd: PathBuf,
    model: Option<String>,
    approval: String,
    turn_id: String,
    prompt: String,
}

async fn run_turn(
    state: Arc<Mutex<Session>>,
    run: RunSnapshot,
    events: EventSink,
    mut cancel_rx: oneshot::Receiver<()>,
) {
    let outcome = execute_turn(&run, &events, &mut cancel_rx).await;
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
    cancel_rx: &mut oneshot::Receiver<()>,
) -> Result<TurnOutcome> {
    let binary = resolve_binary("OMNI_OPENCODE_BIN", "opencode");
    let mut command = Command::new(&binary);
    command
        .current_dir(&run.cwd)
        .arg("run")
        .arg("--format")
        .arg("json")
        .arg("--session")
        .arg(&run.native_id);
    if let Some(model) = &run.model {
        command.arg("--model").arg(model);
    }
    if run.approval == "auto" {
        command.arg("--auto");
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
    let stdout = child.stdout.take().context("OpenCode stdout unavailable")?;
    let stderr = child.stderr.take().context("OpenCode stderr unavailable")?;
    let stderr_task = tokio::spawn(async move {
        let mut stderr = stderr;
        let mut buffer = String::new();
        let _ = stderr.read_to_string(&mut buffer).await;
        buffer
    });

    let message_item = format!("opencode-message-{}", run.turn_id);
    let reasoning_item = format!("opencode-reasoning-{}", run.turn_id);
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
                        handle_event(&value, events, &message_item, &reasoning_item, &mut stream);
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
        events.item(
            "item/completed",
            json!({
                "id": message_item,
                "kind": "message",
                "status": "failed",
                "text": stream.text,
            }),
        );
        return Ok(TurnOutcome::Failed(error));
    }
    if !exit.as_ref().is_some_and(|status| status.success()) {
        let message = if stderr.is_empty() {
            format!(
                "opencode exited with status {}",
                exit.and_then(|status| status.code()).unwrap_or(1)
            )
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
    part_text: HashMap<String, String>,
    final_error: Option<Value>,
}

fn handle_event(
    value: &Value,
    events: &EventSink,
    message_item: &str,
    reasoning_item: &str,
    stream: &mut StreamState,
) {
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let empty = Value::Null;
    let part = value.get("part").unwrap_or(&empty);
    match kind {
        "text" => {
            let part_id = part
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or(message_item);
            let text = part
                .get("text")
                .and_then(Value::as_str)
                .or_else(|| value.get("text").and_then(Value::as_str))
                .unwrap_or_default();
            let previous = stream.part_text.entry(part_id.to_string()).or_default();
            let delta = if let Some(delta) = text.strip_prefix(previous.as_str()) {
                delta.to_string()
            } else {
                text.to_string()
            };
            *previous = text.to_string();
            stream.text.push_str(&delta);
            events.delta(message_item, "text", &delta);
        }
        "reasoning" => {
            let part_id = part
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or(reasoning_item);
            let text = part.get("text").and_then(Value::as_str).unwrap_or_default();
            let previous = stream
                .part_text
                .entry(format!("reasoning:{part_id}"))
                .or_default();
            let delta = if let Some(delta) = text.strip_prefix(previous.as_str()) {
                delta.to_string()
            } else {
                text.to_string()
            };
            *previous = text.to_string();
            events.delta(reasoning_item, "reasoning", &delta);
        }
        "tool" => {
            let state = part.get("state").unwrap_or(&Value::Null);
            let id = part
                .get("callID")
                .or_else(|| part.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("opencode-tool");
            let tool = part
                .get("tool")
                .and_then(Value::as_str)
                .or_else(|| state.get("title").and_then(Value::as_str))
                .unwrap_or("tool");
            let status = state
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("running");
            let completed = matches!(status, "completed" | "error");
            events.item(
                if completed {
                    "item/completed"
                } else {
                    "item/started"
                },
                json!({
                    "id": id,
                    "kind": if completed { "tool_result" } else { "tool_call" },
                    "status": match status {
                        "completed" => "completed",
                        "error" => "failed",
                        _ => "running",
                    },
                    "title": tool,
                    "tool_name": tool,
                    "input": state.get("input").cloned().unwrap_or(Value::Null),
                    "output": state.get("output").cloned().unwrap_or(Value::Null),
                }),
            );
        }
        "step_finish" => {
            if let Some(tokens) = part.get("tokens") {
                events.emit(
                    "usage/updated",
                    json!({
                        "usage": {
                            "input_tokens": tokens.get("input").cloned().unwrap_or(json!(0)),
                            "output_tokens": tokens.get("output").cloned().unwrap_or(json!(0)),
                            "reasoning_tokens": tokens.get("reasoning").cloned().unwrap_or(json!(0)),
                            "cache_read_tokens": tokens.pointer("/cache/read").cloned().unwrap_or(json!(0)),
                            "cache_write_tokens": tokens.pointer("/cache/write").cloned().unwrap_or(json!(0)),
                        },
                        "cost_usd": part.get("cost").cloned().unwrap_or(Value::Null),
                    }),
                );
            }
        }
        "error" => {
            let error = value.get("error").unwrap_or(&Value::Null);
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("OpenCode reported an error");
            let status = error.get("status").and_then(Value::as_u64);
            let code = if status == Some(429) {
                "rate_limited"
            } else {
                error_code_for(message)
            };
            let mut payload = json!({
                "code": code,
                "message": message,
                "retryable": code == "rate_limited",
            });
            if let Some(retry) = error.get("retryAfterMs").and_then(Value::as_u64) {
                payload["retry_after_ms"] = json!(retry);
            }
            stream.final_error = Some(payload);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulates_cumulative_text_parts() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let sink = EventSink::test_sink("s", tx);
        let mut stream = StreamState::default();
        handle_event(
            &json!({"type":"text","part":{"id":"p1","text":"hel"}}),
            &sink,
            "m1",
            "r1",
            &mut stream,
        );
        handle_event(
            &json!({"type":"text","part":{"id":"p1","text":"hello"}}),
            &sink,
            "m1",
            "r1",
            &mut stream,
        );
        assert_eq!(stream.text, "hello");
        let mut last = None;
        while let Ok(value) = rx.try_recv() {
            last = Some(value);
        }
        assert_eq!(last.unwrap()["params"]["delta"], "lo");
    }

    #[test]
    fn maps_429_to_rate_limited() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let sink = EventSink::test_sink("s", tx);
        let mut stream = StreamState::default();
        handle_event(
            &json!({"type":"error","error":{"message":"free usage limit","status":429}}),
            &sink,
            "m1",
            "r1",
            &mut stream,
        );
        assert_eq!(stream.final_error.unwrap()["code"], "rate_limited");
    }
}
