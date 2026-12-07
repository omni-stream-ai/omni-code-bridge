use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::mpsc,
};

pub const CONTRACT: &str = "omni-agent-adapter/1";
pub const MAX_EVENT_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub struct Meta {
    pub name: &'static str,
    pub capabilities: Vec<&'static str>,
    pub session_resume: bool,
}

#[derive(Debug)]
pub struct ContractError {
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
}

impl std::fmt::Display for ContractError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ContractError {}

pub fn contract_error(code: &'static str, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(ContractError {
        code,
        message: message.into(),
        retryable: false,
    })
}

pub fn retryable_error(
    code: &'static str,
    message: impl Into<String>,
    retryable: bool,
) -> anyhow::Error {
    anyhow::Error::new(ContractError {
        code,
        message: message.into(),
        retryable,
    })
}

#[derive(Clone)]
pub struct EventSink {
    session_id: String,
    seq: Arc<AtomicU64>,
    tx: mpsc::UnboundedSender<Value>,
}

impl EventSink {
    fn new(session_id: String, tx: mpsc::UnboundedSender<Value>) -> Self {
        Self {
            session_id,
            seq: Arc::new(AtomicU64::new(0)),
            tx,
        }
    }

    pub fn emit(&self, method: &str, mut params: Value) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if !params.is_object() {
            params = json!({ "value": params });
        }
        if let Some(map) = params.as_object_mut() {
            map.entry("session_id")
                .or_insert_with(|| json!(self.session_id));
            map.entry("seq").or_insert_with(|| json!(seq));
            map.entry("kind").or_insert_with(|| json!(method));
        }
        let _ = self.tx.send(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }));
    }

    pub fn delta(&self, item_id: &str, channel: &str, text: &str) {
        if text.is_empty() {
            return;
        }
        self.emit(
            "item/delta",
            json!({ "item_id": item_id, "channel": channel, "delta": text }),
        );
    }

    pub fn item(&self, phase: &str, item: Value) {
        self.emit(phase, json!({ "item": item }));
    }

    #[cfg(test)]
    pub fn test_sink(session_id: &str, tx: mpsc::UnboundedSender<Value>) -> Self {
        Self::new(session_id.to_string(), tx)
    }

    pub fn completed(&self, turn_id: &str, status: &str, error: Option<Value>) {
        let mut params = json!({ "turn_id": turn_id, "status": status });
        if let Some(error) = error {
            params["error"] = error;
        }
        self.emit("turn/completed", params);
    }
}

#[async_trait]
pub trait Backend: Send + Sync + 'static {
    fn meta(&self) -> Meta;

    async fn models(&self) -> Result<Value> {
        Ok(json!({ "data": [] }))
    }

    async fn commands(&self) -> Result<Value> {
        Ok(json!({ "revision": 0, "commands": [] }))
    }

    async fn session_new(&self, params: Value) -> Result<Value>;

    async fn session_load(&self, params: Value) -> Result<Value>;

    async fn session_configure(&self, params: Value) -> Result<Value> {
        let _ = params;
        Ok(json!({ "updated": true }))
    }

    async fn turn_start(&self, params: Value, events: EventSink) -> Result<Value>;

    async fn turn_steer(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not support steering a running turn",
        ))
    }

    async fn turn_cancel(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not support cancelling a running turn",
        ))
    }

    async fn session_compact(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not support manual compaction",
        ))
    }

    async fn session_fork(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not support forking sessions",
        ))
    }

    async fn auth_status(&self) -> Result<Value> {
        Err(contract_error(
            "unsupported_action",
            "This adapter does not expose a login flow",
        ))
    }

    async fn auth_start(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not expose a login flow",
        ))
    }

    async fn auth_cancel(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not expose a login flow",
        ))
    }

    async fn auth_logout(&self, params: Value) -> Result<Value> {
        let _ = params;
        Err(contract_error(
            "unsupported_action",
            "This adapter does not expose a login flow",
        ))
    }

    async fn shutdown(&self) {}
}

pub async fn run<B: Backend>(backend: B) -> Result<()> {
    let backend = Arc::new(backend);
    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    let mut writer = tokio::io::stdout();

    let writer_task = tokio::spawn(async move {
        while let Some(value) = rx.recv().await {
            let Ok(mut bytes) = serde_json::to_vec(&value) else {
                continue;
            };
            bytes.push(b'\n');
            if writer.write_all(&bytes).await.is_err() {
                break;
            }
            let _ = writer.flush().await;
        }
    });

    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    while let Some(line) = line_rx.recv().await {
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            send_error(&tx, Value::Null, -32700, "Invalid JSON", None);
            continue;
        };
        let id = value.get("id").cloned().unwrap_or(Value::Null);
        let Some(method) = value.get("method").and_then(Value::as_str) else {
            continue;
        };
        let params = value.get("params").cloned().unwrap_or_else(|| json!({}));

        if method == "shutdown" {
            backend.shutdown().await;
            send_ok(&tx, id, json!({}));
            break;
        }

        let result = dispatch(backend.as_ref(), method, params, &tx).await;
        match result {
            Ok(value) => send_ok(&tx, id, value),
            Err(error) => send_anyhow(&tx, id, method, error),
        }
    }

    drop(tx);
    let _ = writer_task.await;
    std::process::exit(0);
}

async fn dispatch<B: Backend + ?Sized>(
    backend: &B,
    method: &str,
    params: Value,
    tx: &mpsc::UnboundedSender<Value>,
) -> Result<Value> {
    match method {
        "initialize" => {
            let meta = backend.meta();
            Ok(json!({
                "contract": CONTRACT,
                "adapter": { "name": meta.name, "version": env!("CARGO_PKG_VERSION") },
                "capabilities": meta.capabilities,
                "limits": { "max_event_bytes": MAX_EVENT_BYTES },
                "session": { "list": false, "resume": meta.session_resume },
            }))
        }
        "health" | "ping" | "turn/ack" => Ok(json!({ "status": "ok" })),
        "models/list" => backend.models().await,
        "commands/list" => backend.commands().await,
        "session/new" => backend.session_new(params).await,
        "session/load" | "session/resume" => backend.session_load(params).await,
        "session/configure" => backend.session_configure(params).await,
        "session/compact" => backend.session_compact(params).await,
        "session/fork" => backend.session_fork(params).await,
        "auth/status" => backend.auth_status().await,
        "auth/start" | "auth/login" => backend.auth_start(params).await,
        "auth/cancel" => backend.auth_cancel(params).await,
        "auth/logout" => backend.auth_logout(params).await,
        "turn/start" => {
            let session_id = params
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            backend
                .turn_start(params, EventSink::new(session_id, tx.clone()))
                .await
        }
        "turn/steer" => backend.turn_steer(params).await,
        "turn/cancel" => backend.turn_cancel(params).await,
        "goal/get" => Ok(Value::Null),
        "tasks/list" => Ok(json!({ "revision": 0, "tasks": [] })),
        "subagents/list" => Ok(json!({ "revision": 0, "subagents": [] })),
        _ => Err(contract_error(
            "unsupported_action",
            format!("Unknown adapter method: {method}"),
        )),
    }
}

fn send_ok(tx: &mpsc::UnboundedSender<Value>, id: Value, result: Value) {
    if id.is_null() {
        return;
    }
    let _ = tx.send(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
}

fn send_anyhow(tx: &mpsc::UnboundedSender<Value>, id: Value, method: &str, error: anyhow::Error) {
    if let Some(contract) = error.downcast_ref::<ContractError>() {
        send_error(
            tx,
            id,
            -32001,
            &contract.message,
            Some(json!({ "code": contract.code, "retryable": contract.retryable })),
        );
        return;
    }
    let message = format!("{method}: {error:#}");
    send_error(
        tx,
        id,
        -32000,
        &message,
        Some(json!({ "code": error_code_for(&message), "retryable": false })),
    );
}

fn send_error(
    tx: &mpsc::UnboundedSender<Value>,
    id: Value,
    code: i64,
    message: &str,
    data: Option<Value>,
) {
    if id.is_null() {
        return;
    }
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    let _ = tx.send(json!({ "jsonrpc": "2.0", "id": id, "error": error }));
}

pub fn error_code_for(message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if lower.contains("429")
        || lower.contains("rate limit")
        || lower.contains("free usage limit")
        || lower.contains("quota")
    {
        "rate_limited"
    } else if lower.contains("context") && lower.contains("length") {
        "context_length"
    } else if lower.contains("401")
        || lower.contains("authentication")
        || lower.contains("login required")
        || lower.contains("invalid x-api-key")
    {
        "auth_required"
    } else if lower.contains("permission") || lower.contains("denied") {
        "permission_denied"
    } else if lower.contains("timeout") || lower.contains("timed out") {
        "timeout"
    } else if lower.contains("model")
        && (lower.contains("not found") || lower.contains("unavailable"))
    {
        "model_unavailable"
    } else {
        "internal"
    }
}

pub fn text_input(params: &Value) -> Result<String> {
    let Some(items) = params.get("input").and_then(Value::as_array) else {
        return Ok(String::new());
    };
    let mut text = Vec::new();
    for item in items {
        match item.get("type").and_then(Value::as_str) {
            Some("text") => {
                let content = item.get("text").and_then(Value::as_str).ok_or_else(|| {
                    contract_error("protocol_error", "text input is missing text")
                })?;
                text.push(content.to_string());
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
    Ok(text.join("\n"))
}

pub fn string_param(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

pub fn generated_id(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

pub fn resolve_binary(env_name: &str, default: &str) -> String {
    std::env::var(env_name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

pub fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub fn lock<T>(value: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    value
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn anyhow_context(message: &str) -> anyhow::Error {
    anyhow!(message.to_string())
}
