//! Contract-level smoke test against a mock `codex app-server`.

use std::{
    path::PathBuf,
    process::Stdio,
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

const MOCK_CODEX: &str = r#"#!/usr/bin/env python3
import json, sys, uuid

thread = "thread-1"
turn = "turn-1"
steered = 0

def write(value):
    sys.stdout.write(json.dumps(value) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    try:
        value = json.loads(line)
    except Exception:
        continue
    method = value.get("method")
    if not method:
        continue
    params = value.get("params") or {}
    request_id = value.get("id")

    def reply(result):
        if request_id is not None:
            write({"jsonrpc": "2.0", "id": request_id, "result": result})

    if method == "initialize":
        reply({"userAgent": "mock-codex/0.0.0"})
    elif method == "thread/start":
        reply({"thread": {"id": thread}, "model": "mock-model"})
    elif method == "thread/resume":
        reply({"thread": {"id": params.get("threadId", thread)}, "model": "mock-model"})
    elif method == "skills/list":
        reply({"data": [{"cwd": params.get("cwds", ["/"])[0], "errors": [], "skills": [
            {"name": "mock-skill", "description": "Run the mock skill", "path": "/tmp/mock/SKILL.md", "scope": "user", "enabled": True, "pluginId": None}
        ]}]})
    elif method == "turn/start":
        reply({"turn": {"id": turn}})
        write({"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {"itemId": "m1", "delta": "hello"}})
        write({"jsonrpc": "2.0", "method": "item/reasoning/summaryTextDelta", "params": {"itemId": "r1", "delta": "thinking", "summaryIndex": 0}})
        write({"jsonrpc": "2.0", "method": "item/started", "params": {"item": {"id": "c1", "type": "commandExecution", "command": "echo hi", "status": "inProgress"}}})
        write({"jsonrpc": "2.0", "method": "item/commandExecution/outputDelta", "params": {"itemId": "c1", "delta": "hi\n"}})
        write({"jsonrpc": "2.0", "method": "item/completed", "params": {"item": {"id": "c1", "type": "commandExecution", "command": "echo hi", "status": "completed", "exitCode": 0}}})
        write({"jsonrpc": "2.0", "method": "item/completed", "params": {"item": {"id": "f1", "type": "fileChange", "status": "completed", "changes": [
            {"path": "a.txt", "kind": {"type": "update"}, "diff": "--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-old\n+new"}
        ]}}})
        write({"jsonrpc": "2.0", "method": "thread/compacted", "params": {"threadId": thread, "turnId": turn}})
        write({"jsonrpc": "2.0", "method": "thread/goal/updated", "params": {"threadId": thread, "turnId": turn, "goal": {"threadId": thread, "objective": "ship", "status": "active", "tokenBudget": 10, "tokensUsed": 2, "timeUsedSeconds": 1, "createdAt": 1, "updatedAt": 2}}})
        write({"jsonrpc": "2.0", "method": "thread/settings/updated", "params": {"threadId": thread, "threadSettings": {"collaborationMode": {"mode": "plan", "settings": {"model": "mock-model"}}}}})
        write({"jsonrpc": "2.0", "method": "item/completed", "params": {"item": {"id": "m1", "type": "agentMessage", "text": "hello"}}})
    elif method == "turn/steer":
        steered += 1
        reply({"turnId": params.get("expectedTurnId", turn)})
        write({"jsonrpc": "2.0", "method": "item/agentMessage/delta", "params": {"itemId": "m1", "delta": " steered"}})
        write({"jsonrpc": "2.0", "method": "turn/completed", "params": {"turn": {"id": turn, "status": "completed"}}})
    elif method == "thread/compact/start":
        reply({})
    elif method == "thread/fork":
        reply({"thread": {"id": "thread-2"}, "model": "mock-model"})
    elif method == "thread/revert":
        reply({"thread": {"id": thread}})
    elif method == "thread/goal/get":
        reply({"goal": None})
    elif method == "thread/goal/set":
        reply({"goal": {"threadId": thread, "objective": "ship", "status": "active", "tokenBudget": 10, "tokensUsed": 2, "timeUsedSeconds": 1, "createdAt": 1, "updatedAt": 2}})
    elif method == "thread/goal/clear":
        reply({"cleared": True})
    elif method == "thread/backgroundTerminals/list":
        reply({"data": [], "nextCursor": None})
    elif method == "thread/items/list":
        reply({"data": []})
    elif method == "shutdown":
        reply({})
        break
    else:
        reply({})
"#;

struct Harness {
    child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
    next_id: u64,
    notifications: Vec<Value>,
}

impl Harness {
    async fn start() -> Self {
        let dir = std::env::temp_dir().join(format!("omni-codex-mock-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let script = dir.join("codex-mock.py");
        tokio::fs::write(&script, MOCK_CODEX).await.unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&script).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&script, perms).unwrap();
        }
        let mut child = Command::new(env!("CARGO_BIN_EXE_omni-codex-adapter"))
            .env("OMNI_CODE_CODEX_BIN", &script)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            next_id: 0,
            notifications: Vec::new(),
        }
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let line = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.stdin
            .write_all(format!("{line}\n").as_bytes())
            .await
            .unwrap();
        self.stdin.flush().await.unwrap();
        loop {
            let value = self.read().await;
            if value.get("method").is_some() {
                self.notifications.push(value);
                continue;
            }
            if value.get("id").and_then(Value::as_u64) == Some(id) {
                return value;
            }
        }
    }

    async fn read(&mut self) -> Value {
        let mut line = String::new();
        timeout(Duration::from_secs(20), self.stdout.read_line(&mut line))
            .await
            .expect("adapter event timed out")
            .unwrap();
        assert!(!line.is_empty(), "adapter closed its stdout");
        serde_json::from_str(&line).unwrap()
    }

    async fn read_until_completed(&mut self) -> Vec<Value> {
        let mut events = std::mem::take(&mut self.notifications);
        loop {
            if events.iter().any(|event| {
                event.get("method").and_then(Value::as_str) == Some("turn/completed")
            }) {
                return events;
            }
            let value = self.read().await;
            let method = value
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            events.push(value);
            if method == "turn/completed" {
                return events;
            }
        }
    }
}

#[tokio::test]
async fn adapter_maps_the_contract_end_to_end() {
    let mut harness = Harness::start().await;
    let initialized = harness
        .call(
            "initialize",
            json!({ "platform_version": "test", "contract": "omni-agent-adapter/1" }),
        )
        .await;
    let capabilities = initialized["result"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    for expected in ["fork", "compact", "steer", "goal", "commands", "modes"] {
        assert!(capabilities.contains(&expected), "missing {expected}");
    }

    let session = harness
        .call(
            "session/new",
            json!({ "session_id": "s1", "cwd": "/tmp", "approval_policy": "auto" }),
        )
        .await;
    assert_eq!(session["result"]["native_id"], "thread-1");

    let commands = harness.call("commands/list", json!({})).await;
    assert_eq!(commands["result"]["revision"], 1);
    assert_eq!(commands["result"]["commands"][0]["name"], "mock-skill");

    let goal = harness.call("goal/get", json!({})).await;
    assert!(goal["result"].is_null());

    let tasks = harness.call("tasks/list", json!({})).await;
    assert_eq!(tasks["result"]["tasks"], json!([]));

    let started = harness
        .call(
            "turn/start",
            json!({
                "client_turn_id": "turn-1",
                "input": [{ "type": "text", "text": "hi" }]
            }),
        )
        .await;
    assert_eq!(started["result"]["turn_id"], "turn-1");
    let steered = harness
        .call(
            "turn/steer",
            json!({ "turn_id": "turn-1", "input": [{ "type": "text", "text": "more" }] }),
        )
        .await;
    assert_eq!(steered["result"]["turn_id"], "turn-1");
    let events = harness.read_until_completed().await;
    let methods = events
        .iter()
        .filter_map(|event| event.get("method").and_then(Value::as_str))
        .collect::<Vec<_>>();
    for expected in [
        "item/delta",
        "item/started",
        "item/completed",
        "context/compacted",
        "goal/updated",
        "modes/updated",
        "turn/completed",
    ] {
        assert!(methods.contains(&expected), "missing event {expected}");
    }
    let reasoning_delta = events.iter().find(|event| {
        event.get("method").and_then(Value::as_str) == Some("item/delta")
            && event.pointer("/params/channel").and_then(Value::as_str) == Some("reasoning")
    });
    assert!(reasoning_delta.is_some(), "reasoning delta was not mapped");
    let stdout_delta = events.iter().find(|event| {
        event.get("method").and_then(Value::as_str) == Some("item/delta")
            && event.pointer("/params/channel").and_then(Value::as_str) == Some("stdout")
    });
    assert!(stdout_delta.is_some(), "command output delta was not mapped");
    let file_change = events.iter().find(|event| {
        event.get("method").and_then(Value::as_str) == Some("item/completed")
            && event.pointer("/params/item/kind").and_then(Value::as_str) == Some("file_change")
    });
    let file_change = file_change.expect("file_change item missing");
    assert_eq!(file_change["params"]["item"]["changes"][0]["path"], "a.txt");
    assert_eq!(file_change["params"]["item"]["changes"][0]["additions"], 1);


    let compacted = harness.call("session/compact", json!({})).await;
    assert!(compacted.get("result").is_some());

    let forked = harness.call("session/fork", json!({})).await;
    assert_eq!(forked["result"]["native_id"], "thread-2");

    let reverted = harness
        .call("turn/revert", json!({ "turn_id": "turn-1" }))
        .await;
    assert_eq!(reverted["result"]["reverted"], true);

    let stopped = harness.call("shutdown", json!({})).await;
    assert!(stopped.get("result").is_some());
    let _ = harness.child.wait().await;
}

#[test]
fn mock_script_is_embedded() {
    assert!(MOCK_CODEX.contains("thread/goal/updated"));
    let _ = PathBuf::from("/tmp");
}
