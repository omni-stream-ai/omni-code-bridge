#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys
import time


root = Path(os.environ["OMNI_TEST_RECOVERY_ROOT"])
case = os.environ["OMNI_TEST_RECOVERY_CASE"]
thread_id = "fault-thread"
native_turn = None
user_id = None


def send(**message):
    print(json.dumps({"jsonrpc": "2.0", **message}), flush=True)


def log(filename, text):
    with (root / filename).open("a") as stream:
        stream.write(text + "\n")


def wait_for(name):
    for _ in range(1500):
        if (root / name).exists():
            return
        time.sleep(0.01)
    raise RuntimeError(f"timed out waiting for {name}")


def archive_outcome(status, text=None):
    path = Path(os.environ["CODEX_HOME"]) / "sessions" / "rollout-recovery-fault.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    if not path.exists():
        rows.append({"type": "session_meta", "payload": {
            "id": thread_id, "cwd": str(root), "timestamp": "2026-12-02T00:00:00Z",
        }})
        rows.append({"type": "event_msg", "payload": {
            "type": "task_complete", "turn_id": "unrelated", "last_agent_message": "old output",
        }})
    rows.extend([
        {"type": "event_msg", "payload": {
            "type": "item_completed", "turn_id": native_turn,
            "item": {"type": "UserMessage", "client_id": user_id},
        }},
        {"type": "event_msg", "payload": {
            "type": "turn_aborted" if status == "interrupted" else "task_complete",
            "turn_id": native_turn, "last_agent_message": text,
        }},
    ])
    with path.open("a") as stream:
        for row in rows:
            stream.write(json.dumps(row) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def complete_live(text):
    send(method="item/completed", params={"threadId": thread_id, "turnId": native_turn, "item": {
        "id": "assistant-" + native_turn, "type": "agentMessage", "phase": "final_answer", "text": text,
    }})
    send(method="turn/completed", params={"threadId": thread_id, "turn": {
        "id": native_turn, "status": "completed",
    }})


for line in sys.stdin:
    request = json.loads(line)
    method = request.get("method")
    request_id = request.get("id")
    params = request.get("params", {})
    if method == "initialize":
        send(id=request_id, result={"serverInfo": {"name": "mock-codex", "version": "test"}})
    elif method in ("thread/start", "thread/resume"):
        send(id=request_id, result={"thread": {"id": thread_id}})
    elif method == "turn/start":
        user_id = params["clientUserMessageId"]
        native_turn = "native-" + user_id
        log("starts", user_id)
        send(id=request_id, result={"turn": {"id": native_turn}})
        send(method="turn/started", params={"threadId": thread_id, "turn": {"id": native_turn, "status": "inProgress"}})
        if user_id == "queued-user":
            complete_live("queued reply")
        elif case == "approval":
            send(id=77, method="item/commandExecution/requestApproval", params={
                "threadId": thread_id, "turnId": native_turn, "command": "fixture approval command",
                "availableDecisions": ["accept", "cancel"],
            })
        elif case == "answer":
            send(id=78, method="item/tool/requestUserInput", params={
                "threadId": thread_id, "turnId": native_turn, "itemId": "question",
                "questions": [{"id": "focus", "header": "Focus", "question": "Which tests?", "options": []}],
            })
        elif case == "sqlite-full":
            log("effects", "file written")
            (root / "agent-ready").touch()
            wait_for("release")
            text = "disk output " * 16384 + "complete"
            archive_outcome("completed", text)
            complete_live(text)
    elif method == "turn/interrupt" or (method is None and request_id in (77, 78)):
        assert (method == "turn/interrupt") == (case == "cancel")
        if case == "cancel":
            assert params["threadId"] == thread_id and params["turnId"] == native_turn
        elif case == "approval":
            assert request["result"]["decision"] == "accept"
        elif case == "answer":
            assert request["result"]["answers"]["focus"]["answers"] == ["recovery"]
        log("controls", case)
        log("effects", "control applied")
        (root / "agent-ready").touch()
        # Withhold the RPC response and the terminal event until Bridge is gone.
        wait_for("release")
        archive_outcome("interrupted" if case == "cancel" else "completed", f"{case} reply")
        (root / "archive-ready").touch()
        break
    elif request_id is not None:
        send(id=request_id, result={})
