#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


mode = os.environ["OMNI_TEST_OPENCODE_HANDOFF"]
subscribed = threading.Event()
submitted = threading.Event()
answered = threading.Event()
input_id = None
ready_at = 0
recovery = mode.startswith("restart-")
queued = False
if recovery:
    root = Path(os.environ["OMNI_TEST_RECOVERY_ROOT"])
    database = os.environ["OMNI_CODE_OPENCODE_DB"]


def write_history(entry):
    info = entry["info"].copy()
    message_id = info.pop("id")
    session_id = info.pop("sessionID")
    with sqlite3.connect(database) as connection:
        connection.execute("INSERT OR REPLACE INTO message VALUES(?, ?, ?, ?)", (
            message_id, session_id, info["time"]["created"], json.dumps(info),
        ))
        for index, part in enumerate(entry["parts"]):
            data = part.copy()
            part_id = data.pop("id", f"{message_id}-part-{index}")
            connection.execute("INSERT OR REPLACE INTO part VALUES(?, ?, ?, ?, ?)", (
                part_id, session_id, message_id, index, json.dumps(data),
            ))


def tool(status):
    return {
        "id": "first-tool", "type": "tool", "tool": "test",
        "state": {"status": status, "output": "tool output"},
    }


def assistant(message_id, parent_id, text, complete):
    info = {
        "id": message_id,
        "sessionID": "ses_test",
        "parentID": parent_id,
        "role": "assistant",
        "time": {"created": 100},
    }
    if complete:
        info.update(finish="stop", time={"created": 100, "completed": 101})
    parts = [{"type": "text", "text": text}] if text else [
        {"id": "tool-1", "type": "tool", "tool": "test", "state": {"status": "completed"}}
    ]
    return {"info": info, "parts": parts}


class Server(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def respond(self, status, data=None):
        body = json.dumps(data).encode() if data is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def event(self, kind, properties):
        data = json.dumps({"type": kind, "properties": properties}).encode()
        self.wfile.write(b"data: " + data + b"\n\n")
        self.wfile.flush()

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/event":
            if mode == "non-sse":
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(b"<html>Web UI</html>")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            subscribed.set()
            self.event("server.connected", {})
            if not submitted.wait(timeout=5):
                return
            if recovery:
                if queued:
                    self.event("session.idle", {"sessionID": "ses_test"})
                    return
                self.event("message.updated", assistant("new", input_id, "", False))
                self.event("message.part.updated", {"part": {
                    **tool("running"), "sessionID": "ses_test", "messageID": "new",
                }})
                if mode == "restart-text":
                    self.event("message.part.delta", {
                        "sessionID": "ses_test", "messageID": "new", "delta": "recovered ",
                    })
                for _ in range(1500):
                    if (root / "archive-ready").exists():
                        break
                    time.sleep(0.01)
                return
            self.event("message.updated", assistant("old", "old-input", "old answer", True))
            if mode == "question":
                self.event("message.updated", assistant("new", input_id, "", False))
                self.event("question.asked", {
                    "id": "question-1", "sessionID": "ses_test",
                    "questions": [{
                        "header": "Tests", "question": "Which tests?", "multiple": True,
                        "custom": False, "options": [
                            {"label": "Unit", "description": "Unit tests"},
                            {"label": "Widget", "description": "Widget tests"},
                        ],
                    }],
                })
                answered.wait(timeout=5)
                return
            if mode == "partial":
                self.event("message.updated", assistant("new", input_id, "first part", False))
                self.event("message.part.delta", {"sessionID": "ses_test", "messageID": "new", "delta": "first part"})
                self.event("message.part.delta", {"sessionID": "ses_test", "messageID": "old", "delta": "previous reply"})
            return  # Lose the idle notification and the rest of the stream.
        if path == "/session/ses_test/message":
            history = [assistant("old", "old-input", "old answer", True)]
            if recovery and queued:
                history.append(assistant("queued-reply", input_id, "queued reply", True))
            elif mode == "question":
                if answered.is_set():
                    history.append(assistant("new", input_id, "Selected both test suites", True))
            elif not recovery and submitted.is_set() and mode != "old-only" and time.monotonic() >= ready_at:
                history.append(assistant("new", input_id, "" if mode == "tool-only" else "first part and final tail", True))
            self.respond(200, history)
        elif path == "/session":
            self.respond(200, [])
        else:
            self.respond(404, {})

    def do_POST(self):
        global input_id, ready_at, queued
        path = urlparse(self.path).path
        if path == "/session":
            self.respond(200, {"id": "ses_test"})
            return
        if mode == "question" and path == "/question/question-1/reply":
            reply = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if reply != {"answers": [["Unit", "Widget"]]}:
                self.respond(400, {"error": "unexpected question reply"})
                return
            self.respond(200, True)
            answered.set()
            return
        if path != "/session/ses_test/prompt_async":
            self.respond(404, {})
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if not subscribed.is_set() or not request.get("messageID", "").startswith("msg_"):
            self.respond(409, {"error": "session events or correlated input ID are missing"})
            return
        input_id = request["messageID"]
        ready_at = time.monotonic() + 0.2
        if recovery:
            queued = request["parts"][0]["text"] == "queued prompt"
            with (root / "starts").open("a") as stream:
                stream.write(("queued" if queued else "first") + "\n")
            if not queued:
                write_history({"info": {
                    "id": input_id, "sessionID": "ses_test", "role": "user",
                    "time": {"created": 90},
                }, "parts": []})
                partial = assistant("new", input_id, "", True)
                partial["parts"] = [tool("running")]
                write_history(partial)
                (root / "agent-ready").touch()
        submitted.set()
        self.respond(204)
        if recovery and not queued:
            for _ in range(1500):
                if (root / "release").exists():
                    break
                time.sleep(0.01)
            else:
                server.shutdown()
                return
            result = assistant("new", input_id, "recovered OpenCode reply", True)
            if mode == "restart-failed":
                result["info"]["error"] = {"data": {"message": "OpenCode execution failed"}}
                failed_tool = tool("error")
                failed_tool["state"]["error"] = "tool failed"
                result["parts"] = [failed_tool]
            else:
                result["parts"].append(tool("completed"))
                if mode == "restart-tool-only":
                    result["parts"] = [tool("completed")]
            write_history(result)
            (root / "archive-ready").touch()
            server.shutdown()


server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
print(f"http://127.0.0.1:{server.server_port}", flush=True)
server.serve_forever()
