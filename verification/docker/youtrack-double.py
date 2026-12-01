import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        self.requests = []
        self.issues = {}
        self.faults = []
        self.next_issue = 1


STATE = State()
TOKEN = os.environ["YOUTRACK_TOKEN"]
PROJECT_ID = "0-0"
RESOLVED_AT = 1798761600000


class Handler(BaseHTTPRequestHandler):
    server_version = "aegis-youtrack-double/1"

    def log_message(self, format, *args):
        return

    def json_body(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length > 1048576:
            raise ValueError("request body too large")
        raw = self.rfile.read(length)
        if not raw:
            return None
        return json.loads(raw)

    def send_json(self, status, value, headers=None):
        raw = json.dumps(value, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            return

    def record(self, body):
        entry = {
            "method": self.command,
            "path": self.path,
            "content_type": self.headers.get("Content-Type"),
            "body": body,
        }
        with STATE.lock:
            STATE.requests.append(entry)

    def apply_fault(self):
        with STATE.lock:
            for index, fault in enumerate(STATE.faults):
                if fault["method"] == self.command and fault["path"] == self.path:
                    selected = dict(fault)
                    selected["remaining"] -= 1
                    if selected["remaining"] == 0:
                        STATE.faults.pop(index)
                    else:
                        STATE.faults[index] = selected
                    break
            else:
                return False
        delay_ms = selected.get("delay_ms", 0)
        if delay_ms:
            time.sleep(delay_ms / 1000)
        self.send_json(selected.get("status", 500), selected.get("body", {}), selected.get("headers", {}))
        return True

    def authorized(self):
        return self.headers.get("Authorization") == "Bearer " + TOKEN

    def do_GET(self):
        if self.path == "/__control/health":
            self.send_json(200, {"status": "ok"})
            return
        if self.path == "/__control/state":
            with STATE.lock:
                result = {
                    "requests": list(STATE.requests),
                    "issues": dict(STATE.issues),
                    "faults": list(STATE.faults),
                }
            self.send_json(200, result)
            return
        if not self.authorized():
            self.send_json(401, {"error": "unauthorized"})
            return
        body = None
        self.record(body)
        if self.apply_fault():
            return
        if self.path == "/api/admin/projects/OPS?fields=id":
            self.send_json(200, {"id": PROJECT_ID})
            return
        parts = urlsplit(self.path)
        path_parts = parts.path.strip("/").split("/")
        if len(path_parts) == 3 and path_parts[:2] == ["api", "issues"] and parts.query == "fields=resolved":
            issue_id = path_parts[2]
            with STATE.lock:
                issue = STATE.issues.get(issue_id)
            if issue is None:
                self.send_json(404, {"error": "issue not found"})
                return
            self.send_json(200, {"resolved": issue["resolved"]})
            return
        self.send_json(404, {"error": "not found"})

    def do_POST(self):
        try:
            body = self.json_body()
        except (ValueError, json.JSONDecodeError):
            self.send_json(400, {"error": "invalid JSON"})
            return
        if self.path.startswith("/__control/"):
            self.control_post(body)
            return
        if not self.authorized():
            self.send_json(401, {"error": "unauthorized"})
            return
        self.record(body)
        if self.apply_fault():
            return
        if self.path == "/api/issues?fields=idReadable":
            if not isinstance(body, dict) or body.get("project") != {"id": PROJECT_ID}:
                self.send_json(400, {"error": "invalid project"})
                return
            if not isinstance(body.get("summary"), str) or not isinstance(body.get("description"), str):
                self.send_json(400, {"error": "invalid issue"})
                return
            with STATE.lock:
                issue_id = "OPS-" + str(STATE.next_issue)
                STATE.next_issue += 1
                STATE.issues[issue_id] = {
                    "summary": body["summary"],
                    "description": body["description"],
                    "comments": [],
                    "resolved": None,
                }
            self.send_json(200, {"idReadable": issue_id})
            return
        parts = urlsplit(self.path)
        path_parts = parts.path.strip("/").split("/")
        if len(path_parts) == 4 and path_parts[:2] == ["api", "issues"] and path_parts[3] == "comments":
            issue_id = path_parts[2]
            if not isinstance(body, dict) or not isinstance(body.get("text"), str):
                self.send_json(400, {"error": "invalid comment"})
                return
            with STATE.lock:
                issue = STATE.issues.get(issue_id)
                if issue is not None:
                    issue["comments"].append(body["text"])
            if issue is None:
                self.send_json(404, {"error": "issue not found"})
                return
            self.send_json(200, {})
            return
        self.send_json(404, {"error": "not found"})

    def control_post(self, body):
        if self.path == "/__control/reset":
            with STATE.lock:
                STATE.reset()
            self.send_json(200, {"status": "reset"})
            return
        if self.path == "/__control/faults":
            required = {"method", "path", "remaining"}
            if not isinstance(body, dict) or not required.issubset(body):
                self.send_json(400, {"error": "method, path, and remaining are required"})
                return
            if not isinstance(body["remaining"], int) or body["remaining"] < 1:
                self.send_json(400, {"error": "remaining must be a positive integer"})
                return
            fault = {
                "method": str(body["method"]).upper(),
                "path": str(body["path"]),
                "remaining": body["remaining"],
                "status": int(body.get("status", 500)),
                "delay_ms": int(body.get("delay_ms", 0)),
                "headers": dict(body.get("headers", {})),
                "body": body.get("body", {}),
            }
            with STATE.lock:
                STATE.faults.append(fault)
            self.send_json(200, fault)
            return
        prefix = "/__control/issues/"
        suffix = "/resolve"
        if self.path.startswith(prefix) and self.path.endswith(suffix):
            issue_id = self.path[len(prefix):-len(suffix)]
            resolved = RESOLVED_AT
            if isinstance(body, dict) and "resolved" in body:
                resolved = body["resolved"]
            with STATE.lock:
                issue = STATE.issues.get(issue_id)
                if issue is not None:
                    issue["resolved"] = resolved
            if issue is None:
                self.send_json(404, {"error": "issue not found"})
                return
            self.send_json(200, {"idReadable": issue_id, "resolved": resolved})
            return
        self.send_json(404, {"error": "not found"})


ThreadingHTTPServer(("0.0.0.0", 8081), Handler).serve_forever()
