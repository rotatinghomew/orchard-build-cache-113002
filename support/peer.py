"""本地演练设备的资料和执行回执接口。"""
from __future__ import annotations

import argparse
import base64
import binascii
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]


class Peer:
    def __init__(self, source):
        self.data = json.loads(source.read_text(encoding="utf-8"))
        self.lock = Lock()
        self.facts = self.data["facts"]
        self.resources = {
            key: {"revision": value["revision"], "body": value["body"]}
            for key, value in self.data["resources"].items()
        }
        self.commands = {}
        self.paused = set()
        self.actions = self.data["actions"]
        self.delete_actions = set(self.data.get("delete_actions", []))

    def get(self, kind, key):
        if kind == "facts":
            return (200, self.facts[key]) if key in self.facts else (404, {})
        if kind == "resources":
            if key not in self.resources:
                return 404, {}
            resource = self.resources[key]
            return (410 if resource.get("deleted") else 200), resource
        if kind == "receipts":
            return (200, self.commands[key]["receipt"]) if key in self.commands else (404, {})
        return 404, {}

    def apply(self, key, request):
        required = {"action", "resource", "expected_revision", "body"}
        if not isinstance(request, dict) or set(request) != required:
            return 400, {"error": "命令字段不全或存在额外字段"}
        action = request["action"]
        resource = request["resource"]
        version = request["expected_revision"]
        if (not isinstance(action, str) or action not in self.actions
                or not isinstance(resource, str) or not resource
                or type(version) is not int or version < 0):
            return 400, {"error": "动作、资源或代次无效"}
        try:
            base64.b64decode(request["body"], validate=True)
        except (binascii.Error, ValueError, TypeError):
            return 400, {"error": "内容须是 base64 文本"}
        if key in self.commands:
            old = self.commands[key]
            if old["request"] != request:
                return 409, {"error": "命令编号已用于另一请求"}
            return (202 if old["receipt"]["state"] == "waiting" else 200), old["receipt"]
        receipt = {"action": action, "resource": resource, "state": "waiting"}
        self.commands[key] = {"request": request, "receipt": receipt}
        if action in self.paused:
            return 202, receipt
        self.finish(key)
        return 200, receipt

    def finish(self, key):
        command = self.commands[key]
        receipt = command["receipt"]
        if receipt["state"] != "waiting":
            return receipt
        request = command["request"]
        resource = request["resource"]
        current = self.resources.get(resource, {"revision": 0})
        if current["revision"] != request["expected_revision"]:
            receipt.update(state="conflict", revision=current["revision"])
        else:
            revision = current["revision"] + 1
            if request["action"] in self.delete_actions:
                self.resources[resource] = {"revision": revision, "deleted": True}
            else:
                self.resources[resource] = {"revision": revision, "body": request["body"]}
            receipt.update(state="applied", revision=revision)
        return receipt

    def control(self, kind, key, request):
        if kind == "hold" and key in self.actions:
            self.paused.add(key)
            return 204, None
        if kind == "unhold" and key in self.actions:
            self.paused.discard(key)
            return 204, None
        if kind == "complete" and key in self.commands:
            return 200, self.finish(key)
        if kind == "cancel" and key in self.commands:
            receipt = self.commands[key]["receipt"]
            if receipt["state"] == "waiting":
                receipt["state"] = "canceled"
            return 200, receipt
        if kind == "facts" and isinstance(request, list):
            self.facts[key] = request
            return 204, None
        return 404, {}


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, response):
        payload = b"" if response is None else json.dumps(response, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def dispatch(self, write=False):
        parts = [unquote(part) for part in urlsplit(self.path).path.strip("/").split("/")]
        peer = self.server.peer
        if not write and parts == ["health"]:
            self.send_json(200, {"actions": peer.actions})
            return
        request = None
        if write:
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 1_000_000:
                    self.send_json(413, {"error": "演练请求过大"})
                    return
                request = json.loads(self.rfile.read(length)) if length else None
            except (ValueError, UnicodeError):
                self.send_json(400, {"error": "无效 JSON"})
                return
        with peer.lock:
            if not write and len(parts) == 2:
                status, response = peer.get(*parts)
            elif write and len(parts) == 2 and parts[0] == "actions":
                status, response = peer.apply(parts[1], request)
            elif write and len(parts) == 3 and parts[0] == "control":
                status, response = peer.control(parts[1], parts[2], request)
            else:
                status, response = 404, {}
            self.send_json(status, response)

    do_GET = dispatch

    def do_POST(self):
        self.dispatch(write=True)


def serve(source, port):
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.peer = Peer(source)
    return server


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--source", type=Path, default=ROOT / "data" / "peer.json")
    args = parser.parse_args()
    with serve(args.source, args.port) as server:
        print(f"演练设备监听 127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
