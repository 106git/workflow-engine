"""Synthetic legacy system with an idempotent side effect and a signed webhook receiver."""
import hashlib
import hmac
import json
import os
import sqlite3
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

secret = os.environ["BRIDGE_WEBHOOK_SECRET"].encode()
fault = Path(os.getenv("LEGACY_FAULT_FILE", "outage"))
db = sqlite3.connect(os.getenv("LEGACY_DB", "legacy.sqlite"))
db.execute("CREATE TABLE IF NOT EXISTS receipts (stage TEXT, id TEXT, body BLOB, PRIMARY KEY(stage,id))")

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path not in {"/process", "/webhook"}:
            self.send_error(404)
            return
        mode = fault.read_text(encoding="utf8").strip() if fault.exists() else ""
        if mode in {"all", self.path}:
            self.send_error(503)
            return
        if mode == "slow" and self.path == "/process":
            time.sleep(1.1)
            self.close_connection = True
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8192:
                raise ValueError("length")
            key = self.headers["Idempotency-Key"]
            if not key or len(key) > 80:
                raise ValueError("idempotency key")
            body = self.rfile.read(length)
            data = json.loads(body)
            if not isinstance(data, dict):
                raise ValueError("object")
            if self.path == "/webhook":
                timestamp = self.headers.get("X-Signature-Timestamp", "0")
                original = timestamp.encode() + b"." + body
                signature = hmac.new(secret, original, hashlib.sha256).hexdigest().encode()
                supplied = self.headers.get("X-Signature", "").encode()
                if (abs(time.time() - int(timestamp)) > 300 or data.get("id") != key
                        or not hmac.compare_digest(signature, supplied)):
                    self.send_error(403)
                    return
            with db:
                existing = db.execute("SELECT body FROM receipts WHERE stage=? AND id=?",
                                      (self.path, key)).fetchone()
                if existing and existing[0] != body:
                    self.send_error(409)
                    return
                db.execute("INSERT OR IGNORE INTO receipts VALUES (?,?,?)", (self.path, key, body))
            self.send_response(204)
            self.end_headers()
        except (ValueError, TypeError):
            self.send_error(400)

    def log_message(self, *_args):
        pass

if __name__ == "__main__":
    with HTTPServer((os.getenv("LEGACY_BIND", "127.0.0.1"), int(os.getenv("LEGACY_PORT", "8091"))), Handler) as server:
        server.serve_forever()
