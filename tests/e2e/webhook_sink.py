"""Local webhook receiver for the e2e test: logs every POST with the time it arrived.

Each request becomes one JSON line in /e2e/out/webhook.jsonl:
    {"received_at": "<UTC ISO>", "path": "/hook", "body": {...}}
"""
import json
import os
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

OUT = "/e2e/out/webhook.jsonl"
os.makedirs(os.path.dirname(OUT), exist_ok=True)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802 (http.server naming)
        received_at = datetime.now(timezone.utc).isoformat()
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0) or 0))
        try:
            body = json.loads(raw or b"{}")
        except json.JSONDecodeError:
            body = {"raw": raw.decode("utf-8", "replace")}
        line = json.dumps({"received_at": received_at, "path": self.path, "body": body})
        with open(OUT, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(line, flush=True)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"ok": true}')

    def do_GET(self):  # noqa: N802
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"webhook sink up")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print("webhook sink listening on :9999", file=sys.stderr, flush=True)
    HTTPServer(("0.0.0.0", 9999), Handler).serve_forever()
