"""Stub risk-scoring dependency for the wallet consumer.

Always approves. Two ways to slow it down:
- Toxiproxy in front of it (scenario S2): the delay clears on its own when the toxic is removed.
- An in-process degradation (scenario S2b): POST /admin/degrade {"ms": 3000}. It persists until the
  process restarts, like a leak or a stuck pool, so restarting the service is a genuine fix.
"""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_latency_ms = 0
_lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        global _latency_ms
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length)
        if self.path == "/admin/degrade":
            with _lock:
                _latency_ms = int(json.loads(raw or b"{}").get("ms", 0))
            return self._reply({"latency_ms": _latency_ms})
        with _lock:
            delay = _latency_ms
        if delay:
            time.sleep(delay / 1000)
        self._reply({"decision": "APPROVE"})

    def do_GET(self):
        self._reply({"status": "UP"})

    def _reply(self, payload):
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
