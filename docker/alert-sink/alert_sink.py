"""A webhook receiver for the Alertmanager of the Compose stack.

POST /alerts stores a notification, GET /alerts returns the last 200 of them and GET /healthz
answers 200. The notifications are kept in memory and are lost when the container restarts.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_KEPT = 200
_payloads: list[dict] = []
_lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def _send(self, status: int, body: object) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:
        if self.path != "/alerts":
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length", 0))
        payload = json.loads(self.rfile.read(length) or b"{}")
        with _lock:
            _payloads.append(payload)
            del _payloads[:-MAX_KEPT]
        names = [a.get("labels", {}).get("alertname") for a in payload.get("alerts", [])]
        print(json.dumps({"status": payload.get("status"), "alerts": names}), flush=True)
        self._send(200, {})

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self._send(200, {"status": "ok"})
        elif self.path == "/alerts":
            with _lock:
                self._send(200, list(_payloads))
        else:
            self._send(404, {"error": "not found"})

    def log_message(self, format: str, *args: object) -> None:
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 9095), Handler).serve_forever()
