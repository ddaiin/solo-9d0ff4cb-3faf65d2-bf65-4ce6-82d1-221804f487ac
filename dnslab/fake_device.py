"""Tiny stand-in for a lab instrument exposing a preset HTTP metrics endpoint.

Stdlib-only so it can run in the same slim image as the DNS nodes. The
endpoint path is fixed (/metrics); the response is a small JSON document that
echoes the device id and a monotonically increasing counter, so tests can tell
two readings apart.

Query parameters (used to interleave slow samples with re-addressing):
- delay=<seconds>: hold the request before answering (simulates a sample
  dispatched before a re-address that only returns afterwards);
- fail=1: answer HTTP 500 instead of a reading (probe failure must not
  overwrite the last good reading).
"""

from __future__ import annotations

import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEVICE_ID = os.environ.get("DEVICE_ID", "device")
PORT = int(os.environ.get("DEVICE_PORT", "9000"))
# Upper bound on how long one request may sleep, so a mistaken huge delay
# cannot pin a demo thread forever.
MAX_DELAY = float(os.environ.get("DEVICE_MAX_DELAY", "30"))


class _Counter:
    value = 0
    started = time.time()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # quieter container logs
        print(f"[{DEVICE_ID}] {self.address_string()} {fmt % args}", flush=True)

    def do_GET(self):
        parsed = self.path.split("?", 1)
        if parsed[0] != "/metrics":
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "not found"}).encode())
            return

        params = {}
        if len(parsed) == 2:
            for pair in parsed[1].split("&"):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    params[k] = v

        try:
            delay = min(MAX_DELAY, max(0.0, float(params.get("delay", "0"))))
        except ValueError:
            delay = 0.0
        if delay:
            time.sleep(delay)

        if params.get("fail") == "1":
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": "simulated device fault"}).encode())
            return

        _Counter.value += 1
        body = {
            "device_id": DEVICE_ID,
            "seq": _Counter.value,
            "uptime_s": round(time.time() - _Counter.started, 3),
            "temperature_c": 25.0 + (_Counter.value % 5),
            "sampled_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        raw = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"fake device {DEVICE_ID!r} listening on :{PORT}/metrics", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
