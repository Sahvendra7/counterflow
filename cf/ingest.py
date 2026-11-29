"""cf-ingest (Condense custom INPUT app, with Condense's "Expose HTTPs Server" turned on).

Receives simulator telemetry over HTTPS and produces it, unmodified, to enma_cf_raw.
  POST /ingest   body: one JSON object or a JSON array of objects   -> 202 {"accepted": n}
  GET  /healthz
Optional shared token: if CF_INGEST_TOKEN is set, requests must send header X-CF-Token with that value.
Stdlib HTTP server only (no extra dependencies in the Condense image).
"""
import hmac
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import config, kafka_io

log = logging.getLogger("cf.ingest")
MAX_BODY = 1_000_000


class _Stats:
    accepted = rejected = 0


def make_handler(send, token):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def _reply(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path.rstrip("/") in ("", "/healthz"):
                return self._reply(200, {"ok": True, "accepted": _Stats.accepted, "rejected": _Stats.rejected})
            self._reply(404, {"error": "not found"})

        def do_POST(self):
            if self.path.rstrip("/") not in ("/ingest", ""):
                return self._reply(404, {"error": "POST to /ingest"})
            if token and not hmac.compare_digest(self.headers.get("X-CF-Token", ""), token):
                return self._reply(401, {"error": "missing or wrong X-CF-Token"})
            n = int(self.headers.get("Content-Length") or 0)
            if n <= 0 or n > MAX_BODY:
                return self._reply(413 if n > MAX_BODY else 400, {"error": "body must be 1 byte to 1 MB of JSON"})
            try:
                body = json.loads(self.rfile.read(n))
            except ValueError:
                _Stats.rejected += 1
                return self._reply(400, {"error": "invalid JSON"})
            items = body if isinstance(body, list) else [body]
            if not all(isinstance(i, dict) for i in items):
                _Stats.rejected += 1
                return self._reply(400, {"error": "expected a JSON object or an array of objects"})
            now = int(time.time() * 1000)
            for i in items:  # validation proper happens in cf-detector (bad records go to the DLQ there)
                i.setdefault("t_ingest", now)
                send(i)
            _Stats.accepted += len(items)
            self._reply(202, {"accepted": len(items)})
    return H


def serve():
    producer_box = {"p": None}
    lock = threading.Lock()

    def send(item):
        with lock:
            if producer_box["p"] is None:
                producer_box["p"] = kafka_io.make_producer()
        try:
            producer_box["p"].send(config.TOPICS["raw"], key=str(item.get("vehicle_id") or ""), value=item)
        except Exception:
            log.exception("produce failed; recreating producer")
            with lock:
                producer_box["p"] = None
            raise

    port = int(os.getenv("portNumber") or os.getenv("PORT") or 8080)  # Condense injects portNumber
    srv = ThreadingHTTPServer(("0.0.0.0", port), make_handler(send, os.getenv("CF_INGEST_TOKEN")))
    log.info("cf-ingest listening on :%s -> %s", port, config.TOPICS["raw"])
    srv.serve_forever()
