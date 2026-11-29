"""cf-ingest (Condense custom INPUT app, with Condense's "Expose HTTPs Server" turned on).

Receives simulator telemetry over HTTPS and produces it, unmodified, to enma_cf_raw.
  POST /ingest   body: one JSON object or a JSON array of objects   -> 202 {"accepted": n}
  GET  /healthz
Authentication: every POST must carry header X-CF-Token equal to CF_INGEST_TOKEN. The app refuses to start
without a token unless CF_INGEST_ALLOW_NO_TOKEN=1 is set explicitly (local development only).
Responses: 202 accepted, 400 bad request, 401 bad or missing token, 404, 411 no length, 413 too large,
503 Kafka unavailable (nothing or only part of the batch was queued; clients retry, and cf-detector drops the
duplicates as out_of_order).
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
SEND_BLOCK_MS = 2000   # how long a request may wait for Kafka metadata or buffer space before we answer 503


class Stats:
    def __init__(self):
        self._lock = threading.Lock()
        self.accepted = self.rejected = self.failed = 0

    def add(self, **kw):
        with self._lock:
            for k, n in kw.items():
                setattr(self, k, getattr(self, k) + n)

    def snapshot(self):
        with self._lock:
            return {"accepted": self.accepted, "rejected": self.rejected, "failed": self.failed}


def token_ok(header_value, token):
    """Constant-time check. Header values arrive as latin-1 str from http.server; compare as bytes so non-ASCII
    input cannot raise inside hmac.compare_digest."""
    if not token or header_value is None:
        return False
    return hmac.compare_digest(header_value.encode("latin-1", "replace"), token.encode("utf-8"))


def make_handler(send, token, stats=None, allow_no_token=False):
    """send(item) queues one record to Kafka and raises on failure. token=None is accepted only with
    allow_no_token=True, so a missing setting can never open the endpoint by accident."""
    if not token and not allow_no_token:
        raise ValueError("CF_INGEST_TOKEN is required (set CF_INGEST_ALLOW_NO_TOKEN=1 only for local development)")
    stats = stats or Stats()

    class H(BaseHTTPRequestHandler):
        timeout = 15   # a client that promises a body and never sends it cannot hold a thread forever

        def log_message(self, *_):
            pass

        def _reply(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _reject(self, code, msg):
            stats.add(rejected=1)
            self.close_connection = True   # we may not have read the body, so don't reuse the connection
            return self._reply(code, {"error": msg})

        def do_GET(self):
            if self.path.rstrip("/") in ("", "/healthz"):
                return self._reply(200, dict(ok=True, **stats.snapshot()))
            self._reply(404, {"error": "not found"})

        def do_POST(self):
            if self.path.rstrip("/") not in ("/ingest", ""):
                return self._reject(404, "POST to /ingest")
            if token and not token_ok(self.headers.get("X-CF-Token"), token):
                return self._reject(401, "missing or wrong X-CF-Token")
            raw_len = self.headers.get("Content-Length")
            if raw_len is None:
                return self._reject(411, "Content-Length required")
            try:
                n = int(raw_len.strip())
            except ValueError:
                return self._reject(400, "bad Content-Length")
            if n > MAX_BODY:
                return self._reject(413, "body larger than 1 MB")
            if n <= 0:
                return self._reject(400, "empty body")
            body = self.rfile.read(n)
            if len(body) != n:
                return self._reject(400, "body shorter than Content-Length")
            try:
                data = json.loads(body)
            except (ValueError, UnicodeDecodeError):
                return self._reject(400, "invalid JSON")
            items = data if isinstance(data, list) else [data]
            if not items or not all(isinstance(i, dict) for i in items):
                return self._reject(400, "expected a JSON object or a non-empty array of objects")
            now = int(time.time() * 1000)
            sent = 0
            try:
                for i in items:   # validation proper happens in cf-detector (bad records go to the DLQ there)
                    i.setdefault("t_ingest", now)
                    send(i)
                    sent += 1
            except Exception as e:   # broker down, buffer full, metadata timeout: tell the client to retry
                log.warning("produce failed after %d of %d records: %s", sent, len(items), type(e).__name__)
                stats.add(accepted=sent, failed=len(items) - sent)
                return self._reply(503, {"error": "Kafka unavailable, retry", "accepted": sent})
            stats.add(accepted=sent)
            self._reply(202, {"accepted": sent})
    return H


class Server(ThreadingHTTPServer):
    request_queue_size = 128   # stdlib default backlog is 5: bursts of parallel clients got connection resets
    daemon_threads = True


class LazyProducer:
    """One KafkaProducer for the whole process, created on first use under a lock and never replaced.
    KafkaProducer is thread-safe and reconnects to the brokers by itself, so swapping it out on error would only
    race with requests still using it. close() is called once, at shutdown."""

    def __init__(self, factory):
        self._factory, self._lock, self._p = factory, threading.Lock(), None

    def get(self):
        p = self._p
        if p is None:
            with self._lock:
                if self._p is None:
                    self._p = self._factory()
                p = self._p
        return p

    def close(self):
        with self._lock:
            if self._p is not None:
                self._p.close(timeout=5)
                self._p = None


def serve():
    token = os.getenv("CF_INGEST_TOKEN") or None
    allow_open = os.getenv("CF_INGEST_ALLOW_NO_TOKEN") == "1"
    if not token and not allow_open:
        log.error("CF_INGEST_TOKEN is not set; refusing to start an open ingest endpoint")
        raise SystemExit(2)
    if not token:
        log.warning("CF_INGEST_ALLOW_NO_TOKEN=1: ingest accepts unauthenticated POSTs (development only)")
    prod = LazyProducer(lambda: kafka_io.make_producer(max_block_ms=SEND_BLOCK_MS))

    def send(item):
        prod.get().send(config.TOPICS["raw"], key=str(item.get("vehicle_id") or ""), value=item)

    port = int(os.getenv("portNumber") or os.getenv("PORT") or 8080)  # Condense injects portNumber
    srv = Server(("0.0.0.0", port), make_handler(send, token, allow_no_token=allow_open))
    log.info("cf-ingest listening on :%s -> %s (auth %s)", port, config.TOPICS["raw"], "on" if token else "OFF")
    try:
        srv.serve_forever()
    finally:
        prod.close()
