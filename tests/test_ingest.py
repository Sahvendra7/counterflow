import json
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest

from cf import ingest
from cf.ingest import LazyProducer, Server, Stats, make_handler, token_ok

TOKEN = "t0k3n-for-tests"


def _server(send=None, token=TOKEN, allow_no_token=False):
    got, stats = [], Stats()
    srv = Server(("127.0.0.1", 0), make_handler(send or got.append, token, stats, allow_no_token))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, got, stats, f"http://127.0.0.1:{srv.server_address[1]}/ingest"


def _post(url, body, headers=None):
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _raw(srv, request_bytes):
    """Send hand-made HTTP bytes (for malformed headers) and return the status code."""
    with socket.create_connection(srv.server_address, timeout=5) as s:
        s.sendall(request_bytes)
        return int(s.recv(4096).split(b" ", 2)[1])


AUTH = {"X-CF-Token": TOKEN}


# --- authentication ------------------------------------------------------------------------------
def test_valid_token_accepted_object_and_array():
    srv, got, stats, url = _server()
    assert _post(url, b'{"vehicle_id":"A"}', AUTH)[0] == 202
    assert _post(url, b'[{"vehicle_id":"B"},{"vehicle_id":"C"}]', AUTH) == (202, {"accepted": 2})
    assert [g["vehicle_id"] for g in got] == ["A", "B", "C"] and all("t_ingest" in g for g in got)
    assert stats.snapshot()["accepted"] == 3
    srv.shutdown()


@pytest.mark.parametrize("headers", [{}, {"X-CF-Token": ""}, {"X-CF-Token": "wrong"}, {"X-CF-Token": TOKEN + "x"},
                                     {"X-CF-Token": TOKEN[:-1]}])
def test_missing_or_wrong_token_rejected(headers):
    srv, got, stats, url = _server()
    assert _post(url, b'{"vehicle_id":"A"}', headers)[0] == 401
    assert got == [] and stats.snapshot()["rejected"] == 1
    srv.shutdown()


def test_non_ascii_token_header_rejected_safely():
    srv, got, _, _ = _server()
    body = b'{"vehicle_id":"A"}'
    req = (b"POST /ingest HTTP/1.1\r\nHost: x\r\nX-CF-Token: \xff\xfe\xc3\xa9\r\nContent-Length: "
           + str(len(body)).encode() + b"\r\n\r\n" + body)
    assert _raw(srv, req) == 401 and got == []
    assert token_ok("ÿþ", TOKEN) is False and token_ok(None, TOKEN) is False and token_ok("x", "") is False
    srv.shutdown()


def test_missing_token_config_fails_closed(monkeypatch):
    with pytest.raises(ValueError):
        make_handler(lambda i: None, None)
    with pytest.raises(ValueError):
        make_handler(lambda i: None, "")
    monkeypatch.delenv("CF_INGEST_TOKEN", raising=False)
    monkeypatch.delenv("CF_INGEST_ALLOW_NO_TOKEN", raising=False)
    with pytest.raises(SystemExit):
        ingest.serve()                      # exits before touching Kafka or opening a port


def test_explicit_dev_mode_allows_no_token():
    srv, got, _, url = _server(token=None, allow_no_token=True)
    assert _post(url, b'{"vehicle_id":"A"}')[0] == 202 and len(got) == 1
    srv.shutdown()


# --- request validation --------------------------------------------------------------------------
@pytest.mark.parametrize("body", [b"not json", b"[1,2]", b"[]", b'"x"', b"\xff\xfe"])
def test_bad_bodies_are_400(body):
    srv, got, _, url = _server()
    assert _post(url, body, AUTH)[0] == 400 and got == []
    srv.shutdown()


@pytest.mark.parametrize("length,expected", [(b"abc", 400), (b"-5", 400), (b"0", 400), (b"99999999", 413)])
def test_bad_content_length(length, expected):
    srv, got, _, _ = _server()
    req = b"POST /ingest HTTP/1.1\r\nHost: x\r\nX-CF-Token: " + TOKEN.encode() + b"\r\nContent-Length: " + length + b"\r\n\r\n{}"
    assert _raw(srv, req) == expected and got == []
    srv.shutdown()


def test_missing_content_length_is_411():
    srv, got, _, _ = _server()
    assert _raw(srv, b"POST /ingest HTTP/1.1\r\nHost: x\r\nX-CF-Token: " + TOKEN.encode() + b"\r\n\r\n") == 411
    srv.shutdown()


# --- Kafka failures and concurrency --------------------------------------------------------------
def test_send_failure_returns_503_and_server_keeps_serving():
    calls = {"n": 0}

    def flaky(item):
        calls["n"] += 1
        if item["vehicle_id"] == "BAD":
            raise TimeoutError("metadata not available")

    srv, _, stats, url = _server(send=flaky)
    assert _post(url, b'[{"vehicle_id":"A"},{"vehicle_id":"BAD"},{"vehicle_id":"C"}]', AUTH) == \
        (503, {"error": "Kafka unavailable, retry", "accepted": 1})
    assert _post(url, b'{"vehicle_id":"D"}', AUTH)[0] == 202          # next request is fine
    assert stats.snapshot() == {"accepted": 2, "rejected": 0, "failed": 2}
    srv.shutdown()


def test_concurrent_requests_count_exactly():
    srv, got, stats, url = _server()
    with ThreadPoolExecutor(16) as ex:
        codes = list(ex.map(lambda i: _post(url, json.dumps([{"vehicle_id": f"V{i}"}] * 5).encode(), AUTH)[0],
                            range(80)))
    assert codes == [202] * 80 and len(got) == 400 and stats.snapshot()["accepted"] == 400
    srv.shutdown()


def test_lazy_producer_created_once_under_concurrency_and_closed_once():
    made, closed = [], []

    class P:
        def close(self, timeout=None):
            closed.append(self)

    def factory():
        time.sleep(0.01)                  # widen the race window
        made.append(P())
        return made[-1]

    lp = LazyProducer(factory)
    with ThreadPoolExecutor(32) as ex:
        got = set(map(id, ex.map(lambda _: lp.get(), range(200))))
    assert len(made) == 1 and got == {id(made[0])}
    lp.close()
    lp.close()
    assert closed == made
