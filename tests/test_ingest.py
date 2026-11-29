import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

from cf.ingest import make_handler


def _server(token=None):
    got = []
    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(got.append, token))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, got, f"http://127.0.0.1:{srv.server_address[1]}/ingest"


def _post(url, body, headers=None):
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_ingest_accepts_object_and_array():
    srv, got, url = _server()
    assert _post(url, b'{"vehicle_id":"A"}')[0] == 202
    assert _post(url, b'[{"vehicle_id":"B"},{"vehicle_id":"C"}]') == (202, {"accepted": 2})
    assert [g["vehicle_id"] for g in got] == ["A", "B", "C"] and all("t_ingest" in g for g in got)
    srv.shutdown()


def test_ingest_rejects_bad_json_and_bad_token():
    srv, got, url = _server(token="s3")
    assert _post(url, b'{"vehicle_id":"A"}')[0] == 401
    assert _post(url, b'not json', {"X-CF-Token": "s3"})[0] == 400
    assert _post(url, b'[1,2]', {"X-CF-Token": "s3"})[0] == 400
    assert got == []
    srv.shutdown()
