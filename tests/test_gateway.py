import os

os.environ["GATEWAY_NO_KAFKA"] = "1"
from gateway.app import State  # noqa: E402


def test_latency_uses_local_receive_clock_and_dismissals_are_counted():
    s = State()
    # t_matched comes from a skewed Condense clock; it must not affect the figure
    s.ingest("matched", {"vehicle_id": "A", "t_gen": 1000, "t_matched": 999_999, "on_road": True}, now=1150)
    s.ingest("incidents", {"incident_id": "I1", "state": "SUSPECTED", "ww_vehicle_id": "G"}, now=1200)
    s.ingest("incidents", {"incident_id": "I1", "state": "DISMISSED", "ww_vehicle_id": "G"}, now=1300)
    s.ingest("v2x", {"target_id": "A", "target_type": "vehicle", "incident_id": "I2", "t_gen_first": 500,
                     "t_emit": 9_999_999}, now=6000)
    assert list(s.lat) == [150] and s.first_warn["I2"] == 5500 and list(s.dismissed) == ["I1"] and s.dismissed_total == 1


def test_rates_decay_when_topic_goes_quiet():
    s = State()
    s.ingest("dlq", {"reason": "stale"}, now=0)
    assert "dlq" not in {k for k, v in s.snapshot()["stats"]["rates"].items() if v}


# ---- final sprint: lifecycle, retention, malformed input, strict JSON, endpoints ----------------------------
import asyncio  # noqa: E402
import json  # noqa: E402
import math  # noqa: E402

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from gateway import app as gw  # noqa: E402


class _Stop(BaseException):
    pass


def test_consumer_closed_on_every_reconnect():
    made = []

    class C:
        def __init__(self, fail_at):
            self.fail_at, self.closes = fail_at, 0
            made.append(self)

        def partitions_for_topic(self, t):
            if self.fail_at == "missing" and t.endswith("vms_out"):
                return None
            return {0}

        def assign(self, _):
            pass

        def seek_to_end(self):
            pass

        def poll(self, **_):
            raise RuntimeError("poll failed")

        def close(self):
            self.closes += 1
            raise OSError("close errors are logged, not raised")

    kinds = iter(["poll", "missing", "poll", "ctor"])

    def make():
        k = next(kinds)
        if k == "ctor":
            raise ConnectionError("constructor failed")   # no consumer: nothing to close, no second error
        return C(k)

    sleeps = []

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 4:
            raise _Stop

    with pytest.raises(_Stop):
        gw.consume_forever(make_consumer=make, sleep=sleep)
    assert [c.closes for c in made] == [1, 1, 1] and gw.S.connected is False
    assert sleeps == [1, 2, 1, 2]   # grows while failing, resets after a successful assign


def test_dismissed_and_first_warning_retention_is_bounded():
    s = State()
    for k in range(gw.KEEP_IDS + 300):
        s.ingest("incidents", {"incident_id": f"I{k}", "state": "DISMISSED", "ww_vehicle_id": "G"}, now=k)
        s.ingest("v2x", {"target_id": f"T{k}", "target_type": "vehicle", "incident_id": f"I{k}", "t_gen_first": 0},
                 now=k)
    s.ingest("incidents", {"incident_id": "I0", "state": "DISMISSED"}, now=1)   # id evicted from the dedupe set
    assert len(s.dismissed) == gw.KEEP_IDS and len(s.first_warn) == gw.KEEP_IDS and len(s.incidents) == 20
    assert s.dismissed_total >= gw.KEEP_IDS + 300
    last = f"I{gw.KEEP_IDS + 299}"
    assert last in s.first_warn and last in s.incidents   # the newest (active) incident is kept


@pytest.mark.parametrize("key,rec", [
    ("matched", {"vehicle_id": ["unhashable"]}), ("matched", {"vehicle_id": "A", "speed_kmph": "fast"}),
    ("matched", {"vehicle_id": "B", "t_gen": float("nan")}), ("incidents", {"state": "CONFIRMED"}),
    ("incidents", {"incident_id": "I", "state": "CONFIRMED"}), ("v2x", {"target_type": "vehicle"}),
    ("v2x", {"target_id": "A", "target_type": "vehicle", "severity": 7, "tte_s": "soon"}),
    ("vms", {"target_id": "G1", "target_type": "gantry"}), ("dlq", "not a dict"), ("matched", None)])
def test_malformed_source_records_never_break_snapshots(key, rec):
    s = State()
    s.ingest("matched", {"vehicle_id": "OK", "on_road": True, "t_gen": time_ms() - 100}, now=time_ms())
    s.ingest(key, rec, now=time_ms())
    snap = s.snapshot()
    json.loads(gw.dumps(snap))                                    # strict, parseable
    assert any(v[0] == "OK" for v in snap["vehicles"])


def time_ms():
    import time
    return time.time() * 1000


def test_vehicle_flag_precedence_and_expiry():
    s, now = State(), time_ms()
    for vid, on in (("WW", True), ("T", True), ("OFF", False), ("N", True), ("OLD", True)):
        s.ingest("matched", {"vehicle_id": vid, "on_road": on}, now=now - (11000 if vid == "OLD" else 0))
    s.ingest("incidents", {"incident_id": "I", "state": "CONFIRMED", "ww_vehicle_id": "WW"}, now=now)
    s.ingest("v2x", {"target_id": "T", "target_type": "vehicle", "severity": "CRITICAL", "incident_id": "I"}, now=now)
    s.ingest("v2x", {"target_id": "N", "target_type": "vehicle", "severity": "WARNING"}, now=now - 4000)  # expired
    flags = {v[0]: v[5] for v in s.snapshot()["vehicles"]}
    assert flags == {"WW": "ww", "T": "critical", "OFF": "off", "N": "ok"}   # OLD evicted after 10 s


def test_incident_gets_gateway_receive_time_and_list_is_truncated():
    s = State()
    for k in range(25):
        s.ingest("incidents", {"incident_id": f"I{k}", "state": "RESOLVED", "t_emit": 1}, now=5000 + k)
    snap = s.snapshot()
    assert len(snap["incidents"]) == 8 and snap["incidents"][0]["t_recv"] == 5024   # newest first, own clock


def test_non_finite_values_become_null_in_sse_json():
    snap = {"a": float("nan"), "b": [float("inf"), 1.5], "c": {"d": -float("inf")}}
    out = gw.dumps(snap)
    assert json.loads(out) == {"a": None, "b": [None, 1.5], "c": {"d": None}} and "NaN" not in out
    s = State()
    s.lat.append(float("nan"))                                    # even if it got into latency state
    json.loads(gw.dumps(s.snapshot()))


def test_endpoints_without_kafka():
    with TestClient(gw.app) as c:
        assert c.get("/").status_code == 200 and "Counterflow" in c.get("/").text
        h = c.get("/healthz").json()
        assert set(h) == {"connected", "vehicles"}
        road = c.get("/api/road").json()
        assert len(road["chainages"]) == len(road["carriageways"]["MYS"]) and road["gantries"][0]["lonlat"]
        lon, lat = road["gantries"][0]["lonlat"]
        assert 75 < lon < 78 and 12 < lat < 13.5
        r = c.get("/api/state")
        assert r.headers["content-type"].startswith("application/json") and "vehicles" in r.json()


def test_sse_stream_headers_and_strict_frames():
    class Req:
        def __init__(self):
            self.n = 0

        async def is_disconnected(self):
            self.n += 1
            return self.n > 2

    gw.S.lat.append(float("nan"))
    resp = asyncio.run(gw.events(Req()))
    assert resp.media_type == "text/event-stream" and resp.headers["cache-control"] == "no-cache"

    async def frames():
        return [f async for f in resp.body_iterator]
    out = asyncio.run(frames())
    assert len(out) == 2
    for f in out:
        assert f.startswith("data: ") and f.endswith("\n\n")
        json.loads(f[6:])
    gw.S.lat.clear()
