"""Regression tests for the final engineering sprint: threat projection through a U-turn, restart-backlog replay,
finite-number validation, strict JSON on Kafka, and bounded threat state. No network or Kafka needed."""
import json
import math

import pytest

from cf import kafka_io
from cf.detector import Detector
from cf.threat import CLOSED_MAX, INCIDENT_TIMEOUT_MS, ThreatEngine, gap_text
from tests.test_core import ROAD, T0, Clock, confirmed_engine, matched, ping

CONFIRM = {"vehicle_id": "WW", "state": "CONFIRMED", "carriageway": "MYS", "chainage_m": 15000, "dir_actual": -1}


def v2x(outs):
    return {v["target_id"]: v for t, _, v in outs if t == "v2x"}


def confirm(e, ts=T0, **kw):
    return e.on_suspect(dict(CONFIRM, ts=ts, **kw))


# --- A1: U-turn during the detector's direction-clear hysteresis ---------------------------------------------
def test_wrong_way_projection_unchanged():
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14000, "MYS", 1, 72))   # 1000 m ahead of WW on its wrong-way path
    w = v2x(confirm(e))
    assert set(w) == {"A"} and w["A"]["tte_s"] == 25.0      # head-on: 1000 m / (72+72 km/h)


def test_u_turn_does_not_reverse_the_threat_path():
    e, _ = confirmed_engine()
    confirm(e)
    # WW turns round: still CONFIRMED (detector holds 5 s before clearing) but now heading the legal way
    e.on_matched(matched("WW", T0 + 1000, 15020, "MYS", 1, 72))
    e.on_matched(matched("BEHIND", T0 + 1000, 16000, "MYS", 1, 72))   # was behind WW; WW now drives towards its tail
    e.on_matched(matched("A", T0 + 1000, 14020, "MYS", 1, 72))        # still on the wrong-way side
    outs = e.tick()
    w = v2x(outs)
    assert "BEHIND" not in w, "projection flipped onto the vehicles WW was moving away from"
    inc = [v for t, _, v in outs if t == "incidents"][-1]
    assert inc["dir_actual"] == -1 and inc["path_to_m"] < inc["path_from_m"]


def test_u_turn_closing_speed_is_not_head_on():
    e, _ = confirmed_engine()
    confirm(e)
    e.on_matched(matched("WW", T0 + 1000, 15000, "MYS", 1, 72))   # receding from A at 72 km/h
    e.on_matched(matched("A", T0 + 1000, 14000, "MYS", 1, 72))    # A follows at the same 72 km/h: no closing
    a = v2x(e.tick())["A"]
    assert a["tte_s"] is None and a["severity"] == "ADVISORY"     # not a 25 s head-on CRITICAL/WARNING


def test_heading_unclear_is_treated_as_wrong_way():
    e, _ = confirmed_engine()
    e.on_matched(matched("WW", T0 + 1000, 15000, "MYS", 0, 72))   # crossing/turning: dir_actual 0
    e.on_matched(matched("A", T0 + 1000, 14000, "MYS", 1, 72))
    confirm(e, ts=T0 + 1000)
    assert v2x(e.tick())["A"]["tte_s"] == 25.0                     # conservative: still head-on


# --- A2: cross-topic restart backlog ------------------------------------------------------------------------
def test_old_suspected_after_newer_positions_is_ignored():
    e = ThreatEngine(ROAD, Clock())
    e.on_matched(matched("A", T0 + 60000, 14000, "MYS", 1))       # matched backlog already at T0+60 s
    e.on_matched(matched("WW", T0 + 60000, 15000, "MYS", -1, 72))
    old = {"vehicle_id": "WW", "state": "SUSPECTED", "ts": T0, "first_against_ts": T0}
    assert e.on_suspect(old) == [] and not e.open
    assert e.on_suspect(dict(old, state="CONFIRMED", ts=T0 + 5000)) == [] and not e.open
    assert v2x(e.tick()) == {}


def test_closed_incident_is_never_reopened_by_replay():
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14000, "MYS", 1))
    confirm(e, first_against_ts=T0 - 5000)
    closed = e.on_suspect({"vehicle_id": "WW", "state": "CLEARED", "ts": T0 + 1000, "reason": "stopped"})
    assert closed[-1][2]["state"] == "RESOLVED" and not e.open
    # restarted detector replays the confirmation and a heartbeat of that same (closed) incident
    assert confirm(e, ts=T0 + 500, first_against_ts=T0 - 5000) == []
    assert confirm(e, ts=T0 + 900, first_against_ts=T0 - 5000, heartbeat=True) == []
    assert not e.open and v2x(e.tick()) == {}


def test_duplicate_lifecycle_messages_are_idempotent():
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14000, "MYS", 1))
    first = confirm(e, first_against_ts=T0 - 5000)
    again = confirm(e, first_against_ts=T0 - 5000)
    assert [v["state"] for t, _, v in first if t == "incidents"] == ["CONFIRMED", "CONFIRMED"]
    assert again == []                                             # no second transition, no warning burst
    clear = {"vehicle_id": "WW", "state": "CLEARED", "ts": T0 + 1000, "reason": "stopped"}
    assert len(e.on_suspect(clear)) == 1 and e.on_suspect(clear) == []


def test_old_cleared_from_previous_episode_does_not_close_current_incident():
    e, _ = confirmed_engine()                                      # incident began at T0-5000
    assert e.on_suspect({"vehicle_id": "WW", "state": "CLEARED", "ts": T0 - 8000, "reason": "x"}) == []
    assert "WW" in e.open


def test_live_heartbeat_still_recovers_after_restart():
    e = ThreatEngine(ROAD, Clock())
    e.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    e.on_matched(matched("A", T0, 14000, "MYS", 1))
    outs = confirm(e, ts=T0 - 4000, first_against_ts=T0 - 20000, heartbeat=True)   # within the 15 s window
    assert "WW" in e.open and set(v2x(outs)) == {"A"}


def test_closed_ids_are_bounded():
    e = ThreatEngine(ROAD, Clock())
    for k in range(CLOSED_MAX + 50):
        ts = T0 + k
        e.on_suspect({"vehicle_id": f"V{k}", "state": "SUSPECTED", "ts": ts, "first_against_ts": ts})
        e.on_suspect({"vehicle_id": f"V{k}", "state": "CLEARED", "ts": ts, "reason": "not_sustained"})
    assert len(e.closed) == CLOSED_MAX and not e.open
    e.on_matched(matched("X", T0 + 11 * 60000, 1000, "MYS", 1))
    e.tick()
    assert not e.closed                                            # expired after 10 min of stream time


def test_active_incident_survives_long_running_cleanup():
    e, _ = confirmed_engine()
    for k in range(1, 40):                                         # 40 s of steady updates
        e.on_matched(matched("WW", T0 + k * 1000, 15000 - 20 * k, "MYS", -1, 72))
        if k % 5 == 0:
            confirm(e, ts=T0 + k * 1000, heartbeat=True)
        e.tick()
    assert e.open["WW"]["state"] == "CONFIRMED"


# --- D2: driver-facing distance text --------------------------------------------------------------------------
@pytest.mark.parametrize("gap,text", [(0.4, "UNDER 100 m"), (1, "UNDER 100 m"), (49, "UNDER 100 m"),
                                      (50, "UNDER 100 m"), (99, "UNDER 100 m"), (100, "100 m"), (150, "100 m"),
                                      (2999, "2900 m")])
def test_gap_text_never_overstates_distance(gap, text):
    assert gap_text(gap) == text


def test_close_target_message_is_not_zero_metres():
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14970, "MYS", 1))                # 30 m ahead
    a = v2x(confirm(e))["A"]
    assert "UNDER 100 m" in a["message"] and " 0 m" not in a["message"] and a["gap_m"] == 30


# --- B / D1: detector validation ------------------------------------------------------------------------------
def det_one(rec):
    c = Clock()
    c.t = T0   # the detector's own clock; the record's ts may be the malformed value under test
    return Detector(ROAD, c).process(rec)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf"), True, "123"])
def test_bad_t_gen_falls_back_to_ts(bad):
    out = det_one(dict(ping("A", T0, 5000, 7, 1), t_gen=bad))
    m = [v for t, _, v in out if t == "matched"][0]
    assert m["t_gen"] == T0
    json.dumps(m, allow_nan=False)


def test_missing_t_gen_falls_back_to_ts():
    p = ping("A", T0, 5000, 7, 1)
    del p["t_gen"]
    assert [v for t, _, v in det_one(p) if t == "matched"][0]["t_gen"] == T0


@pytest.mark.parametrize("field,value,reason", [
    ("ts", float("nan"), "bad_types"), ("ts", True, "bad_types"), ("lat", float("inf"), "bad_types"),
    ("vehicle_id", "", "bad_vehicle_id"), ("vehicle_id", "   ", "bad_vehicle_id"),
    ("speed_kmph", -1.0, "bad_speed")])
def test_malformed_records_are_dead_lettered_with_reason(field, value, reason):
    out = det_one(dict(ping("A", T0, 5000, 7, 1), **{field: value}))
    assert [(t, v["reason"]) for t, _, v in out] == [("dlq", reason)]
    json.dumps(out[0][2], allow_nan=False)                         # the DLQ record itself is strict JSON


def test_zero_speed_is_valid():
    out = det_one(dict(ping("A", T0, 5000, 7, 1), speed_kmph=0.0))
    assert out[0][0] == "matched"


# --- B: strict JSON at the Kafka boundary ---------------------------------------------------------------------
@pytest.mark.parametrize("raw", [b'{"t_gen": NaN}', b'{"t_gen": Infinity}', b'{"t_gen": -Infinity}',
                                 b'{"t_gen": 1e999}', b'{not json', b'\xff\xfe', b''])
def test_decode_rejects_malformed_and_non_finite(raw):
    v = kafka_io._decode(raw)
    assert set(v) == {"__invalid__"} and isinstance(v["__invalid__"], str)


def test_decode_keeps_valid_json():
    assert kafka_io._decode(b'{"a": 1.5, "b": [1, 2], "c": null}') == {"a": 1.5, "b": [1, 2], "c": None}


def test_invalid_record_flows_to_dlq():
    out = Detector(ROAD, Clock()).process(kafka_io._decode(b'{"ts": NaN}'))
    assert [(t, v["reason"]) for t, _, v in out] == [("dlq", "not_json_object")]
    kafka_io._encode(out[0][2])


def test_encoder_is_strict_and_send_all_survives_bad_value():
    with pytest.raises(ValueError):
        kafka_io._encode({"x": math.nan})

    class P:
        def __init__(self):
            self.sent = []

        def send(self, topic, key, value):
            self.sent.append(kafka_io._encode(value))

    p = P()
    kafka_io.send_all(p, [("dlq", "k", {"x": math.nan}), ("dlq", "k", {"x": 1})])
    assert p.sent == [b'{"x":1}']


# --- kafka_io.run_forever: reconnect, tick, resource closure --------------------------------------------------
class Stop(BaseException):
    pass


class Rec:
    def __init__(self, topic, value):
        self.topic, self.value = topic, value


def test_run_forever_ticks_closes_and_reconnects(monkeypatch):
    from cf import config
    made, closed, sent, ticks = [], [], [], []

    class C:
        def __init__(self):
            self.n = 0
            made.append(self)

        def poll(self, **_):
            self.n += 1
            if self.n == 1:
                return {"tp": [Rec(config.TOPICS["raw"], {"vehicle_id": "A"})]}
            raise RuntimeError("broker dropped")

        def close(self):
            closed.append(self)

    class P:
        def send(self, topic, key, value):
            sent.append((topic, value))

        def close(self):
            closed.append(self)

    sleeps = []

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 3:
            raise Stop

    def make_consumer(*_):
        if made:   # first connect works, later reconnects fail before a consumer exists
            raise ConnectionError("no broker")
        return C()

    monkeypatch.setattr(kafka_io, "make_consumer", make_consumer)
    monkeypatch.setattr(kafka_io, "make_producer", lambda: P())
    monkeypatch.setattr(kafka_io.time, "sleep", sleep)
    with pytest.raises(Stop):
        kafka_io.run_forever(["raw"], "g", lambda _t, v: [("matched", "A", v)],
                             on_tick=lambda: ticks.append(1) or [], tick_s=0.0)
    assert len(made) == 1 and len(closed) == 2                     # consumer and producer closed; no double close
    assert sent[0] == (config.TOPICS["matched"], {"vehicle_id": "A"}) and ticks
    assert sleeps == [1, 2, 4]                                     # exponential backoff kept


def test_threat_timeout_constant_matches_heartbeat_cadence():
    assert INCIDENT_TIMEOUT_MS > 5000 * 2                          # two missed heartbeats before replay is dropped
