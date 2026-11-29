import pytest

from cf.detector import Detector
from cf.geo import Road
from cf.threat import ThreatEngine, severity
from sim.simulator import Scenario, WW_AT

ROAD = Road.load()
T0 = 1_800_000_000_000


class Clock:
    def __init__(self):
        self.t = T0

    def __call__(self):
        return self.t


def ping(vid, ts, ch, lat_m, dir_travel, speed=80.0, heading_off=0.0):
    lat, lon = ROAD.point_at(ch, lat_m)
    hdg = (ROAD.bearing_at(ch) + (0 if dir_travel > 0 else 180) + heading_off) % 360
    return {"vehicle_id": vid, "ts": ts, "lat": lat, "lon": lon, "speed_kmph": speed, "heading_deg": hdg,
            "sim": True, "t_gen": ts}


def run(det, clock, pings):
    outs = []
    for p in pings:
        clock.t = p["ts"]
        outs += det.process(p)
    return outs


def states(outs):
    return [v["state"] for t, _, v in outs if t == "suspects" and not v.get("heartbeat")]


# --- geometry ------------------------------------------------------------------------------------
@pytest.mark.parametrize("ch,lat_m", [(0, 7), (6000, -7), (12500, 15), (24990, -3)])
def test_project_roundtrip(ch, lat_m):
    p = ROAD.project(*ROAD.point_at(ch, lat_m))
    assert abs(p.chainage_m - ch) < 1 and abs(p.lateral_m - lat_m) < 0.5 and p.on_segment


def test_far_point_large_lateral():
    assert abs(ROAD.project(*ROAD.point_at(10000, 40)).lateral_m) > 25


# --- detector ------------------------------------------------------------------------------------
def ww_run(vid="WW", start=0, n=8, ch0=15000):
    # on the MYS carriageway (lateral +7) but travelling -1 (towards Bengaluru) at 70 km/h
    return [ping(vid, T0 + (start + i) * 1000, ch0 - i * 19.4, 7.0, -1, 70) for i in range(n)]


def test_normal_vehicle_never_suspected():
    c = Clock()
    outs = run(Detector(ROAD, c), c, [ping("N", T0 + i * 1000, 5000 + i * 25, 7.0, 1) for i in range(20)])
    assert states(outs) == [] and all(v["against_flow"] is False for t, _, v in outs if t == "matched")


def test_wrong_way_confirmed_after_5s():
    c = Clock()
    outs = run(Detector(ROAD, c), c, ww_run())
    sus = [v for t, _, v in outs if t == "suspects"]
    assert [s["state"] for s in sus][:2] == ["SUSPECTED", "CONFIRMED"]
    assert sus[1]["ts"] - sus[0]["ts"] == 5000 and sus[1]["carriageway"] == "MYS"


def test_glitch_two_samples_cleared_not_confirmed():
    c = Clock()
    pings = [ping("G", T0 + i * 1000, 5000 + i * 25, 7.0, 1, heading_off=180 if i in (3, 4) else 0) for i in range(12)]
    assert states(run(Detector(ROAD, c), c, pings)) == ["SUSPECTED", "CLEARED"]


def test_service_road_ignored():
    c = Clock()
    outs = run(Detector(ROAD, c), c, [ping("S", T0 + i * 1000, 9000 - i * 11, 32.0, -1, 40) for i in range(12)])
    assert states(outs) == [] and all(v["on_road"] is False for t, _, v in outs if t == "matched")


def test_detector_tolerates_one_noisy_sample():
    c = Clock()
    pings = ww_run(n=8)
    pings[3] = dict(pings[3], heading_deg=(pings[3]["heading_deg"] + 180) % 360)
    assert states(run(Detector(ROAD, c), c, pings))[:2] == ["SUSPECTED", "CONFIRMED"]


def test_detector_out_of_order_dropped():
    c = Clock()
    pings = ww_run(n=3)
    pings.insert(2, dict(pings[0]))  # duplicate/older ping
    outs = run(Detector(ROAD, c), c, pings)
    assert [v["reason"] for t, _, v in outs if t == "dlq"] == ["out_of_order"]


@pytest.mark.parametrize("raw,reason", [
    ({"__invalid__": "garbage"}, "not_json_object"),
    ({"vehicle_id": "X", "ts": T0}, "missing:lat,lon,speed_kmph,heading_deg"),
    ({"vehicle_id": "X", "ts": T0, "lat": "12.7", "lon": 77.3, "speed_kmph": 1, "heading_deg": 1}, "bad_types"),
    ({"vehicle_id": "X", "ts": T0 - 60_000, "lat": 12.7, "lon": 77.3, "speed_kmph": 1, "heading_deg": 1}, "stale"),
    ({"vehicle_id": "X", "ts": T0 + 60_000, "lat": 12.7, "lon": 77.3, "speed_kmph": 1, "heading_deg": 1}, "future_ts"),
])
def test_detector_invalid_to_dlq(raw, reason):
    c = Clock()
    outs = Detector(ROAD, c).process(raw)
    assert outs[0][0] == "dlq" and outs[0][2]["reason"] == reason


def test_confirmed_cleared_after_stop_10s():
    c = Clock()
    pings = ww_run(n=8) + [ping("WW", T0 + (8 + i) * 1000, 15000 - 8 * 19.4, 7.0, -1, 0.0) for i in range(12)]
    outs = run(Detector(ROAD, c), c, pings)
    cleared = [v for t, _, v in outs if t == "suspects" and v["state"] == "CLEARED"]
    assert cleared and cleared[0]["reason"] == "stopped"


def test_confirmed_cleared_when_direction_turns_normal():
    # hysteresis: a confirmed car that turns around is cleared only after 5 s of legal direction
    c = Clock()
    back = [ping("WW", T0 + (8 + i) * 1000, 15000 - 8 * 19.4 + i * 19.4, 7.0, 1, 70) for i in range(8)]
    outs = run(Detector(ROAD, c), c, ww_run(n=8) + back)
    cleared = [v for t, _, v in outs if t == "suspects" and v["state"] == "CLEARED"]
    assert cleared[0]["reason"] == "direction_normal" and cleared[0]["ts"] - back[0]["ts"] >= 4000


def test_detector_restart_reconfirms():
    # state is in memory: a fresh detector mid-incident re-confirms after another 5 s window
    c = Clock()
    pings = ww_run(n=14)
    run(Detector(ROAD, c), c, pings[:7])
    assert states(run(Detector(ROAD, c), c, pings[7:]))[:2] == ["SUSPECTED", "CONFIRMED"]


# --- threat --------------------------------------------------------------------------------------
def matched(vid, ts, ch, cw, dir_actual, speed=80.0):
    legal = 1 if cw == "MYS" else -1
    return {"vehicle_id": vid, "ts": ts, "chainage_m": ch, "carriageway": cw, "dir_legal": legal,
            "dir_actual": dir_actual, "on_road": True, "speed_kmph": speed, "t_gen": ts}


def confirmed_engine():
    c = Clock()
    e = ThreatEngine(ROAD, c)
    e.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    e.on_suspect({"vehicle_id": "WW", "state": "SUSPECTED", "ts": T0 - 5000, "first_against_ts": T0 - 5000,
                  "carriageway": "MYS", "chainage_m": 15000, "dir_actual": -1})
    return e, c


def test_targets_only_ahead_same_carriageway():
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14000, "MYS", 1))     # ahead of WW, oncoming -> target
    e.on_matched(matched("B", T0, 16000, "MYS", 1))     # behind WW -> not a target
    e.on_matched(matched("C", T0, 14000, "BLR", -1))    # other carriageway -> not a target
    e.on_matched(matched("D", T0, 11000, "MYS", 1))     # 4 km ahead -> out of range
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    targets = [v["target_id"] for t, _, v in outs if t == "v2x"]
    assert targets == ["A"]


def test_tte_and_severity_bands():
    assert (severity(5), severity(30), severity(90), severity(None)) == ("CRITICAL", "WARNING", "ADVISORY", "ADVISORY")
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14400, "MYS", 1, 72))   # gap 600 m, closing 144 km/h = 40 m/s -> 15 s
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    w = [v for t, _, v in outs if t == "v2x" and v["target_id"] == "A"][0]
    assert w["tte_s"] == 15.0 and w["severity"] == "CRITICAL" and w["gap_m"] == 600


def test_gantries_ahead_within_5km():
    e, _ = confirmed_engine()
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    gantries = sorted(v["target_id"] for t, _, v in outs if t == "vms")
    assert gantries == ["G-MYS-12.5"]


def test_suspect_then_cleared_is_dismissed():
    e, _ = confirmed_engine()
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CLEARED", "ts": T0 + 2000, "reason": "not_sustained"})
    assert outs[-1][2]["state"] == "DISMISSED" and not e.open


def test_threat_incident_auto_resolves_without_updates():
    e, _ = confirmed_engine()
    e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                  "chainage_m": 15000, "dir_actual": -1})
    e.on_matched(matched("OTHER", T0 + 16000, 2000, "BLR", -1))   # stream time moves on, WW silent
    outs = e.tick()
    assert outs[-1][2]["state"] == "RESOLVED" and outs[-1][2]["resolve_reason"] == "no_data"


def test_routing_splits_vehicle_and_gantry_warnings():
    c = Clock()
    e = ThreatEngine(ROAD, c)
    e.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    e.on_matched(matched("A", T0, 14000, "MYS", 1))
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    assert {v["target_type"] for t, _, v in outs if t == "v2x"} == {"vehicle"}
    assert {v["target_type"] for t, _, v in outs if t == "vms"} == {"gantry"}


def test_stopped_vehicle_in_path_is_warned_but_other_wrong_way_mover_is_not():
    e, _ = confirmed_engine()
    stalled = dict(matched("STALL", T0, 14000, "MYS", -1, 0.0), wrong_dir=True)   # stopped, heading is noise
    other_ww = dict(matched("WW2", T0, 13500, "MYS", -1, 60.0), wrong_dir=True)   # a second wrong-way mover
    e.on_matched(stalled)
    e.on_matched(other_ww)
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    w = {v["target_id"]: v for t, _, v in outs if t == "v2x"}
    assert set(w) == {"STALL"} and w["STALL"]["tte_s"] == 50.0   # 1000 m at the wrong-way car's 72 km/h


def test_stale_positions_are_not_targeted():
    e, _ = confirmed_engine()
    e.on_matched(matched("OLD", T0 - 12000, 14000, "MYS", 1))   # last seen 12 s ago in stream time
    e.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    e.tick()
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    assert [v["target_id"] for t, _, v in outs if t == "v2x"] == []


def test_threat_restart_recovers_incident_from_heartbeat():
    c = Clock()
    e = ThreatEngine(ROAD, c)                     # fresh engine: no SUSPECTED ever seen
    e.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    e.on_matched(matched("A", T0, 14000, "MYS", 1))
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "heartbeat": True, "ts": T0,
                         "first_against_ts": T0 - 9000, "carriageway": "MYS", "chainage_m": 15000, "dir_actual": -1})
    inc = [v for t, _, v in outs if t == "incidents"]
    assert inc[0]["state"] == "CONFIRMED" and inc[0]["t_suspected"] == T0 - 9000
    assert [v["target_id"] for t, _, v in outs if t == "v2x"] == ["A"]


# --- whole scripted demo, in process -------------------------------------------------------------
def test_demo_scenario_end_to_end():
    c = Clock()
    det, eng, sc = Detector(ROAD, c), ThreatEngine(ROAD, c), Scenario(ROAD, n=120, seed=7)
    incidents, warned = {}, set()
    for t in range(0, 135):
        c.t = T0 + t * 1000
        for raw in sc.step(t, c.t):
            for topic, _, v in det.process(raw):
                res = eng.on_matched(v) if topic == "matched" else eng.on_suspect(v) if topic == "suspects" else []
                for tt, _, vv in res:
                    if tt == "incidents":
                        incidents.setdefault(vv["ww_vehicle_id"], []).append(vv)
        for tt, _, vv in eng.tick():
            if tt == "incidents":
                incidents.setdefault(vv["ww_vehicle_id"], []).append(vv)
            elif tt == "v2x":
                warned.add(vv["target_id"])
    ww = incidents["SIM-DL3C-0007"]
    confirmed = next(i for i in ww if i["state"] == "CONFIRMED")
    assert 4000 <= confirmed["t_confirmed"] - (T0 + WW_AT * 1000) <= 7000
    assert ww[-1]["state"] == "RESOLVED"
    confirmed_others = [k for k, v in incidents.items() if k != "SIM-DL3C-0007" and any(i["state"] == "CONFIRMED" for i in v)]
    assert confirmed_others == []                               # decoys never confirmed
    assert incidents[sc.glitch_vid][-1]["state"] == "DISMISSED"  # glitch suspected then dismissed
    assert "SIM-KA51-SR01" not in incidents                     # service road ignored entirely
    assert len(warned) >= 5


# --- review regressions ----------------------------------------------------------------------------
def test_older_position_does_not_overwrite_newer():
    # a restarted upstream replays its backlog: T2 arrives, then the same vehicle at an older T1
    e, _ = confirmed_engine()
    e.on_matched(matched("A", T0, 14400, "MYS", 1, 72))          # T2: 600 m ahead of WW
    e.on_matched(matched("A", T0 - 8000, 12800, "MYS", 1, 72))   # T1 (older): would put it 2.2 km ahead
    e.on_matched(matched("A", T0, 12000, "MYS", 1, 72))          # same ts repeated with other data: ignored too
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1})
    w = [v for t, _, v in outs if t == "v2x" and v["target_id"] == "A"][0]
    assert e.latest["A"]["ts"] == T0 and w["gap_m"] == 600 and w["tte_s"] == 15.0 and w["severity"] == "CRITICAL"


def test_stale_replay_does_not_keep_an_incident_alive():
    e, _ = confirmed_engine()
    e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                  "chainage_m": 15000, "dir_actual": -1})
    e.on_matched(matched("WW", T0 - 3000, 15050, "MYS", -1, 72))  # replayed older ping of the wrong-way car
    assert e.open["WW"]["_last_update"] == T0


def test_incident_ids_unique_across_restart_and_stable_for_recovery():
    def first_incident(engine, first_ts):
        engine.on_matched(matched("WW", first_ts + 5000, 15000, "MYS", -1, 72))
        outs = engine.on_suspect({"vehicle_id": "WW", "state": "SUSPECTED", "ts": first_ts,
                                  "first_against_ts": first_ts, "carriageway": "MYS", "chainage_m": 15000})
        return outs[0][2]["incident_id"]
    a = first_incident(ThreatEngine(ROAD, Clock()), T0)
    b = first_incident(ThreatEngine(ROAD, Clock()), T0 + 600_000)   # after a restart, a new incident
    assert a != b
    rec = ThreatEngine(ROAD, Clock())                                # restart mid-incident: recovered via heartbeat
    rec.on_matched(matched("WW", T0 + 9000, 15000, "MYS", -1, 72))
    outs = rec.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "heartbeat": True, "ts": T0 + 9000,
                           "first_against_ts": T0, "carriageway": "MYS", "chainage_m": 15000, "dir_actual": -1})
    assert [v["incident_id"] for t, _, v in outs if t == "incidents"][0] == a


def test_warning_outputs_carry_schema_version_and_sim_flag():
    e, _ = confirmed_engine()
    e.on_matched(dict(matched("WW", T0 + 1, 15000, "MYS", -1, 72), sim=True))   # newer than confirmed_engine()'s
    e.on_matched(dict(matched("A", T0 + 1, 14000, "MYS", 1), sim=True))
    outs = e.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                         "chainage_m": 15000, "dir_actual": -1, "sim": True})
    for topic in ("v2x", "vms", "incidents"):
        vals = [v for t, _, v in outs if t == topic]
        assert vals and all(v["v"] == 1 and v["sim"] is True for v in vals), topic
    real = ThreatEngine(ROAD, Clock())                                # non-simulated input is not labelled sim
    real.on_matched(matched("WW", T0, 15000, "MYS", -1, 72))
    real.on_matched(matched("A", T0, 14000, "MYS", 1))
    outs = real.on_suspect({"vehicle_id": "WW", "state": "CONFIRMED", "ts": T0, "carriageway": "MYS",
                            "chainage_m": 15000, "dir_actual": -1})
    assert all(v["sim"] is False for t, _, v in outs if t == "v2x")


def test_detector_forgets_idle_vehicles():
    from cf import detector as d
    c = Clock()
    det = Detector(ROAD, c)
    for i in range(300):
        det.process(ping(f"OLD{i}", T0, 5000, 7.0, 1))
    c.t = T0 + d.IDLE_PRUNE_MS + 1000
    n = 0
    while det._calls % d.PRUNE_EVERY:
        n += 1
        det.process(ping("LIVE", c.t + n, 5000, 7.0, 1))
    assert set(det.v) == {"LIVE"}
