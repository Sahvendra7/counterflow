"""cf-detector (Condense custom transform, stateful).

raw ping -> validate -> map-match (carriageway, chainage, legal vs actual direction) -> per-vehicle 5 s window.
Emits every valid ping to `matched`, state transitions to `suspects`, rejects to `dlq`.
State lives in memory; after a restart it is rebuilt from the live stream within about 5 s.
"""
import json
import math
import time

CONFIRM_MS = 5000
CONFIRM_MIN_SAMPLES = 4
MIN_SPEED_KMPH = 15.0
LAT_MIN, LAT_MAX, OFFROAD_M = 1.0, 22.0, 25.0
MIN_COS = 0.5  # heading within ~60 deg of the road axis; otherwise crossing/turning, not counted
CLEAR_DIRECTION_MS = 5000
CLEAR_STOPPED_MS = 10000
STALE_MS, FUTURE_MS = 30000, 5000
IDLE_PRUNE_MS, PRUNE_EVERY = 120000, 5000   # forget vehicles silent for 2 min (state would otherwise grow forever)
REQUIRED = ("vehicle_id", "ts", "lat", "lon", "speed_kmph", "heading_deg")


def _num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


class _V:
    __slots__ = ("last_ts", "state", "first_ts", "t_gen_first", "n", "misses", "last_wrong_ts",
                 "stopped_since", "last_lat", "carriageway", "last_hb")

    def __init__(self):
        self.last_ts, self.state, self.first_ts, self.t_gen_first = -1, "NORMAL", None, None
        self.n = self.misses = 0
        self.last_wrong_ts = self.stopped_since = self.last_lat = self.carriageway = None
        self.last_hb = 0


class Detector:
    def __init__(self, road, clock=None):
        self.road = road
        self.clock = clock or (lambda: time.time() * 1000)
        self.v = {}
        self._calls = 0

    def _dlq(self, raw, reason):
        vid = raw.get("vehicle_id") if isinstance(raw, dict) else None
        try:   # keep the evidence, but never let it break strict-JSON serialization of the DLQ record
            json.dumps(raw, allow_nan=False)
            record = raw
        except (TypeError, ValueError):
            record = {"__unserializable__": repr(raw)[:500]}
        return [("dlq", str(vid)[:200] if vid else None,
                 {"reason": reason, "record": record, "t_rejected": int(self.clock())})]

    def process(self, raw):
        self._calls += 1
        if self._calls % PRUNE_EVERY == 0:
            cutoff = self.clock() - IDLE_PRUNE_MS
            for vid in [k for k, st in self.v.items() if st.last_ts < cutoff]:
                del self.v[vid]   # safe: anything that old is rejected as stale before state is consulted
        if not isinstance(raw, dict) or "__invalid__" in raw:
            return self._dlq(raw, "not_json_object")
        missing = [k for k in REQUIRED if k not in raw]
        if missing:
            return self._dlq(raw, "missing:" + ",".join(missing))
        if not all(_num(raw[k]) for k in REQUIRED[1:]) or not isinstance(raw["vehicle_id"], str):
            return self._dlq(raw, "bad_types")
        if not raw["vehicle_id"].strip():
            return self._dlq(raw, "bad_vehicle_id")
        if raw["speed_kmph"] < 0:
            return self._dlq(raw, "bad_speed")   # 0 is a real stopped car; negative is a broken sensor/feed
        now, ts = self.clock(), raw["ts"]
        if now - ts > STALE_MS:
            return self._dlq(raw, "stale")
        if ts - now > FUTURE_MS:
            return self._dlq(raw, "future_ts")
        vid = raw["vehicle_id"]
        st = self.v.setdefault(vid, _V())
        if ts <= st.last_ts:
            return self._dlq(raw, "out_of_order")
        prev_ts, st.last_ts = st.last_ts, ts

        p = self.road.project(raw["lat"], raw["lon"])
        on_road = p.on_segment and abs(p.lateral_m) <= OFFROAD_M
        carriageway = None
        if on_road:
            if abs(p.lateral_m) >= LAT_MIN:
                carriageway = "MYS" if p.lateral_m > 0 else "BLR"
            else:
                carriageway = st.carriageway  # on the centreline: keep last known side
        dir_legal = {"MYS": 1, "BLR": -1}.get(carriageway, 0)
        c = math.cos(math.radians(raw["heading_deg"] - p.bearing_deg))
        dir_actual = (1 if c > 0 else -1) if abs(c) >= MIN_COS else 0
        wrong_dir = bool(on_road and carriageway and dir_actual and dir_actual != dir_legal
                         and abs(p.lateral_m) <= LAT_MAX)
        against = wrong_dir and raw["speed_kmph"] >= MIN_SPEED_KMPH
        accel = raw.get("accel_mps2") if _num(raw.get("accel_mps2")) else 0.0
        evasive = accel <= -4.0 or (st.last_lat is not None and 0 < ts - prev_ts <= 1500
                                    and abs(p.lateral_m - st.last_lat) >= 2.5)
        st.last_lat, st.carriageway = p.lateral_m, carriageway or st.carriageway

        m = {"v": 1, "vehicle_id": vid, "ts": ts, "lat": raw["lat"], "lon": raw["lon"],
             "speed_kmph": raw["speed_kmph"], "heading_deg": raw["heading_deg"],
             "chainage_m": round(p.chainage_m, 1), "lateral_m": round(p.lateral_m, 2),
             "carriageway": carriageway, "dir_legal": dir_legal, "dir_actual": dir_actual,
             "on_road": on_road, "wrong_dir": wrong_dir, "against_flow": against, "evasive": evasive,
             "sim": bool(raw.get("sim", False)), "t_gen": raw["t_gen"] if _num(raw.get("t_gen")) else ts, "t_matched": int(now)}
        outs = [("matched", vid, m)]
        outs += self._window(st, m)
        return outs

    def _event(self, st, m, state, reason, prev):
        st.state = state
        return [("suspects", m["vehicle_id"], {
            "v": 1, "vehicle_id": m["vehicle_id"], "state": state, "prev_state": prev, "reason": reason,
            "ts": m["ts"], "first_against_ts": st.first_ts, "t_gen_first": st.t_gen_first,
            "chainage_m": m["chainage_m"], "carriageway": m["carriageway"], "dir_actual": m["dir_actual"],
            "speed_kmph": m["speed_kmph"], "sim": m["sim"], "t_emit": int(self.clock())})]

    def _window(self, st, m):
        ts = m["ts"]
        if st.state == "NORMAL":
            if m["against_flow"]:
                st.first_ts, st.t_gen_first, st.n, st.misses, st.last_wrong_ts = ts, m["t_gen"], 1, 0, ts
                return self._event(st, m, "SUSPECTED", "against_flow", "NORMAL")
            return []
        if st.state == "SUSPECTED":
            if m["against_flow"]:
                st.n, st.misses, st.last_wrong_ts = st.n + 1, 0, ts
                if ts - st.first_ts >= CONFIRM_MS and st.n >= CONFIRM_MIN_SAMPLES:
                    st.stopped_since, st.last_hb = None, ts
                    return self._event(st, m, "CONFIRMED", f"against_flow_{CONFIRM_MS // 1000}s", "SUSPECTED")
                return []
            st.misses += 1  # tolerate one noisy sample inside the window
            if st.misses >= 2:
                return self._cleared(st, m, "not_sustained", "SUSPECTED")
            return []
        # CONFIRMED
        if m["wrong_dir"] or m["speed_kmph"] < 5:
            st.last_wrong_ts = ts
        st.stopped_since = (st.stopped_since or ts) if m["speed_kmph"] < 5 else None
        if not m["on_road"]:
            return self._cleared(st, m, "left_road", "CONFIRMED")
        if st.stopped_since is not None and ts - st.stopped_since >= CLEAR_STOPPED_MS:
            return self._cleared(st, m, "stopped", "CONFIRMED")
        if ts - st.last_wrong_ts >= CLEAR_DIRECTION_MS:
            return self._cleared(st, m, "direction_normal", "CONFIRMED")
        if ts - st.last_hb >= 5000:  # heartbeat so a restarted cf-threat can recover the incident
            st.last_hb = ts
            out = self._event(st, m, "CONFIRMED", "heartbeat", "CONFIRMED")
            out[0][2]["heartbeat"] = True
            return out
        return []

    def _cleared(self, st, m, reason, prev):
        out = self._event(st, m, "CLEARED", reason, prev)
        st.state, st.first_ts, st.n, st.misses, st.stopped_since = "NORMAL", None, 0, 0, None
        return out
