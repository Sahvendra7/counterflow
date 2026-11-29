"""cf-threat (Condense custom transform, stateful).

Keeps the latest matched position per vehicle plus the incident lifecycle. Every tick, for each confirmed
wrong-way vehicle W it finds the vehicles and gantries ahead of W on W's carriageway (the ones W is driving
towards), computes time-to-encounter, and emits targeted warnings plus an incident update.
Stream time (max event ts seen) drives staleness, so results do not depend on container clocks.
"""

import time

PATH_M, GANTRY_M = 3000.0, 5000.0
CRITICAL_S, WARNING_S = 20.0, 45.0
STALE_MS, INCIDENT_TIMEOUT_MS = 10000, 15000
CLOSED_KEEP_MS, CLOSED_MAX = 600000, 2000   # remember closed incident ids 10 min (replay guard), bounded


def severity(tte_s):
    if tte_s is None:
        return "ADVISORY"
    return "CRITICAL" if tte_s < CRITICAL_S else "WARNING" if tte_s < WARNING_S else "ADVISORY"


def gap_text(gap_m):
    """Distance for a driver's message, rounded down to 100 m so it never reads farther than the vehicle is
    (round(gap, -2) showed "0 m" under 50 m and "200 m" at 150 m)."""
    return "UNDER 100 m" if gap_m < 100 else f"{int(gap_m // 100) * 100} m"


class ThreatEngine:
    def __init__(self, road, clock=None):
        self.road = road
        self.clock = clock or (lambda: time.time() * 1000)
        self.latest = {}       # vehicle_id -> matched record
        self.open = {}         # ww vehicle_id -> incident dict
        self.closed = {}       # incident_id -> stream time it closed (insertion-ordered, bounded)
        self.now = 0           # stream time

    # -- inputs -----------------------------------------------------------------------------------
    def on_matched(self, m):
        if not isinstance(m, dict) or "vehicle_id" not in m or "ts" not in m:
            return []
        self.now = max(self.now, m["ts"])
        prev = self.latest.get(m["vehicle_id"])
        if prev is not None and m["ts"] <= prev["ts"]:
            return []   # older or repeated position (a restarted upstream replays its backlog): keep the newest
        self.latest[m["vehicle_id"]] = m
        inc = self.open.get(m["vehicle_id"])
        if inc:
            inc["_last_update"] = m["ts"]
        return []

    def on_suspect(self, s):
        if not isinstance(s, dict) or "vehicle_id" not in s or "state" not in s:
            return []
        vid, state, ts = s["vehicle_id"], s["state"], s.get("ts")
        if not isinstance(ts, (int, float)) or isinstance(ts, bool):
            return []
        # matched and suspects are separate topics, so after a restart one topic's backlog can run ahead of the
        # other. A lifecycle event older than the incident timeout would describe a vehicle position that is long
        # gone; acting on it would warn current traffic about a historical threat. Live heartbeats arrive every
        # 5 s, so a real incident still recovers well inside this window.
        if ts < self.now - INCIDENT_TIMEOUT_MS:
            return []
        self.now = max(self.now, ts)
        inc = self.open.get(vid)
        if not inc and state in ("SUSPECTED", "CONFIRMED") and self._incident_id(s) in self.closed:
            return []   # replay of an incident that already closed: never reopen it
        if inc and ts < (inc["t_suspected"] or 0):
            return []   # an event from before this incident began (an older episode, replayed)
        if state == "SUSPECTED" and not inc:
            inc = self._new(s, "SUSPECTED")
            return [self._inc_out(inc)]
        if state == "CONFIRMED":
            if not inc:
                inc = self._new(s, "SUSPECTED")  # recovery from a detector heartbeat after a restart
            inc["_last_update"], inc["sim"] = s["ts"], bool(s.get("sim", inc["sim"]))
            if inc["state"] != "CONFIRMED":
                inc["state"], inc["t_confirmed"] = "CONFIRMED", s["ts"]
                return [self._inc_out(inc)] + self._warn(inc)
            return []
        if state == "CLEARED" and inc:
            return [self._close(inc, "DISMISSED" if inc["state"] == "SUSPECTED" else "RESOLVED",
                                s.get("reason"), s["ts"])]
        return []

    def tick(self):
        outs = []
        for iid in [k for k, t in self.closed.items() if self.now - t > CLOSED_KEEP_MS]:
            del self.closed[iid]
        for vid in [k for k, m in self.latest.items() if self.now - m["ts"] > STALE_MS]:
            del self.latest[vid]
        for inc in list(self.open.values()):
            if self.now - inc["_last_update"] > INCIDENT_TIMEOUT_MS:
                outs.append(self._close(inc, "DISMISSED" if inc["state"] == "SUSPECTED" else "RESOLVED",
                                        "no_data", self.now))
            elif inc["state"] == "CONFIRMED":
                outs += self._warn(inc)
        return outs

    # -- internals --------------------------------------------------------------------------------
    @staticmethod
    def _incident_id(s):
        # id from the first wrong-way ping's timestamp: unique across restarts (a per-process counter restarted at
        # 1 and reused ids), and a heartbeat recovery of the same incident gets the same id back
        return f"INC-{s['vehicle_id']}-{s.get('first_against_ts') or s.get('ts')}"

    def _new(self, s, state):
        inc = {"v": 1, "incident_id": self._incident_id(s), "state": state, "sim": bool(s.get("sim")),
               "kind": "direct", "ww_vehicle_id": s["vehicle_id"], "carriageway": s.get("carriageway"),
               "chainage_m": s.get("chainage_m"), "dir_actual": s.get("dir_actual"),
               "speed_kmph": s.get("speed_kmph"), "path_from_m": None, "path_to_m": None,
               "targets_now": 0, "targets_warned_total": 0, "gantries_now": [], "min_tte_s": None,
               "t_suspected": s.get("first_against_ts") or s.get("ts"),
               "t_confirmed": s["ts"] if state == "CONFIRMED" else None, "t_resolved": None,
               "resolve_reason": None, "t_gen_first": s.get("t_gen_first"),
               "_last_update": s.get("ts", self.now), "_warned": set()}
        self.open[s["vehicle_id"]] = inc
        return inc

    def _close(self, inc, state, reason, ts):
        inc["state"], inc["resolve_reason"], inc["t_resolved"] = state, reason, ts
        self.open.pop(inc["ww_vehicle_id"], None)
        self.closed[inc["incident_id"]] = self.now
        while len(self.closed) > CLOSED_MAX:
            del self.closed[next(iter(self.closed))]
        return self._inc_out(inc)

    def _inc_out(self, inc):
        body = {k: v for k, v in inc.items() if not k.startswith("_")}
        body["t_emit"] = int(self.clock())
        return ("incidents", inc["incident_id"], body)

    def _out(self, _topic, key, value):
        # routing stage: in-cab warnings -> v2x topic, gantry sign messages -> vms topic
        # (Condense v3 offers no Split utility, so routing happens here, inside the pipeline)
        return [("v2x" if value["target_type"] == "vehicle" else "vms", key, value)]

    def _warn(self, inc):
        w = self.latest.get(inc["ww_vehicle_id"])
        if not w or not w.get("carriageway"):
            return []
        # Project along the wrong way for this carriageway (opposite its legal direction), not along the current
        # heading: while the detector's 5 s direction-clear hysteresis runs, a vehicle that has turned around reports
        # dir_actual == dir_legal, and following that would flip the path onto traffic it is now moving away from.
        d = -w["dir_legal"] or inc.get("dir_actual")
        if not d:
            return []
        cw, ch, v_w = w["carriageway"], w["chainage_m"], max(w["speed_kmph"], 0.0)
        # signed speed of W along the threat path: head-on while it travels the wrong way (or its heading is
        # unclear), receding once it is travelling with the flow again
        v_w_path = -v_w if w.get("dir_actual") == w["dir_legal"] else v_w
        emit, outs, targets, min_tte = int(self.clock()), [], 0, None
        base = {"v": 1, "incident_id": inc["incident_id"], "ww_vehicle_id": w["vehicle_id"], "ww_chainage_m": ch,
                "carriageway": cw, "t_gen_ww": w.get("t_gen"), "t_gen_first": inc.get("t_gen_first"),
                "t_emit": emit, "sim": bool(w.get("sim"))}
        for v in self.latest.values():
            if v["vehicle_id"] == w["vehicle_id"] or not v.get("on_road") or v.get("carriageway") != cw:
                continue
            if v.get("wrong_dir") and v["speed_kmph"] >= 5:  # another wrong-way mover, not a victim
                continue                                     # (stopped cars stay in: their heading is noise)
            gap = (v["chainage_m"] - ch) * d
            if not 0 < gap <= PATH_M:
                continue
            closing = (v_w_path + max(v["speed_kmph"], 0.0)) / 3.6
            tte = round(gap / closing, 1) if closing >= 0.5 else None
            sev = severity(tte)
            targets += 1
            min_tte = tte if min_tte is None or (tte is not None and tte < min_tte) else min_tte
            inc["_warned"].add(v["vehicle_id"])
            outs += self._out("warnings", v["vehicle_id"], dict(base, target_type="vehicle", target_id=v["vehicle_id"],
                              severity=sev, gap_m=round(gap), tte_s=tte, target_chainage_m=v["chainage_m"],
                              message=f"WRONG-WAY VEHICLE AHEAD {gap_text(gap)} - KEEP LEFT - SLOW DOWN"))
        gantries = []
        for g in self.road.gantries:
            gap = (g["chainage_m"] - ch) * d
            if g["carriageway"] == cw and 0 < gap <= GANTRY_M:
                gantries.append(g["id"])
                outs += self._out("warnings", g["id"], dict(base, target_type="gantry", target_id=g["id"],
                                  severity="CRITICAL" if gap < 2000 else "WARNING", gap_m=round(gap), tte_s=None,
                                  target_chainage_m=g["chainage_m"],
                                  message=f"WRONG-WAY VEHICLE {gap / 1000:.1f} KM AHEAD - KEEP LEFT"))
        end = min(max(ch + d * PATH_M, 0.0), self.road.length_m)
        inc.update(sim=bool(w.get("sim")), carriageway=cw, chainage_m=ch, dir_actual=d, speed_kmph=w["speed_kmph"],
                   path_from_m=ch, path_to_m=end, targets_now=targets,
                   targets_warned_total=len(inc["_warned"]), gantries_now=gantries, min_tte_s=min_tte)
        return outs + [self._inc_out(inc)]
