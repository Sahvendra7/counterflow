"""Baseline comparison: Counterflow's detector versus two simple wrong-way rules, on IDENTICAL input.

For each seed the simulator's raw pings are generated ONCE and the same list is fed to every method, scored
against the same ground truth (the simulator's scripted wrong-way car; every other vehicle is legal traffic).

  python scripts/baseline_comparison.py                 # seeds 1-10, prints a table
  python scripts/baseline_comparison.py --json out.json # also write raw per-seed results

Methods (baselines live only in this file; production code is untouched):
  counterflow  cf.detector + cf.threat from this repository, run offline (Condense runs cfengine 1.0.2). ALERT = an incident reaches CONFIRMED (that is the moment
               vehicles and gantries are warned). SUSPECTED warns nobody, so it is not an alert.
  baseline_a   single-sample rule on Counterflow's own map matching: ALERT on the first ping that is against the
               flow (on road, carriageway known, heading opposite its legal direction, >= 15 km/h). Same matching,
               no sustained-confirmation window. Isolates what temporal confirmation adds.
  baseline_b   single-sample rule with a loose 50 m road snap and no tight lateral gate: carriageway = side of the
               centreline, heading vs road bearing, >= 15 km/h. Isolates what carriageway-aware matching adds.
Counting: an ALERT EPISODE starts when a vehicle's alert condition turns on and ends when it turns off; a vehicle
can contribute several episodes. Episodes are counted, never individual pings (per-ping counts are reported
separately and labelled). Detection delay = first true episode start - the wrong-way car's first ping.
Simulated traffic only; this says nothing about real-world accuracy.
"""
import argparse
import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cf.detector import MIN_COS, MIN_SPEED_KMPH, Detector  # noqa: E402
from cf.geo import Road  # noqa: E402
from cf.threat import ThreatEngine  # noqa: E402
from sim.simulator import CYCLE_S, WW_AT, Scenario  # noqa: E402

T0 = 1_800_000_000_000
WW_ID, SVC_ID = "SIM-DL3C-0007", "SIM-KA51-SR01"
LOOSE_SNAP_M = 50.0


def generate(road, seed):
    """The single shared input: [(stream_ms, [raw pings])] for one 180 s cycle."""
    sc = Scenario(road, n=120, seed=seed)
    return [(T0 + t * 1000, sc.step(t, T0 + t * 1000)) for t in range(CYCLE_S)], sc.glitch_vid


class Episodes:
    """Turns a per-ping alert condition into alert episodes per vehicle."""

    def __init__(self):
        self.on, self.starts, self.pings = {}, {}, 0

    def update(self, vid, alert, ts):
        if alert:
            self.pings += 1
            if not self.on.get(vid):
                self.starts.setdefault(vid, []).append(ts)
        self.on[vid] = alert


def run_counterflow(road, frames):
    clock = {"t": T0}
    det, eng = Detector(road, lambda: clock["t"]), ThreatEngine(road, lambda: clock["t"])
    starts, confirmed_ids = {}, set()

    def handle(outs):
        for topic, _, v in outs:
            if topic == "incidents" and v["state"] == "CONFIRMED" and v["incident_id"] not in confirmed_ids:
                confirmed_ids.add(v["incident_id"])
                starts.setdefault(v["ww_vehicle_id"], []).append(v["t_confirmed"])

    for now, pings in frames:
        clock["t"] = now
        for raw in pings:
            for topic, _, v in det.process(raw):
                handle(eng.on_matched(v) if topic == "matched" else eng.on_suspect(v) if topic == "suspects" else [])
        handle(eng.tick())
    return starts, None


def run_baseline_a(road, frames):
    clock, ep = {"t": T0}, Episodes()
    det = Detector(road, lambda: clock["t"])   # used only for its per-ping map matching ("against_flow")
    for now, pings in frames:
        clock["t"] = now
        for raw in pings:
            for topic, _, m in det.process(raw):
                if topic == "matched":
                    ep.update(m["vehicle_id"], m["against_flow"], m["ts"])
    return ep.starts, ep.pings


def run_baseline_b(road, frames):
    ep = Episodes()
    for _, pings in frames:
        for raw in pings:
            p = road.project(raw["lat"], raw["lon"])
            on = p.on_segment and abs(p.lateral_m) <= LOOSE_SNAP_M
            legal = 1 if p.lateral_m > 0 else -1          # MYS side +1, BLR side -1
            c = math.cos(math.radians(raw["heading_deg"] - p.bearing_deg))
            actual = (1 if c > 0 else -1) if abs(c) >= MIN_COS else 0
            ep.update(raw["vehicle_id"], bool(on and actual and actual != legal
                                              and raw["speed_kmph"] >= MIN_SPEED_KMPH), raw["ts"])
    return ep.starts, ep.pings


METHODS = {"counterflow": run_counterflow, "baseline_a": run_baseline_a, "baseline_b": run_baseline_b}


def score(starts, pings, glitch_vid):
    ww = [t for t in starts.get(WW_ID, []) if t >= T0 + WW_AT * 1000]
    false = {k: len(v) for k, v in starts.items() if k != WW_ID}
    return {"detected": bool(ww), "delay_s": round((ww[0] - (T0 + WW_AT * 1000)) / 1000, 1) if ww else None,
            "false_alert_episodes": sum(false.values()), "false_alert_vehicles": sorted(false),
            "glitch_false_alerts": false.get(glitch_vid, 0), "service_road_false_alerts": false.get(SVC_ID, 0),
            "true_alert_episodes": len(ww), "alert_pings": pings}


def compare(road, seed):
    frames, glitch_vid = generate(road, seed)
    return {name: score(*fn(road, frames), glitch_vid) for name, fn in METHODS.items()}


def aggregate(results):
    agg = {}
    for name in METHODS:
        rows = [r[name] for r in results.values()]
        delays = [r["delay_s"] for r in rows if r["delay_s"] is not None]
        det = sum(r["detected"] for r in rows)
        agg[name] = {"detected": det, "missed": len(rows) - det, "recall": round(det / len(rows), 3),
                     "false_alert_episodes": sum(r["false_alert_episodes"] for r in rows),
                     "glitch_false_alerts": sum(r["glitch_false_alerts"] for r in rows),
                     "service_road_false_alerts": sum(r["service_road_false_alerts"] for r in rows),
                     "delay_s_min": min(delays) if delays else None, "delay_s_max": max(delays) if delays else None}
    return agg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, nargs="*", default=list(range(1, 11)))
    ap.add_argument("--json")
    a = ap.parse_args()
    road = Road.load()
    results = {s: compare(road, s) for s in a.seeds}
    agg = aggregate(results)
    print("seed | method | detected | delay_s | false_alert_episodes | glitch | service_road | alert_pings")
    for s, r in results.items():
        for name, m in r.items():
            print(f"{s} | {name} | {m['detected']} | {m['delay_s']} | {m['false_alert_episodes']} | "
                  f"{m['glitch_false_alerts']} | {m['service_road_false_alerts']} | {m['alert_pings']}")
    print("\nmethod | detected | missed | recall | false alert episodes | GNSS-glitch false alerts | "
          "service-road false alerts | detection delay s")
    for name, g in agg.items():
        print(f"{name} | {g['detected']}/{len(results)} | {g['missed']} | {g['recall']} | {g['false_alert_episodes']} | "
              f"{g['glitch_false_alerts']} | {g['service_road_false_alerts']} | {g['delay_s_min']}-{g['delay_s_max']}")
    if a.json:
        with open(a.json, "w") as f:
            json.dump({"seeds": a.seeds, "per_seed": results, "aggregate": agg}, f, indent=1)


if __name__ == "__main__":
    main()
