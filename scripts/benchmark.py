"""Offline benchmark: runs the SAME cf.detector and cf.threat code as the Condense apps, in one process, on the
scripted simulator scenario, and scores it against the simulator's ground truth. No Kafka, no network.

  python scripts/benchmark.py              # seeds 1-10, one 180 s cycle each
  python scripts/benchmark.py --seeds 7    # just the demo seed

Measured per seed (all times are stream time, i.e. simulator timestamps, so there is no clock skew):
  confirm_s       wrong-way car's first ping -> CONFIRMED (by design >= 5 s)
  false_confirms  incidents CONFIRMED for any vehicle other than the scripted wrong-way car
  glitch          what happened to the GNSS-glitch decoy (expected: DISMISSED)
  service_road    whether the service-road decoy raised any incident (expected: none)
  target precision / recall: each second while confirmed, the vehicles warned versus the vehicles that were
                  truly oncoming on that carriageway within 3 km ahead (from the simulator's true positions)
This is simulated traffic only; it says nothing about real-world accuracy.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cf.detector import Detector  # noqa: E402
from cf.geo import Road  # noqa: E402
from cf.threat import PATH_M, ThreatEngine  # noqa: E402
from sim.simulator import CYCLE_S, WW_AT, Scenario  # noqa: E402

T0 = 1_800_000_000_000
WW_ID, SVC_ID = "SIM-DL3C-0007", "SIM-KA51-SR01"


def run_seed(road, seed):
    clock = {"t": T0}
    det = Detector(road, lambda: clock["t"])
    eng = ThreatEngine(road, lambda: clock["t"])
    sc = Scenario(road, n=120, seed=seed)
    incidents, tp, fp, fn = {}, 0, 0, 0

    def handle(outs, warned):
        for topic, _, v in outs:
            if topic == "incidents":
                incidents.setdefault(v["ww_vehicle_id"], []).append(v)
            elif topic == "v2x":
                warned.add(v["target_id"])

    for t in range(CYCLE_S):
        clock["t"] = T0 + t * 1000
        warned = set()
        for raw in sc.step(t, clock["t"]):
            for topic, _, v in det.process(raw):
                handle(eng.on_matched(v) if topic == "matched" else eng.on_suspect(v) if topic == "suspects" else [],
                       warned)
        handle(eng.tick(), warned)
        ww = sc.ww
        if ww and any(i["state"] == "CONFIRMED" for i in incidents.get(WW_ID, [])) and WW_ID in eng.open:
            truth = {c.vid for c in sc.cars
                     if (c.lane > 0) == (ww.lane > 0) and c.dir != ww.dir and 0 < (c.ch - ww.ch) * ww.dir <= PATH_M}
            tp, fp, fn = tp + len(warned & truth), fp + len(warned - truth), fn + len(truth - warned)

    ww_inc = incidents.get(WW_ID, [])
    conf = next((i for i in ww_inc if i["state"] == "CONFIRMED"), None)
    return {
        "seed": seed,
        "confirm_s": round((conf["t_confirmed"] - (T0 + WW_AT * 1000)) / 1000, 1) if conf else None,
        "resolved": ww_inc[-1]["state"] == "RESOLVED" if ww_inc else False,
        "false_confirms": sum(1 for k, v in incidents.items() if k != WW_ID and any(i["state"] == "CONFIRMED" for i in v)),
        "glitch": incidents.get(sc.glitch_vid, [{"state": "none"}])[-1]["state"],
        "service_road": incidents.get(SVC_ID, [{"state": "none"}])[-1]["state"],
        "precision": round(tp / (tp + fp), 3) if tp + fp else None,
        "recall": round(tp / (tp + fn), 3) if tp + fn else None,
        "warned_total": max((i["targets_warned_total"] for i in ww_inc), default=0),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, nargs="*", default=list(range(1, 11)))
    rows = [run_seed(Road.load(), s) for s in ap.parse_args().seeds]
    cols = list(rows[0])
    print(" | ".join(cols))
    for r in rows:
        print(" | ".join(str(r[c]) for c in cols))
    p = [r["precision"] for r in rows if r["precision"] is not None]
    rc = [r["recall"] for r in rows if r["recall"] is not None]
    print(f"\nseeds={len(rows)}  detected={sum(r['confirm_s'] is not None for r in rows)}/{len(rows)}  "
          f"false_confirms={sum(r['false_confirms'] for r in rows)}  "
          f"glitch_dismissed={sum(r['glitch'] == 'DISMISSED' for r in rows)}/{len(rows)}  "
          f"service_road_ignored={sum(r['service_road'] == 'none' for r in rows)}/{len(rows)}  "
          f"target_precision={min(p):.3f}-{max(p):.3f}  target_recall={min(rc):.3f}-{max(rc):.3f}")


if __name__ == "__main__":
    main()
