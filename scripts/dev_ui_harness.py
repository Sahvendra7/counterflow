"""DEV ONLY - NOT THE DEMO PATH. Lets you work on the console UI without Kafka or Condense.

Runs the simulator + detector + threat logic in-process and feeds the gateway's display state directly.
The real system runs detector and threat inside Condense; the demo uses gateway/app.py against Condense topics.

  python scripts/dev_ui_harness.py                    # live scripted scenario  ->  http://127.0.0.1:8000
  python scripts/dev_ui_harness.py --state confirmed  # hold one UI state (for design work and screenshots)

States (deterministic, seed 7): idle, suspected, confirmed, resolved, stale (output stops), disconnected
(gateway reports no Kafka), waiting (connected, no output yet). Held states replay the last second of output,
so vehicles stay on the map; latency in held states is a fixed fixture value, not a measurement.
"""
import argparse
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ["GATEWAY_NO_KAFKA"] = "1"

import uvicorn  # noqa: E402

from cf.detector import Detector  # noqa: E402
from cf.geo import Road  # noqa: E402
from cf.threat import ThreatEngine  # noqa: E402
from gateway import app as gw  # noqa: E402
from sim.simulator import Scenario  # noqa: E402

HOLD_AT = {"idle": 40, "suspected": 52, "confirmed": 66, "resolved": 128, "stale": 66}
FIXTURE_LATENCY_MS = 180   # held states only: stands in for the transport delay (live p50 measured 150-350 ms)


def step(det, eng, sc, t, clock):
    outs = []
    for raw in sc.step(t, int(clock["t"])):
        for topic, _, v in det.process(raw):
            outs.append((topic, v))
            outs += [(tt, vv) for tt, _, vv in (eng.on_matched(v) if topic == "matched" else
                                                eng.on_suspect(v) if topic == "suspects" else [])]
    return outs + [(tt, vv) for tt, _, vv in eng.tick()]


def ingest(outs, now):
    with gw.S.lock:
        for topic, v in outs:
            gw.S.ingest(topic, v, now)


def feed(start, state):
    road, clock = Road.load(), {"t": time.time() * 1000}
    det, eng, sc = Detector(road, lambda: clock["t"]), ThreatEngine(road, lambda: clock["t"]), Scenario(road)
    if state == "waiting":
        gw.S.connected = True
        return
    if state == "disconnected":
        gw.S.connected = False
        return
    gw.S.connected = True
    hold = HOLD_AT.get(state)
    if hold is not None:
        base = time.time() * 1000 - hold * 1000   # fast-forward to the held moment, as if it ran in real time
        last = []
        for t in range(hold + 1):
            clock["t"] = base + t * 1000
            last = step(det, eng, sc, t, clock)
            ingest(last, clock["t"] + FIXTURE_LATENCY_MS)
        if state == "stale":
            return
        keep = [(tp, v) for tp, v in last if tp in ("matched", "v2x", "vms")]
        while True:   # replay the held second so the picture stays live
            time.sleep(1)
            now = time.time() * 1000
            ingest([(tp, dict(v, t_gen=now - FIXTURE_LATENCY_MS) if tp == "matched" else v) for tp, v in keep], now)
            with gw.S.lock:   # synthetic: keep a held incident "just received" so the console does not age it out
                for inc in gw.S.incidents.values():
                    inc["t_recv"] = now
    t = start
    while True:
        clock["t"] = time.time() * 1000
        ingest(step(det, eng, sc, t, clock), time.time() * 1000)
        t += 1
        time.sleep(1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", choices=["live", "idle", "suspected", "confirmed", "resolved", "stale",
                                        "disconnected", "waiting"], default="live")
    ap.add_argument("--port", type=int, default=int(os.getenv("PORT", "8000")))
    a = ap.parse_args()
    threading.Thread(target=feed, args=(int(os.getenv("START", "40")), a.state), daemon=True).start()
    uvicorn.run(gw.app, host="127.0.0.1", port=a.port, log_level="warning")
