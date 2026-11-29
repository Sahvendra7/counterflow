"""DEV ONLY - NOT THE DEMO PATH. Lets you work on the console UI without Kafka or Condense.

Runs the simulator + detector + threat logic in-process and feeds the gateway's display state directly.
The real system runs detector and threat inside Condense; the demo uses gateway/app.py against Condense topics.
  python scripts/dev_ui_harness.py   ->  http://127.0.0.1:8000
"""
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


def feed(start):
    road = Road.load()
    det, eng, sc = Detector(road), ThreatEngine(road), Scenario(road)
    gw.S.connected = True
    t = start
    while True:
        now = time.time() * 1000
        outs = []
        for raw in sc.step(t, int(now)):
            for topic, k, v in det.process(raw):
                outs.append((topic, v))
                outs += [(tt, vv) for tt, _, vv in (eng.on_matched(v) if topic == "matched" else
                                                    eng.on_suspect(v) if topic == "suspects" else [])]
        outs += [(tt, vv) for tt, _, vv in eng.tick()]
        with gw.S.lock:
            for topic, v in outs:
                gw.S.ingest(topic, v, time.time() * 1000)
        t += 1
        time.sleep(1)


if __name__ == "__main__":
    threading.Thread(target=feed, args=(int(os.getenv("START", "40")),), daemon=True).start()
    uvicorn.run(gw.app, host="127.0.0.1", port=int(os.getenv("PORT", "8000")), log_level="warning")
