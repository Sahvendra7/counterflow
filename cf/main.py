"""Entry point for the Condense custom transforms. CF_ROLE=detector|threat|passthrough."""
import logging
import os
import time

from . import config, kafka_io
from .geo import Road

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("cf.main")


def main():
    role = os.getenv("CF_ROLE", "detector")
    road = Road.load(os.getenv("CF_ROAD_PATH"))
    T = config.TOPICS
    if role == "ingest":
        from .ingest import serve
        serve()
    elif role == "passthrough":  # M0 spine check: proves a transform runs inside Condense
        def on_msg(_topic, v):
            if isinstance(v, dict):
                v = dict(v, t_matched=int(time.time() * 1000), via="condense-passthrough")
            return [("matched", v.get("vehicle_id") if isinstance(v, dict) else None, v)]
        kafka_io.run_forever([T["raw"]], os.getenv("CF_GROUP", "enma_cg_detector"), on_msg)
    elif role == "detector":
        from .detector import Detector
        det = Detector(road)
        kafka_io.run_forever([T["raw"]], os.getenv("CF_GROUP", "enma_cg_detector"),
                             lambda _t, v: det.process(v))
    elif role == "threat":
        from .threat import ThreatEngine
        eng = ThreatEngine(road)

        def on_msg(topic, v):
            return eng.on_matched(v) if topic == "matched" else eng.on_suspect(v)
        kafka_io.run_forever([T["matched"], T["suspects"]], os.getenv("CF_GROUP", "enma_cg_threat"),
                             on_msg, on_tick=eng.tick, tick_s=1.0)
    else:
        raise SystemExit(f"unknown CF_ROLE {role!r}")


if __name__ == "__main__":
    log.info("starting role=%s topics=%s", os.getenv("CF_ROLE", "detector"), config.TOPICS)
    main()
