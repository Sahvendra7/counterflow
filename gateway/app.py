"""Counterflow console gateway: an EXTERNAL, READ-ONLY consumer of Condense output topics.

It decides nothing about who is at risk. Wrong-way detection, confirmation, threat paths and warning routing
all run in the Condense pipeline (cf-ingest, cf-detector, cf-threat). This service only reads:
  enma_cf_matched (positions + flags), enma_cf_incidents, enma_cf_v2x_out, enma_cf_vms_out, enma_cf_dlq
and pushes a 2 Hz snapshot to the browser over Server-Sent Events.

  uvicorn gateway.app:app --port 8000     (from the repo root, with .env loaded)
"""
import asyncio
import collections
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path

from fastapi import FastAPI, Request
from kafka import KafkaConsumer, TopicPartition
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from cf import config, kafka_io  # noqa: E402
from cf.geo import Road  # noqa: E402

log = logging.getLogger("gateway")
STATIC = Path(__file__).parent / "static"
ROAD = Road.load()
WARN_TOPICS = [config.TOPICS[k] for k in os.getenv("GATEWAY_WARN_TOPICS", "v2x,vms").split(",")]


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.vehicles = {}                       # vid -> compact matched
        self.incidents = collections.OrderedDict()
        self.warnings = {}                       # target_id -> (recv_ms, msg)
        self.log = collections.deque(maxlen=40)
        self.counts = collections.defaultdict(collections.deque)   # topic key -> recv times (for msg/s)
        self.lat = collections.deque(maxlen=400)  # receive time here - t_gen (ms); see ingest()
        self.first_warn = {}                     # incident_id -> ms from first wrong-way ping to first warning
        self.dismissed = set()                   # suspicions Condense dismissed (decoys, glitches)
        self.dlq_total = 0
        self.connected = False
        self.last_msg = 0

    def ingest(self, key, v, now):
        self.last_msg = now
        q = self.counts[key]
        q.append(now)
        while q and now - q[0] > 5000:
            q.popleft()
        if not isinstance(v, dict):
            return
        if key == "matched":
            # Latency uses this machine's clock at both ends: the simulator stamps t_gen on the same host the
            # gateway runs on, so the figure is sim -> internet -> Condense -> Kafka -> here, with no clock skew.
            self.vehicles[v.get("vehicle_id")] = dict(v, _recv=now)
            if isinstance(v.get("t_gen"), (int, float)):
                self.lat.append(now - v["t_gen"])
        elif key == "incidents":
            iid = v.get("incident_id")
            prev = self.incidents.get(iid)
            if not prev or prev.get("state") != v.get("state"):
                self.log.appendleft({"t": v.get("t_emit", now), "incident_id": iid, "state": v.get("state"),
                                     "vehicle": v.get("ww_vehicle_id"), "reason": v.get("resolve_reason"),
                                     "chainage_m": v.get("chainage_m")})
            if v.get("state") == "DISMISSED":
                self.dismissed.add(iid)
            self.incidents[iid] = v
            self.incidents.move_to_end(iid)
            while len(self.incidents) > 20:
                self.incidents.popitem(last=False)
        elif key in ("v2x", "vms", "warnings"):
            self.warnings[v.get("target_id")] = (now, v)
            iid = v.get("incident_id")
            if iid and iid not in self.first_warn and isinstance(v.get("t_gen_first"), (int, float)):
                self.first_warn[iid] = now - v["t_gen_first"]  # same-clock, as above
        elif key == "dlq":
            self.dlq_total += 1

    def snapshot(self):
        now = time.time() * 1000
        with self.lock:
            for q in self.counts.values():  # rates must fall to 0 when a topic goes quiet
                while q and now - q[0] > 5000:
                    q.popleft()
            for vid in [k for k, m in self.vehicles.items() if now - m["_recv"] > 10000]:
                del self.vehicles[vid]
            for tid in [k for k, (t, _) in self.warnings.items() if now - t > 3000]:
                del self.warnings[tid]
            open_inc = {i["ww_vehicle_id"]: i for i in self.incidents.values()
                        if i.get("state") in ("SUSPECTED", "CONFIRMED")}
            warn_v = {tid: w for tid, (_, w) in self.warnings.items() if w.get("target_type") == "vehicle"}
            warn_g = {tid: w for tid, (_, w) in self.warnings.items() if w.get("target_type") == "gantry"}
            vehicles = []
            for vid, m in self.vehicles.items():
                if vid in open_inc:
                    flag = "ww" if open_inc[vid]["state"] == "CONFIRMED" else "suspect"
                elif vid in warn_v:
                    flag = warn_v[vid].get("severity", "ADVISORY").lower()
                elif not m.get("on_road"):
                    flag = "off"
                else:
                    flag = "ok"
                vehicles.append([vid, m.get("lat"), m.get("lon"), round(m.get("speed_kmph") or 0),
                                 m.get("carriageway"), flag])
            lat = sorted(self.lat)
            pct = (lambda p: lat[min(len(lat) - 1, int(p * len(lat)))] if lat else None)
            return {
                "t": int(now), "connected": self.connected,
                "stream_age_ms": int(now - self.last_msg) if self.last_msg else None,
                "vehicles": vehicles,
                "incidents": [dict(i, first_warning_ms=self.first_warn.get(i["incident_id"]))
                              for i in reversed(self.incidents.values())][:8],
                "targets": sorted(warn_v.values(), key=lambda w: (w.get("tte_s") is None, w.get("tte_s") or 0))[:14],
                "gantries": {k: {"message": w["message"], "severity": w["severity"], "gap_m": w["gap_m"]}
                             for k, w in warn_g.items()},
                "log": list(self.log)[:14],
                "stats": {"rates": {k: round(len(q) / 5, 1) for k, q in self.counts.items()},
                          "dlq_total": self.dlq_total, "p50_ms": pct(0.5), "p95_ms": pct(0.95),
                          "dismissed_total": len(self.dismissed),
                          "offroad_now": sum(1 for v in vehicles if v[5] == "off")},
            }


S = State()


def consume_forever():
    keys = ["matched", "incidents", "dlq"]
    topics = [config.TOPICS[k] for k in keys] + WARN_TOPICS
    backoff = 1
    while True:
        try:
            # No consumer group: a viewer must see every partition, and two viewers (say, a judge's copy and
            # ours) in one group would each get half the vehicles. Read-only, from the live end.
            c = KafkaConsumer(value_deserializer=kafka_io._decode, **config.kafka_kwargs())
            tps = [TopicPartition(t, p) for t in topics for p in (c.partitions_for_topic(t) or ())]
            missing = {t for t in topics} - {tp.topic for tp in tps}
            if missing:
                raise RuntimeError(f"topics not found: {sorted(missing)}")
            c.assign(tps)
            c.seek_to_end()
            S.connected, backoff = True, 1
            log.info("gateway consuming %s", topics)
            while True:
                for records in c.poll(timeout_ms=250, max_records=1000).values():
                    now = time.time() * 1000
                    with S.lock:
                        for r in records:
                            S.ingest(config.TOPIC_KEYS.get(r.topic, r.topic), r.value, now)
        except Exception:
            S.connected = False
            log.exception("gateway consumer failed; retrying in %ss", backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 15)


app = FastAPI(title="Counterflow console (read-only)")
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.on_event("startup")
def _start():
    if os.getenv("GATEWAY_NO_KAFKA") != "1":
        threading.Thread(target=consume_forever, daemon=True).start()


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/healthz")
def healthz():
    return {"connected": S.connected, "vehicles": len(S.vehicles)}


@app.get("/api/road")
def road():
    step = 100.0
    chs = [i * step for i in range(int(ROAD.length_m // step) + 1)] + [ROAD.length_m]
    cw = {name: [[round(ROAD.point_at(c, sign * 7.5)[1], 7), round(ROAD.point_at(c, sign * 7.5)[0], 7)] for c in chs]
          for name, sign in (("MYS", 1), ("BLR", -1))}
    gantries = [dict(g, lonlat=[ROAD.point_at(g["chainage_m"], 16 if g["carriageway"] == "MYS" else -16)[1],
                                ROAD.point_at(g["chainage_m"], 16 if g["carriageway"] == "MYS" else -16)[0]])
                for g in ROAD.gantries]
    return JSONResponse({"name": ROAD.meta["name"], "attribution": ROAD.meta["attribution"],
                         "length_m": ROAD.length_m, "chainages": chs, "carriageways": cw, "gantries": gantries})


@app.get("/api/state")
def state():
    return S.snapshot()


@app.get("/events")
async def events(request: Request):
    async def gen():
        while not await request.is_disconnected():
            yield f"data: {json.dumps(S.snapshot(), separators=(',', ':'))}\n\n"
            await asyncio.sleep(0.5)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
