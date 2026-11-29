"""Synthetic expressway traffic for Counterflow. ALL DATA IS SIMULATED (every record carries "sim": true).

Scripted 180 s demo timeline (repeats with --loop):
  t=20 s  GNSS glitch: one normal car reports a reversed heading for 2 samples  -> must NOT be confirmed
  t=35 s  a car on the parallel service road (32 m off) drives "against" the expressway -> ignored
  t=50 s  wrong-way car enters the MYS carriageway via the km 15.5 off-ramp heading towards Bengaluru
  t=110 s it brakes to a stop on the left edge; t=140 s it is removed (towed)
Oncoming drivers that get within 400 m of it move to the left edge and slow down (ground-truth reaction).

Usage:
  python -m sim.simulator --sink http --url "$CF_HTTP_URL"     # cf-ingest, our HTTPS input app on Condense (normal path)
  python -m sim.simulator --sink kafka                          # straight to enma_cf_raw (fallback only)
  python -m sim.simulator --sink stdout --duration 10
"""
import argparse
import json
import math
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cf.geo import Road  # noqa: E402

CYCLE_S = 180
GLITCH_AT, SERVICE_AT, WW_AT, WW_STOP_AT, WW_GONE_AT = 20, 35, 50, 110, 140


@dataclass
class Car:
    vid: str
    dir: int            # direction of travel: +1 towards Mysuru, -1 towards Bengaluru
    ch: float
    lane: float         # signed lateral offset (m); +ve = MYS carriageway
    v: float            # km/h
    v_cruise: float
    kind: str = "car"
    lane_target: float = None


class Scenario:
    def __init__(self, road, n=120, seed=7, ww=True):
        self.road, self.rng, self.ww_enabled = road, random.Random(seed), ww
        L = road.length_m
        self.cars = []
        for i in range(n):
            d = 1 if i % 2 == 0 else -1
            v = self.rng.uniform(62, 98)
            kind = "truck" if i % 5 == 0 else "car"
            if kind == "truck":
                v = self.rng.uniform(55, 72)
            lane = d * (self.rng.choice([4.5, 8.0, 11.0]) if kind == "car" else 11.0)
            self.cars.append(Car(f"SIM-{'KA' if i % 3 else 'MH'}{(i * 37) % 90 + 10:02d}-{1000 + i * 17:04d}",
                                 d, self.rng.uniform(0, L), lane, v, v, kind))
        self.ww = self.svc = None
        self.glitch_vid = self.cars[7].vid

    def _reset_cycle(self):
        self.ww = self.svc = None

    def step(self, t_s, now_ms):
        """Advance 1 s and return the raw pings for this second."""
        rng, road, L = self.rng, self.road, self.road.length_m
        c = t_s % CYCLE_S
        if c == 0:
            self._reset_cycle()
        if self.ww_enabled and c == WW_AT:
            ramp = road.ramps[0]["chainage_m"] if road.ramps else 0.62 * L
            self.ww = Car("SIM-DL3C-0007", -1, ramp, 6.5, 70.0, 70.0, "wrong-way")
        if self.ww and c >= WW_GONE_AT:
            self.ww = None
        if c == SERVICE_AT:
            self.svc = Car("SIM-KA51-SR01", -1, 0.7 * L, 32.0, 40.0, 40.0, "service-road")
        if self.svc and c >= SERVICE_AT + 60:
            self.svc = None

        out = []
        for car in self.cars:
            target_v = car.v_cruise
            if self.ww:
                gap = (car.ch - self.ww.ch) * self.ww.dir
                same_cw = (car.lane > 0) == (self.ww.lane > 0) and car.dir != self.ww.dir
                if same_cw and 0 < gap < 400:   # drivers who can see it: keep left, slow down
                    car.lane_target, target_v = car.dir * 11.5, car.v_cruise * 0.5
            if car.lane_target is not None:
                step = max(-2.6, min(2.6, car.lane_target - car.lane))
                car.lane += step
                if abs(car.lane_target - car.lane) < 0.1 and not self.ww:
                    car.lane_target = None
            accel = max(-6.0, min(2.0, (target_v - car.v) / 3.6))
            car.v = max(0.0, car.v + accel * 3.6)
            car.ch += car.dir * car.v / 3.6
            if car.ch > L:
                car.ch = 0.0
            elif car.ch < 0:
                car.ch = L
            heading = road.bearing_at(car.ch) + (0 if car.dir > 0 else 180)
            if car.vid == self.glitch_vid and c in (GLITCH_AT, GLITCH_AT + 1):
                heading += 180          # bad GNSS heading for two samples
            out.append(self._ping(car, heading, accel, now_ms))

        for special in (self.ww, self.svc):
            if not special:
                continue
            if special is self.ww and c >= WW_STOP_AT:
                special.v = max(0.0, special.v - 15.0)
                special.lane = min(special.lane + 1.0, 12.5)
            special.ch = min(max(special.ch + special.dir * special.v / 3.6, 0.0), L)
            heading = road.bearing_at(special.ch) + (0 if special.dir > 0 else 180)
            out.append(self._ping(special, heading, 0.0, now_ms))
        return out

    def _ping(self, car, heading, accel, now_ms):
        rng = self.rng
        lat, lon = self.road.point_at(car.ch + rng.gauss(0, 2.5), car.lane + rng.gauss(0, 1.2))
        return {"v": 1, "vehicle_id": car.vid, "ts": now_ms, "lat": round(lat, 7), "lon": round(lon, 7),
                "speed_kmph": round(car.v + rng.gauss(0, 0.8), 1) if car.v > 1 else 0.0,
                "heading_deg": round((heading + rng.gauss(0, 3)) % 360, 1), "accel_mps2": round(accel, 2),
                "vehicle_kind": car.kind, "sim": True, "t_gen": now_ms}


class HttpSink:
    def __init__(self, url, headers, batch):
        import httpx
        self.url, self.batch = url, batch
        self.client = httpx.Client(headers={"Content-Type": "application/json", **headers}, timeout=5.0,
                                   limits=httpx.Limits(max_connections=32, max_keepalive_connections=32))
        self.pool = ThreadPoolExecutor(16)
        self.errors = 0
        self._lock = threading.Lock()   # _post runs on 16 pool threads

    def _error(self, msg):
        with self._lock:
            self.errors += 1
            n = self.errors
        if n % 50 == 1:
            print(msg, file=sys.stderr)

    def _post(self, body):
        try:
            r = self.client.post(self.url, content=json.dumps(body))
            if r.status_code >= 300:
                self._error(f"[sim] HTTP {r.status_code}: {r.text[:200]}")
        except Exception as e:  # keep simulating through blips
            self._error(f"[sim] HTTP error: {e}")

    def send(self, pings):
        if self.batch:
            self.pool.submit(self._post, pings)
        else:
            for p in pings:
                self.pool.submit(self._post, p)


class KafkaSink:
    def __init__(self):
        from cf import config, kafka_io
        self.p, self.topic = kafka_io.make_producer(), config.TOPICS["raw"]

    def send(self, pings):
        for p in pings:
            self.p.send(self.topic, key=p["vehicle_id"], value=p)
        self.p.flush()


class StdoutSink:
    def send(self, pings):
        for p in pings:
            print(json.dumps(p))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", choices=["http", "kafka", "stdout"], default="http")
    ap.add_argument("--url", default=os.getenv("CF_HTTP_URL"))
    ap.add_argument("--vehicles", type=int, default=120)
    ap.add_argument("--duration", type=int, default=0, help="seconds; 0 = forever (loops the 180 s timeline)")
    ap.add_argument("--start", type=int, default=0, help="start offset into the timeline (e.g. 40 to skip ahead)")
    ap.add_argument("--calm", action="store_true", help="no wrong-way vehicle")
    ap.add_argument("--no-batch", action="store_true", help="POST one object per ping instead of one JSON array per second")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    if a.sink == "http":
        if not a.url:
            sys.exit("set --url or CF_HTTP_URL to the cf-ingest HTTPS endpoint on Condense")
        headers = json.loads(os.getenv("CF_HTTP_HEADERS") or "{}")
        if os.getenv("CF_INGEST_TOKEN"):
            headers.setdefault("X-CF-Token", os.environ["CF_INGEST_TOKEN"])
        sink = HttpSink(a.url, headers, not a.no_batch)
    elif a.sink == "kafka":
        sink = KafkaSink()
    else:
        sink = StdoutSink()
    sc = Scenario(Road.load(), n=a.vehicles, seed=a.seed, ww=not a.calm)
    for t in range(a.start):  # fast-forward without sending
        sc.step(t, int(time.time() * 1000))
    t, t0 = a.start, time.monotonic()
    while not a.duration or t < a.start + a.duration:
        pings = sc.step(t, int(time.time() * 1000))
        sink.send(pings)
        c = t % CYCLE_S
        if a.sink != "stdout" and c in (0, GLITCH_AT, SERVICE_AT, WW_AT, WW_STOP_AT, WW_GONE_AT):
            print(f"[sim] t={c:3d}s  {len(pings)} pings  " + {0: "cycle start", GLITCH_AT: "GNSS glitch decoy",
                  SERVICE_AT: "service-road decoy", WW_AT: "WRONG-WAY VEHICLE ENTERS", WW_STOP_AT: "wrong-way stops",
                  WW_GONE_AT: "wrong-way removed"}[c], file=sys.stderr)
        t += 1
        time.sleep(max(0.0, t0 + (t - a.start) - time.monotonic()))


if __name__ == "__main__":
    main()
