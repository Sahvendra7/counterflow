"""M0 spine probe: send one marked ping into Condense and wait for it to come out of a Condense transform.

  python scripts/probe.py                 # POST to cf-ingest on Condense at $CF_HTTP_URL
  python scripts/probe.py --kafka         # produce straight to enma_cf_raw (only to isolate ingest problems)
  python scripts/probe.py --listen-only   # just print what arrives on enma_cf_matched

Exits 0 when the probe ping arrives on enma_cf_matched (proving a transform deployed on Condense processed it).
"""
import argparse
import json
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cf import config, kafka_io  # noqa: E402
from cf.geo import Road  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kafka", action="store_true")
    ap.add_argument("--listen-only", action="store_true")
    ap.add_argument("--timeout", type=int, default=60)
    a = ap.parse_args()

    out_topic = config.TOPICS["matched"]
    consumer = kafka_io.make_consumer([out_topic], "enma_cg_probe", offset="latest")
    deadline = time.time() + 20
    while not consumer.assignment() and time.time() < deadline:
        consumer.poll(timeout_ms=500)
    print(f"[probe] listening on {out_topic} (partitions {sorted(p.partition for p in consumer.assignment())})")

    probe_id = "PROBE-" + uuid.uuid4().hex[:8]
    if not a.listen_only:
        road = Road.load()
        lat, lon = road.point_at(12000, 7.0)
        now = int(time.time() * 1000)
        ping = {"v": 1, "vehicle_id": probe_id, "ts": now, "lat": lat, "lon": lon, "speed_kmph": 80.0,
                "heading_deg": road.bearing_at(12000), "accel_mps2": 0.0, "sim": True, "t_gen": now}
        if a.kafka:
            p = kafka_io.make_producer()
            p.send(config.TOPICS["raw"], key=probe_id, value=ping)
            p.flush()
            print(f"[probe] produced {probe_id} to {config.TOPICS['raw']} (bypassing the HTTP Input)")
        else:
            import httpx
            url = os.environ.get("CF_HTTP_URL") or sys.exit("set CF_HTTP_URL")
            r = httpx.post(url, content=json.dumps(ping), timeout=10,
                           headers={"Content-Type": "application/json", **json.loads(os.getenv("CF_HTTP_HEADERS") or "{}"),
                                    **({"X-CF-Token": os.environ["CF_INGEST_TOKEN"]} if os.getenv("CF_INGEST_TOKEN") else {})})
            print(f"[probe] POST {probe_id} -> HTTP {r.status_code} {r.text[:120]!r}")

    end = time.time() + a.timeout
    while time.time() < end:
        for records in consumer.poll(timeout_ms=500).values():
            for rec in records:
                v = rec.value
                if a.listen_only:
                    print(json.dumps(v)[:300])
                elif isinstance(v, dict) and v.get("vehicle_id") == probe_id:
                    lat_ms = v.get("t_matched", 0) - v.get("t_gen", 0)
                    print(f"[probe] OK: {probe_id} came back from Condense on {out_topic} "
                          f"(via={v.get('via', 'cf-detector')}, gen->transform {lat_ms} ms)")
                    print(json.dumps(v, indent=1))
                    return 0
    print("[probe] TIMEOUT: nothing came back. Check the connector status and transform logs in Condense.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
