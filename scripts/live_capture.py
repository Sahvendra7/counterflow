"""Record one live 180 s scenario cycle from a running console gateway (http://127.0.0.1:8000).

Run the simulator and gateway first. Prints incident transitions and a summary; times are this machine's clock.
  python scripts/live_capture.py > docs/evidence/live-run.txt
"""
import json, time, urllib.request
seen, best, lat, maxveh = {}, {"targets": 0, "gantries": set()}, [], 0
end = time.time() + 200
while time.time() < end:
    s = json.load(urllib.request.urlopen("http://127.0.0.1:8000/api/state", timeout=5))
    st = s["stats"]; maxveh = max(maxveh, len(s["vehicles"]))
    if st["p50_ms"] is not None: lat.append((st["p50_ms"], st["p95_ms"]))
    for i in s["incidents"]:
        k = (i["incident_id"], i["state"])
        if k not in seen:
            seen[k] = i
            print(time.strftime("%H:%M:%S"), i["state"], i["ww_vehicle_id"], "km", round((i["chainage_m"] or 0)/1000, 1),
                  "reason", i.get("resolve_reason"), "first_warn_ms", None if i.get("first_warning_ms") is None else round(i["first_warning_ms"]),
                  "warned_total", i.get("targets_warned_total"), flush=True)
    best["targets"] = max(best["targets"], len(s["targets"])); best["gantries"] |= set(s["gantries"])
    last = st
    time.sleep(2)
print("rates", last["rates"], "dlq", last["dlq_total"], "dismissed_total", last["dismissed_total"], "max vehicles", maxveh)
print("max concurrent targets", best["targets"], "gantries lit", sorted(best["gantries"]))
if not lat:
    print("e2e latency: no samples (no matched records reached the gateway)")
else:
  print("e2e latency p50 range ms", round(min(a for a,_ in lat)), "-", round(max(a for a,_ in lat)), " p95 range", round(min(b for _,b in lat)), "-", round(max(b for _,b in lat)))
