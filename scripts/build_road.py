"""Build road/segment.json: a 25 km slice of the Bengaluru-Mysuru Expressway (NH-275).

Geometry is from an OSRM route over OpenStreetMap data (c) OpenStreetMap contributors, ODbL.
Usage: python scripts/build_road.py [osrm_route.json]   (fetches from the OSRM demo server if no file given)
"""
import json
import math
import sys
import urllib.request
from pathlib import Path

OSRM = ("https://router.project-osrm.org/route/v1/driving/77.4900,12.9000;76.6500,12.3300"
        "?overview=full&steps=true&geometries=geojson")
START_M, LENGTH_M, STEP_M = 8000.0, 25000.0, 50.0
R = 6371000.0


def hav(a, b):
    (lon1, lat1), (lon2, lat2) = a, b
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


def resample(coords, start, length, step):
    out, acc, i = [], 0.0, 0
    targets = [start + k * step for k in range(int(length / step) + 1)]
    for t in targets:
        while i < len(coords) - 1 and acc + hav(coords[i], coords[i + 1]) < t:
            acc += hav(coords[i], coords[i + 1])
            i += 1
        if i >= len(coords) - 1:
            break
        seg = hav(coords[i], coords[i + 1]) or 1e-9
        f = (t - acc) / seg
        a, b = coords[i], coords[i + 1]
        out.append([round(a[0] + f * (b[0] - a[0]), 7), round(a[1] + f * (b[1] - a[1]), 7)])
    return out


def main():
    if len(sys.argv) > 1:
        with open(sys.argv[1]) as f:
            src = json.load(f)
    else:
        src = json.load(urllib.request.urlopen(OSRM, timeout=30))
    steps = src["routes"][0]["legs"][0]["steps"]
    expressway = max((s for s in steps if "Expressway" in (s.get("name") or "")), key=lambda s: s["distance"])
    line = resample(expressway["geometry"]["coordinates"], START_M, LENGTH_M, STEP_M)
    gantries = []
    for km in (2.5, 7.5, 12.5, 17.5, 22.5):
        gantries.append({"id": f"G-MYS-{km:04.1f}", "chainage_m": km * 1000 - 300, "carriageway": "MYS"})
        gantries.append({"id": f"G-BLR-{km:04.1f}", "chainage_m": km * 1000 + 300, "carriageway": "BLR"})
    seg = {
        "name": "NH-275 Bengaluru-Mysuru Expressway (km 8-33 of route, Bidadi-Ramanagara stretch)",
        "attribution": "Road geometry (c) OpenStreetMap contributors, ODbL; routed via OSRM",
        "direction_plus": "MYS",
        "direction_minus": "BLR",
        "centreline_lonlat": line,
        "gantries": gantries,
        "ramps": [{"id": "EXIT-14", "chainage_m": 15500, "carriageway": "MYS", "kind": "off-ramp"}],
    }
    out = Path(__file__).resolve().parent.parent / "road" / "segment.json"
    out.write_text(json.dumps(seg, indent=1))
    print(f"wrote {out} with {len(line)} points")


if __name__ == "__main__":
    main()
