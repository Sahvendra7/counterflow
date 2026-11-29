"""Road model: project GPS points onto a directional expressway centreline.

Conventions: chainage increases towards Mysuru ("MYS", +1). Lateral offset is positive to the LEFT of the +1
direction. India drives on the left, so lateral > 0 is the MYS carriageway and lateral < 0 is the BLR carriageway.
Uses a local equirectangular projection, accurate to well under 1 m over a 25 km segment.
"""
import json
import math
from dataclasses import dataclass
from pathlib import Path

R = 6371000.0
DEFAULT_ROAD = Path(__file__).resolve().parent.parent / "road" / "segment.json"


@dataclass(frozen=True)
class Proj:
    chainage_m: float
    lateral_m: float
    bearing_deg: float
    on_segment: bool


class Road:
    def __init__(self, seg: dict):
        self.meta = seg
        self.lonlat = seg["centreline_lonlat"]
        mid = self.lonlat[len(self.lonlat) // 2]
        self.lon0, self.lat0 = mid
        self.kx = math.cos(math.radians(self.lat0)) * R * math.pi / 180
        self.ky = R * math.pi / 180
        self.xy = [self._to_xy(lat, lon) for lon, lat in self.lonlat]
        self.cum = [0.0]
        for a, b in zip(self.xy, self.xy[1:]):
            self.cum.append(self.cum[-1] + math.dist(a, b))
        self.length_m = self.cum[-1]
        self.gantries = seg.get("gantries", [])
        self.ramps = seg.get("ramps", [])

    @classmethod
    def load(cls, path=None) -> "Road":
        return cls(json.loads(Path(path or DEFAULT_ROAD).read_text()))

    def _to_xy(self, lat, lon):
        return ((lon - self.lon0) * self.kx, (lat - self.lat0) * self.ky)

    def _to_latlon(self, x, y):
        return (self.lat0 + y / self.ky, self.lon0 + x / self.kx)

    def project(self, lat: float, lon: float) -> Proj:
        px, py = self._to_xy(lat, lon)
        best = None
        n = len(self.xy) - 1
        for i in range(n):
            (ax, ay), (bx, by) = self.xy[i], self.xy[i + 1]
            dx, dy = bx - ax, by - ay
            L2 = dx * dx + dy * dy or 1e-9
            t = ((px - ax) * dx + (py - ay) * dy) / L2
            # allow extrapolation only past the two ends so we can tell "off segment"
            tc = t if (i == 0 and t < 0) or (i == n - 1 and t > 1) else min(1.0, max(0.0, t))
            qx, qy = ax + tc * dx, ay + tc * dy
            d2 = (px - qx) ** 2 + (py - qy) ** 2
            if best is None or d2 < best[0]:
                best = (d2, i, tc, dx, dy, qx, qy)
        d2, i, tc, dx, dy, qx, qy = best
        seglen = math.sqrt(dx * dx + dy * dy) or 1e-9
        cross = dx * (py - qy) - dy * (px - qx)
        lateral = math.copysign(math.sqrt(d2), cross) if d2 > 1e-12 else 0.0
        chainage = self.cum[i] + tc * seglen
        bearing = math.degrees(math.atan2(dx, dy)) % 360
        return Proj(chainage, lateral, bearing, -5.0 <= chainage <= self.length_m + 5.0)

    def _seg_at(self, chainage_m):
        c = min(max(chainage_m, 0.0), self.length_m)
        lo, hi = 0, len(self.cum) - 1
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if self.cum[mid] <= c:
                lo = mid
            else:
                hi = mid
        return lo, c

    def bearing_at(self, chainage_m: float) -> float:
        i, _ = self._seg_at(chainage_m)
        (ax, ay), (bx, by) = self.xy[i], self.xy[i + 1]
        return math.degrees(math.atan2(bx - ax, by - ay)) % 360

    def point_at(self, chainage_m: float, lateral_m: float = 0.0) -> tuple:
        i, c = self._seg_at(chainage_m)
        (ax, ay), (bx, by) = self.xy[i], self.xy[i + 1]
        seglen = math.dist((ax, ay), (bx, by)) or 1e-9
        f = (c - self.cum[i]) / seglen
        ux, uy = (bx - ax) / seglen, (by - ay) / seglen
        x = ax + f * (bx - ax) - uy * lateral_m
        y = ay + f * (by - ay) + ux * lateral_m
        return self._to_latlon(x, y)
