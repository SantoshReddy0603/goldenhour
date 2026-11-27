import math

R = 6371000.0
_B32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def haversine_m(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


def bearing(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def geohash(lat, lon, precision=6):
    lat_r, lon_r = [-90.0, 90.0], [-180.0, 180.0]
    out, bits, ch, even = [], 0, 0, True
    while len(out) < precision:
        rng, v = (lon_r, lon) if even else (lat_r, lat)
        mid = (rng[0] + rng[1]) / 2
        ch <<= 1
        if v >= mid:
            ch |= 1
            rng[0] = mid
        else:
            rng[1] = mid
        even = not even
        bits += 1
        if bits == 5:
            out.append(_B32[ch])
            bits = ch = 0
    return "".join(out)


class Polyline:
    """Route polyline of (lat, lon) points with cumulative distance."""

    def __init__(self, pts):
        self.pts = [tuple(p) for p in pts]
        self.cum = [0.0]
        for a, b in zip(self.pts, self.pts[1:]):
            self.cum.append(self.cum[-1] + haversine_m(a[0], a[1], b[0], b[1]))
        self.length = self.cum[-1]

    def at(self, d):
        """Point and heading at distance d metres along the line (clamped)."""
        d = max(0.0, min(self.length, d))
        lo, hi = 0, len(self.cum) - 1
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if self.cum[mid] <= d:
                lo = mid
            else:
                hi = mid
        a, b = self.pts[lo], self.pts[lo + 1] if lo + 1 < len(self.pts) else self.pts[lo]
        seg = self.cum[lo + 1] - self.cum[lo] if lo + 1 < len(self.cum) else 0
        f = (d - self.cum[lo]) / seg if seg > 0 else 0.0
        lat, lon = a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f
        return lat, lon, bearing(a[0], a[1], b[0], b[1])

    def dist_of(self, lat, lon):
        """Distance along the line of the vertex nearest to the point."""
        i = min(range(len(self.pts)), key=lambda k: haversine_m(lat, lon, *self.pts[k]))
        return self.cum[i]

    def offset_m(self, lat, lon):
        """Shortest distance from the point to the polyline."""
        k = math.cos(math.radians(lat))
        px, py = lon * 111320.0 * k, lat * 110540.0
        best = float("inf")
        for a, b in zip(self.pts, self.pts[1:]):
            ax, ay = a[1] * 111320.0 * k, a[0] * 110540.0
            bx, by = b[1] * 111320.0 * k, b[0] * 110540.0
            dx, dy = bx - ax, by - ay
            L = dx * dx + dy * dy
            t = 0.0 if L == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / L))
            best = min(best, math.hypot(px - (ax + t * dx), py - (ay + t * dy)))
        return best
