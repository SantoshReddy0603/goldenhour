"""Precompute road geometry once and write data/routes.json and data/places.json.

Routes come from the public OSRM demo server (OpenStreetMap data, ODbL). Run it
manually; the pipeline never calls external APIs at runtime. If OSRM is not
reachable, a hand-drawn polyline through the waypoints is used instead.
"""
import json
import math
import shutil
import sys
import time
import urllib.request
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data"
OSRM = "https://router.project-osrm.org/route/v1/driving/{c}?overview=full&geometries=geojson"

# waypoints are (lat, lon)
ROUTES = {
    "HOSUR": ("truck", "Hosur Road / NH-44, Silk Board to Bommasandra",
              [(12.9177, 77.6238), (12.8456, 77.6603), (12.8160, 77.6990)]),
    "500D": ("bus", "ORR, Silk Board to Hebbal",
             [(12.9177, 77.6238), (12.9260, 77.6760), (12.9569, 77.6974), (13.0040, 77.7020), (13.0358, 77.5970)]),
    "335E": ("bus", "Majestic to Whitefield via Indiranagar",
             [(12.9767, 77.5713), (12.9784, 77.6408), (12.9698, 77.7500)]),
    "201": ("bus", "Majestic to Kengeri, Mysore Road",
            [(12.9767, 77.5713), (12.9420, 77.5270), (12.9081, 77.4826)]),
    "BELLARY": ("truck", "Bellary Road / NH-44, Hebbal to Devanahalli",
                [(13.0358, 77.5970), (13.1007, 77.5963), (13.1986, 77.7066)]),
    "TUMKUR": ("truck", "Tumkur Road, Yeshwanthpur to Nelamangala",
               [(13.0285, 77.5409), (13.0990, 77.3940)]),
    "OLDAIRPORT": ("cab", "Old Airport Road, Domlur to Marathahalli",
                   [(12.9611, 77.6387), (12.9569, 77.7011)]),
    "KORA": ("cab", "Koramangala to MG Road",
             [(12.9352, 77.6245), (12.9756, 77.6063)]),
    "BANNER": ("bus", "Bannerghatta Road, Jayadeva to Bannerghatta",
               [(12.9176, 77.5994), (12.8000, 77.5770)]),
    "SARJAPUR": ("cab", "Sarjapur Road, Silk Board to Sarjapur",
                 [(12.9177, 77.6238), (12.9100, 77.6850), (12.8600, 77.7880)]),
}

# approximate public locations, used for demo only
HOSPITALS = [
    ("H01", "NIMHANS Trauma Centre (approx.)", 12.9430, 77.5963, True),
    ("H02", "Bowring and Lady Curzon Hospital (approx.)", 12.9847, 77.6027, True),
    ("H03", "Victoria Hospital (approx.)", 12.9634, 77.5737, True),
    ("H04", "St. John's Medical College Hospital (approx.)", 12.9300, 77.6199, True),
    ("H05", "Manipal Hospital Old Airport Road (approx.)", 12.9582, 77.6477, True),
    ("H06", "Narayana Health City, Bommasandra (approx.)", 12.8071, 77.6949, True),
    ("H07", "Columbia Asia Hospital Hebbal (approx.)", 13.0396, 77.5957, False),
    ("H08", "Sakra World Hospital (approx.)", 12.9370, 77.6830, True),
    ("H09", "Aster CMI Hospital Hebbal (approx.)", 13.0480, 77.5990, True),
]
POLICE = [
    ("PCR-HSR-2", "HSR Layout", 12.9116, 77.6389), ("PCR-ECT-1", "Electronic City", 12.8456, 77.6603),
    ("PCR-HEB-1", "Hebbal", 13.0358, 77.5970), ("PCR-YLK-1", "Yelahanka", 13.1007, 77.5963),
    ("PCR-WHT-1", "Whitefield", 12.9698, 77.7500), ("PCR-YPR-1", "Yeshwanthpur", 13.0285, 77.5409),
    ("PCR-JAY-1", "Jayanagar", 12.9250, 77.5938), ("PCR-IND-1", "Indiranagar", 12.9784, 77.6408),
    ("PCR-MAR-1", "Marathahalli", 12.9569, 77.6974), ("PCR-KNG-1", "Kengeri", 12.9081, 77.4826),
]
AMBULANCES = [
    ("AMB-108-01", "Victoria Hospital", 12.9634, 77.5737), ("AMB-108-02", "St. John's", 12.9300, 77.6199),
    ("AMB-108-03", "Old Airport Road", 12.9582, 77.6477), ("AMB-108-04", "Hebbal", 13.0358, 77.5970),
    ("AMB-108-05", "Bommasandra", 12.8071, 77.6949), ("AMB-108-06", "Jakkur", 13.0750, 77.6050),
]
# (id, route to snap onto, approximate lat, lon)
BLACK_SPOTS = [
    ("NH44-07", "HOSUR", 12.8456, 77.6603), ("NH44-02", "BELLARY", 13.1007, 77.5963),
    ("ORR-11", "500D", 12.9569, 77.6974), ("MYS-03", "201", 12.9081, 77.4826),
]
SPOT_NAMES = {'NH44-07': 'Hosur Road, Bommasandra stretch', 'NH44-02': 'Bellary Road, Hebbal-Yelahanka', 'ORR-11': 'Outer Ring Road, Marathahalli', 'MYS-03': 'Mysore Road, Kengeri'}
S2_DETOUR_FROM = (12.9260, 77.6760)
S2_DETOUR_TO = [(12.9150, 77.7000), (12.9000, 77.7150), (12.9370, 77.7350), (12.8950, 77.6900)]


def osrm(points):
    coords = ";".join(f"{lon},{lat}" for lat, lon in points)
    try:
        with urllib.request.urlopen(OSRM.format(c=coords), timeout=30) as r:
            d = json.load(r)
        time.sleep(1.0)
        return [(lat, lon) for lon, lat in d["routes"][0]["geometry"]["coordinates"]]
    except Exception as e:
        print("osrm failed, hand-drawn fallback:", e, file=sys.stderr)
        return hand_drawn(points)


def hand_drawn(points, step=60.0):
    out = []
    for (a, b) in zip(points, points[1:]):
        n = max(1, int(hav(a, b) / step))
        out += [(a[0] + (b[0] - a[0]) * i / n, a[1] + (b[1] - a[1]) * i / n) for i in range(n)]
    return out + [points[-1]]


def hav(a, b):
    p1, p2 = math.radians(a[0]), math.radians(b[0])
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(b[1] - a[1]) / 2) ** 2
    return 12742000 * math.asin(math.sqrt(h))


def nearest(pts, p):
    return min(range(len(pts)), key=lambda i: hav(pts[i], p))


def off_route_max(pts, ref):
    return max(min(hav(p, r) for r in ref) for p in pts)


def rnd(pts):
    return [[round(a, 5), round(b, 5)] for a, b in pts]


def main():
    routes = {}
    for rid, (vt, name, wp) in ROUTES.items():
        routes[rid] = {"type": vt, "name": name, "pts": osrm(wp)}
        print(rid, len(routes[rid]["pts"]), "pts")

    spots = []
    for sid, rid, lat, lon in BLACK_SPOTS:
        pts = routes[rid]["pts"]
        p = pts[nearest(pts, (lat, lon))]
        spots.append({"id": sid, "lat": round(p[0], 5), "lon": round(p[1], 5), "radius_m": 250, "route": rid,
                      "name": SPOT_NAMES[sid]})

    base = routes["500D"]["pts"]
    start = base[nearest(base, S2_DETOUR_FROM)]
    detour = None
    for dest in S2_DETOUR_TO:
        cand = osrm([start, dest])
        if off_route_max(cand, base) >= 500:
            detour = cand
            break
    if detour is None:
        detour = hand_drawn([start, S2_DETOUR_TO[0]])
    # the bus stops once it is clearly off its route
    cut = next((i for i, p in enumerate(detour) if min(hav(p, r) for r in base) >= 350), len(detour) - 1)
    detour = detour[:cut + 1]
    routes["S2_DETOUR"] = {"type": "bus", "name": "s2 detour off route 500D", "pts": detour}
    print("s2 detour offset m:", round(off_route_max(detour, base)), "length pts:", len(detour))

    scenes = {
        "s1": [spots[0]["lat"], spots[0]["lon"]],
        "s2": [round(detour[-1][0], 5), round(detour[-1][1], 5)],
        "s4": [spots[1]["lat"], spots[1]["lon"]],
    }
    dispatch = {}
    for aid, _, alat, alon in AMBULANCES:
        for key, sc in scenes.items():
            dispatch[f"{aid}|{key}"] = rnd(osrm([(alat, alon), tuple(sc)]))

    for r in routes.values():
        r["pts"] = rnd(r["pts"])
    (OUT / "routes.json").write_text(json.dumps({
        "attribution": "Road geometry (c) OpenStreetMap contributors, ODbL; routed once with the OSRM demo server",
        "routes": routes, "dispatch": dispatch, "scenes": scenes}, separators=(",", ":")))
    (OUT / "places.json").write_text(json.dumps({
        "approximate": True,
        "note": "Locations are approximate public coordinates for demo use only",
        "hospitals": [{"id": i, "name": n, "lat": la, "lon": lo, "trauma": t} for i, n, la, lo, t in HOSPITALS],
        "police": [{"id": i, "name": n, "lat": la, "lon": lo} for i, n, la, lo in POLICE],
        "ambulance_bases": [{"id": i, "name": n, "lat": la, "lon": lo} for i, n, la, lo in AMBULANCES],
        "black_spots": spots,
    }, indent=1))
    # the dashboard serves the same places file
    shutil.copyfile(OUT / "places.json", OUT.parent / "dashboard" / "static" / "places.json")


if __name__ == "__main__":
    main()
