"""telemetry.clean -> telemetry.enriched + incidents.candidates."""
import math
from collections import deque

from . import config
from .geo import Polyline, geohash, haversine_m

PEAK_G = 4.0
DROP_KMPH = 25.0
DROP_WINDOW_MS = 2000
ROLLOVER_DEG = 60.0
STILL_KMPH = 3.0
STILL_MS = 5000
IMPACT_RECENT_MS = 60000
CRASH_COOLDOWN_MS = 120000
PANIC_EPISODE_MS = 120000
PRESS_WINDOW_MS = 60000
OCCUPANTS = {"bus": 38, "truck": 2, "cab": 3, "ambulance": 3, "car": 3}
HARSH = {"HB": "brake", "HA": "accel", "RT": "turn"}
RANK = {"false_alarm": 0, "review": 1, "critical": 2}


def severity(score):
    return "critical" if score >= 0.7 else "review" if score >= 0.4 else "false_alarm"


def triage(speed, off_route_m, still_s, night, presses, held_s, tamper, app_sos=False):
    """Panic score in [0, 1] plus human readable reasons."""
    score, why = 0.10, []
    if speed is not None and speed < STILL_KMPH:
        score += 0.20
        why.append("vehicle stopped")
    if off_route_m is not None and off_route_m > 300:
        score += 0.25
        why.append(f"off route {off_route_m:.0f} m")
    elif off_route_m is not None and off_route_m > 100:
        score += 0.12
        why.append(f"off route {off_route_m:.0f} m")
    if still_s >= 20:
        score += 0.15
        why.append(f"unscheduled stop {still_s:.0f} s")
    if night:
        score += 0.15
        why.append("night hours")
    if presses >= 3:
        score += 0.30
        why.append(f"{presses} presses in 60 s")
    elif presses == 2:
        score += 0.20
        why.append("2 presses in 60 s")
    if held_s >= 3:
        score += 0.15
        why.append(f"held {held_s:.0f} s")
    if tamper:
        score += 0.30
        why.append("tamper or power cut")
    if app_sos:
        score += 0.30
        why.append("passenger app SOS")
    return round(min(score, 1.0), 2), why


class VState:
    def __init__(self):
        self.hist = deque()
        self.still_since = None
        self.last_spike_ts = None
        self.pending = None
        self.last_crash_ts = None
        self.prev_panic = False
        self.held_start = None
        self.presses = []
        self.episode = None
        self.tamper_ts = None
        self.speed = None
        self.geo = None


class Detector:
    def __init__(self, places=None, routes=None):
        places = places if places is not None else config.load_json("places.json")
        routes = routes if routes is not None else config.load_json("routes.json")["routes"]
        self.spots = places.get("black_spots", [])
        self.hospitals = places.get("hospitals", [])
        self.routes = {k: Polyline(v["pts"]) for k, v in routes.items()}
        self.state = {}

    def handle(self, topic, key, value, now):
        if topic == "geofence":
            self.on_geofence(value)
            return []
        if not isinstance(value, dict) or value.get("kind") == "operator":
            return []
        enriched, incidents = self.process(value, now)
        return [("enriched", enriched["vehicle_id"], enriched)] + \
               [("candidates", i["incident_id"], i) for i in incidents]

    def on_geofence(self, m):
        if not isinstance(m, dict):
            return
        vid = m.get("vehicle_id") or m.get("vehicleId") or m.get("key")
        zone = m.get("zone") or m.get("geofence") or m.get("geofence_name") or m.get("name")
        if not vid or not zone:
            return
        st = self.state.setdefault(str(vid), VState())
        ev = str(m.get("event") or m.get("type") or m.get("status") or "").lower()
        st.geo = None if ("exit" in ev or "leave" in ev) else str(zone)

    def zone_of(self, st, lat, lon):
        for s in self.spots:
            if haversine_m(lat, lon, s["lat"], s["lon"]) <= s.get("radius_m", 250):
                return s["id"]
        for h in self.hospitals:
            if haversine_m(lat, lon, h["lat"], h["lon"]) <= 300:
                return h["id"]
        return st.geo

    def process(self, pkt, now):
        vid, ts = pkt["vehicle_id"], pkt["ts"]
        st = self.state.setdefault(vid, VState())
        speed = pkt.get("speed_kmph")
        if speed is None:
            speed = st.speed
        a = pkt.get("accel_g") or {}
        mag = math.sqrt(a.get("x", 0) ** 2 + a.get("y", 0) ** 2 + a.get("z", 0) ** 2)
        tilt = pkt.get("tilt_deg") or 0.0
        lat, lon = pkt["lat"], pkt["lon"]
        out = dict(pkt)
        incidents = []

        if pkt.get("late"):
            out.update(self._flags(st, ts, None, lat, lon, pkt))
            return out, incidents

        st.speed = speed
        if speed is not None:
            st.hist.append((ts, speed))
            while st.hist and st.hist[0][0] < ts - 6000:
                st.hist.popleft()
            if speed < STILL_KMPH:
                if st.still_since is None:
                    st.still_since = ts
            else:
                st.still_since = None
        if pkt.get("packet_type") == "TA" or pkt.get("main_power") is False:
            st.tamper_ts = ts

        harsh = HARSH.get(pkt.get("packet_type"))
        if mag >= PEAK_G:
            harsh = "impact"
            st.last_spike_ts = ts
            if st.pending is None or ts - st.pending["ts"] > DROP_WINDOW_MS:
                v0 = max((s for t, s in st.hist if ts - DROP_WINDOW_MS <= t <= ts), default=speed)
                st.pending = {"ts": ts, "peak": mag, "v0": v0, "vmin": speed, "tilt": tilt}
            else:
                st.pending["peak"] = max(st.pending["peak"], mag)

        zone = self.zone_of(st, lat, lon)
        night = _night(pkt)
        crash = self._crash(st, pkt, ts, speed, mag, tilt, zone, night, now)
        if crash:
            incidents.append(crash)
        panic = self._panic(st, pkt, ts, speed, zone, night, now)
        if panic:
            incidents.append(panic)

        out.update(self._flags(st, ts, harsh, lat, lon, pkt))
        out["zone"] = zone
        return out, incidents

    def _flags(self, st, ts, harsh, lat, lon, pkt):
        still = st.still_since is not None and ts - st.still_since >= STILL_MS
        recent = st.last_spike_ts is not None and ts - st.last_spike_ts <= IMPACT_RECENT_MS
        poly = self.routes.get(pkt.get("route_id"))
        return {
            "impact_recent": recent,
            "still": still,
            "harsh": harsh,
            "off_route_m": round(poly.offset_m(lat, lon), 1) if poly else None,
            "zone": self.zone_of(st, lat, lon),
            "cell": geohash(lat, lon, 6),
        }

    def _crash(self, st, pkt, ts, speed, mag, tilt, zone, night, now):
        # Tilt is signed by device orientation; either side can indicate rollover.
        rollover = abs(tilt) >= ROLLOVER_DEG
        p = st.pending
        fire = False
        if p is not None:
            if ts - p["ts"] >= DROP_WINDOW_MS:
                st.pending = None
                p = None
            elif speed is not None and p["v0"] is not None:
                p["vmin"] = min(p["vmin"], speed) if p["vmin"] is not None else speed
                fire = p["v0"] - p["vmin"] >= DROP_KMPH
        if not (fire or rollover):
            return None
        if st.last_crash_ts is not None and ts - st.last_crash_ts < CRASH_COOLDOWN_MS:
            return None
        st.last_crash_ts = ts
        impact_ts = p["ts"] if p else ts
        peak = max(p["peak"] if p else 0.0, mag)
        v0 = p["v0"] if p else (speed or 0.0)
        vmin = p["vmin"] if p and p["vmin"] is not None else (speed or 0.0)
        st.pending = None
        why = [f"peak {peak:.1f} g"]
        if fire:
            why.append(f"speed {v0:.0f} -> {vmin:.0f} km/h within 2 s")
        if rollover:
            why.append(f"tilt {tilt:.0f} deg")
        if night:
            why.append("night hours")
        if zone:
            why.append(f"zone {zone}")
        conf = 0.70 + min(0.15, max(0.0, peak - PEAK_G) * 0.05) + (0.05 if v0 - vmin >= 40 else 0)
        conf += (0.04 if zone else 0) + (0.03 if night else 0) + (0.08 if rollover else 0)
        return {
            "schema": "gh.incident.v1",
            "incident_id": f"INC-{pkt['vehicle_id']}-{ts}",
            "vehicle_id": pkt["vehicle_id"],
            "vehicle_type": pkt.get("vehicle_type"),
            "type": "rollover" if rollover else "crash",
            "severity": "critical",
            "confidence": round(min(conf, 0.99), 2),
            "reasons": why,
            "lat": pkt["lat"],
            "lon": pkt["lon"],
            "zone": zone,
            "occupants_est": OCCUPANTS.get(pkt.get("vehicle_type"), 2),
            "impact": {"peak_g": round(peak, 1), "delta_v_kmph": round(max(0.0, v0 - vmin)), "tilt_deg": round(tilt)},
            "timeline": {"impact_ts": impact_ts, "detected_ts": now, "confirmed_ts": None},
        }

    def _panic(self, st, pkt, ts, speed, zone, night, now):
        if not pkt.get("panic"):
            st.prev_panic = False
            st.held_start = None
            return None
        if not st.prev_panic:
            st.presses = [t for t in st.presses if ts - t <= PRESS_WINDOW_MS] + [ts]
            st.held_start = ts
        st.prev_panic = True
        ep = st.episode
        if ep is None or ts - ep["start"] > PANIC_EPISODE_MS:
            ep = st.episode = {"id": f"INC-{pkt['vehicle_id']}-{ts}", "start": ts, "rank": -1}
        poly = self.routes.get(pkt.get("route_id"))
        off = poly.offset_m(pkt["lat"], pkt["lon"]) if poly else None
        still_s = (ts - st.still_since) / 1000 if st.still_since is not None else 0.0
        tamper = st.tamper_ts is not None and ts - st.tamper_ts <= PRESS_WINDOW_MS
        score, why = triage(speed, off, still_s, night, len(st.presses), (ts - st.held_start) / 1000,
                            tamper, pkt.get("source") == "sos-app")
        if pkt.get("source") == "sos-app":
            # an app SOS is a single packet per press, so each one counts as a fresh press
            st.prev_panic = False
            st.held_start = None
        sev = severity(score)
        if RANK[sev] <= ep["rank"]:
            return None
        ep["rank"] = RANK[sev]
        if zone:
            why.append(f"zone {zone}")
        return {
            "schema": "gh.incident.v1",
            "incident_id": ep["id"],
            "vehicle_id": pkt["vehicle_id"],
            "vehicle_type": pkt.get("vehicle_type"),
            "type": "panic",
            "severity": sev,
            "confidence": score,
            "reasons": why,
            "lat": pkt["lat"],
            "lon": pkt["lon"],
            "zone": zone,
            "occupants_est": OCCUPANTS.get(pkt.get("vehicle_type"), 2),
            "impact": None,
            "timeline": {"impact_ts": ep["start"], "detected_ts": now, "confirmed_ts": None},
        }


def _night(pkt):
    h = pkt.get("sim_hour")
    if h is None:
        h = ((pkt["ts"] // 1000 + 19800) // 3600) % 24  # IST
    return h >= 22 or h < 5
