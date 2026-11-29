"""telemetry.raw -> telemetry.clean (gh.telemetry.v1). Bad packets are logged and counted, not forwarded."""
import logging
import math
import re
from collections import OrderedDict
from datetime import datetime

log = logging.getLogger("gh.normalizer")

SCHEMA = "gh.telemetry.v1"
ALIASES = {
    "vehicle": ["vehiclereg", "vehicleid", "vehicleregistration", "regno", "registration", "licenseplate",
                "assetid", "deviceid", "imei", "vin", "id"],
    "lat": ["lat", "latitude", "gpslat", "gpslatitude", "locationlat", "locationlatitude", "positionlat"],
    "lon": ["lon", "lng", "long", "longitude", "gpslon", "gpslng", "gpslongitude", "locationlon",
            "locationlng", "locationlongitude", "positionlon"],
    "speed": ["speed", "speedkmph", "speedkmh", "vehiclespeed", "gpsspeed", "velocity"],
    "ts": ["devicets", "ts", "timestamp", "time", "eventtime", "eventtimestamp", "datetime", "gpstime", "recordedat"],
    "seq": ["frameno", "seq", "sequence", "sequenceno", "messageid", "msgid", "packetid", "counter"],
    "heading": ["heading", "course", "bearing", "direction", "angle"],
    "ignition": ["ign", "ignition", "ignitionstatus", "ignitionon", "acc"],
    "type": ["vehicletype", "type", "category"],
}
FUTURE_MS = 300000   # a device clock more than 5 min ahead of ingest time is bad data
RESET_MS = 60000     # a jump back larger than this is a clock reset, not a late packet
_unknown_logged = 0


def _flatten(d, out=None, pre=""):
    out = {} if out is None else out
    for k, v in d.items():
        key = re.sub(r"[^a-z0-9]", "", (pre + str(k)).lower())
        if isinstance(v, dict):
            _flatten(v, out, key)
        else:
            out.setdefault(key, v)
    return out


def _find(flat, name):
    for a in ALIASES[name]:
        if a in flat and flat[a] is not None:
            return flat[a]
    return None


def _num(v):
    """Parse a finite numeric value; NaN/Infinity must never enter telemetry state."""
    if isinstance(v, bool):
        return None
    try:
        n = float(v)
    except (TypeError, ValueError, OverflowError):
        return None
    return n if math.isfinite(n) else None


def _ts_ms(v):
    n = _num(v)
    if n is not None:
        if not math.isfinite(n):
            return None
        if n < 1e11:
            n *= 1000
        return int(n)
    if isinstance(v, str):
        try:
            return int(datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp() * 1000)
        except ValueError:
            return None
    return None


def _flag(v):
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "on", "yes", "y")
    return bool(v)


class Normalizer:
    def __init__(self, dedupe_size=50000):
        self.seen = OrderedDict()
        self.dedupe_size = dedupe_size
        self.last_ts = {}
        self.dropped = {}   # reason -> count of rejected packets (bad_ts, future_ts, duplicate, ...)

    def handle(self, topic, key, value, now):
        return self.process(value, now)

    def process(self, raw, now):
        """Returns [(short_topic, key, message)]."""
        if isinstance(raw, list):
            return [o for item in raw for o in self.process(item, now)]
        if not isinstance(raw, dict):
            return self._drop(raw, "not_json_object")
        if raw.get("kind") == "operator":
            if raw.get("incident_id") and raw.get("action"):
                return [("clean", raw["incident_id"], raw)]
            return self._drop(raw, "bad_operator_action")
        pkt, reason = self._map(raw, now)
        if reason:
            return self._drop(raw, reason)
        vid = pkt["vehicle_id"]
        # frame counters restart when a device reboots, so the timestamp is part of the key
        dk = (vid, pkt["seq"], pkt["ts"])
        if dk in self.seen:
            self.seen.move_to_end(dk)
            self.dropped["duplicate"] = self.dropped.get("duplicate", 0) + 1
            return []
        self.seen[dk] = 1
        if len(self.seen) > self.dedupe_size:
            self.seen.popitem(last=False)
        last = self.last_ts.get(vid)
        if last is not None and last - RESET_MS <= pkt["ts"] < last:
            pkt["late"] = True
        else:
            self.last_ts[vid] = pkt["ts"]
        return [("clean", vid, pkt)]

    def _drop(self, raw, reason):
        self.dropped[reason] = self.dropped.get(reason, 0) + 1
        if self.dropped[reason] <= 5 or self.dropped[reason] % 1000 == 0:
            log.warning("dropped packet (%s, total %d): %.200s", reason, self.dropped[reason], raw)
        return []

    def _map(self, r, now):
        global _unknown_logged
        flat = _flatten(r)
        src = r.get("src")
        if src == "sos-app":
            kind = "sos-app"
        elif "imei" in r or "packet_type" in r or src == "ais140-sim":
            kind = "ais140-sim"
        else:
            kind = "condense-sim"
        vid = _find(flat, "vehicle")
        if kind == "ais140-sim" and r.get("vehicle_reg"):
            vid = r["vehicle_reg"]
        elif kind == "sos-app" and r.get("vehicle_reg"):
            vid = r["vehicle_reg"]
        if vid in (None, ""):
            return None, "missing_vehicle_id"
        vid = str(vid).strip()
        if not vid:
            return None, "missing_vehicle_id"
        if len(vid) > 64 or any(ord(c) < 32 for c in vid):
            return None, "bad_vehicle_id"
        lat, lon = _num(_find(flat, "lat")), _num(_find(flat, "lon"))
        if lat is None or lon is None:
            if kind == "condense-sim" and _unknown_logged < 5:
                _unknown_logged += 1
                log.warning("unknown packet shape, keys=%s", sorted(flat)[:40])
            return None, "missing_coords"
        if str(r.get("lat_dir", "N")).upper() == "S":
            lat = -abs(lat)
        if str(r.get("lon_dir", "E")).upper() == "W":
            lon = -abs(lon)
        if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
            return None, "bad_coords"
        ts_raw = _find(flat, "ts")
        ts = _ts_ms(ts_raw) if ts_raw is not None else now
        if ts is None:
            return None, "bad_ts"
        if ts > now + FUTURE_MS:
            return None, "future_ts"
        raw_speed = _find(flat, "speed")
        speed = _num(raw_speed)
        if raw_speed is not None and speed is None:
            return None, "bad_speed"
        if speed is not None and not (0 <= speed <= 400):
            return None, "bad_speed"
        # Reject malformed or physically implausible accelerometer values before
        # squaring them in the detector (which could otherwise overflow).
        acc = {}
        for axis in ("ax", "ay", "az"):
            raw_axis = r.get(axis)
            value = _num(raw_axis) if raw_axis is not None else 0.0
            if raw_axis is not None and (value is None or abs(value) > 100):
                return None, "bad_accel"
            acc[axis] = value if value is not None else 0.0
        raw_tilt = r.get("tilt")
        tilt = _num(raw_tilt) if raw_tilt is not None else 0.0
        if raw_tilt is not None and (tilt is None or abs(tilt) > 360):
            return None, "bad_tilt"
        seq = _find(flat, "seq")
        seq = int(_num(seq)) if _num(seq) is not None else ts
        # Tracker flags may arrive as strings; bool("0") is True, so parse explicitly.
        panic = _flag(r.get("emergency_status")) or r.get("packet_type") == "EA" or kind == "sos-app"
        ptype = r.get("packet_type") or ("EA" if kind == "sos-app" else "NR")
        ign = _find(flat, "ignition")
        raw_power = r.get("main_pwr")
        if raw_power is None:
            raw_power = r.get("main_power")
        main_power = _flag(raw_power) if raw_power is not None else True
        pkt = {
            "schema": SCHEMA,
            "vehicle_id": str(vid),
            "vehicle_type": str(r.get("vehicle_type") or _find(flat, "type") or "unknown").lower(),
            "source": kind,
            "ts": ts,
            "ingest_ts": now,
            "seq": seq,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "speed_kmph": speed,
            "heading_deg": _num(_find(flat, "heading")),
            "ignition": _flag(ign) if ign is not None else True,
            "main_power": main_power,
            "panic": panic,
            "accel_g": {"x": acc["ax"], "y": acc["ay"], "z": acc["az"]},
            "tilt_deg": tilt,
            "route_id": r.get("route_id"),
            "packet_type": ptype,
        }
        if "sim_hour" in r:
            pkt["sim_hour"] = _num(r["sim_hour"])
        if r.get("note"):
            pkt["note"] = str(r["note"])[:200]
        return pkt, None
