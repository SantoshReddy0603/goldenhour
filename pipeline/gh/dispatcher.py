"""Incidents + ambulance telemetry -> dispatch.orders (gh.dispatch.v1)."""
import json
import os
import tempfile
from pathlib import Path

from . import config
from .geo import haversine_m

ROAD_FACTOR = 1.4
AVG_KMPH = 35.0
STUCK_MS = 60000
STUCK_M = 50
ARRIVE_M = 100
RELEASE_MS = 120000
ENROUTE_MS = 600000
CONFIRM_MS = 10000
FRESH_MS = 30000
MAX_AGE_MS = 600000
STUCK_EXPIRE_MS = 120000
MOVED_AWAY_M = 1000
RANK = {"false_alarm": 0, "review": 1, "critical": 2}
INCIDENT_TOPICS = ("critical", "review", "candidates")
STATE_VERSION = 1
ACTIVE_STATUSES = {"assigned", "reassigned", "enroute", "arrived"}


class Dispatcher:
    def __init__(self, places=None, state_path=None):
        places = places if places is not None else config.load_json("places.json")
        self.hospitals = [h for h in places["hospitals"] if h.get("trauma")]
        self.police = places["police"]
        self.t = 0                      # event time: newest telemetry timestamp seen
        self.pos = {}                   # vehicle_id -> {lat, lon, speed, ts, still_since}
        self.ambs = {}                  # ambulance_id -> {busy, incident, stuck_pos}
        self.inc = {}                   # incident_id -> record
        configured_path = state_path or config.env("DISPATCH_STATE_PATH")
        self.state_path = Path(configured_path) if configured_path else None
        self._dirty = False
        if self.state_path:
            self._load_state()

    def _load_state(self):
        if not self.state_path.exists():
            return
        payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        if payload.get("version") != STATE_VERSION:
            raise ValueError(f"unsupported dispatcher state version: {payload.get('version')}")
        self.t = int(payload.get("t", 0))
        self.pos = payload.get("pos", {})
        self.ambs = payload.get("ambs", {})
        self.inc = payload.get("inc", {})
        for vehicle in self.pos.values():
            # A process restart invalidates the freshness of every cached GPS fix.
            vehicle["ts"] = min(int(vehicle.get("ts", 0)), self.t - FRESH_MS - 1)
        for ambulance in self.ambs.values():
            if ambulance.get("stuck_pos") is not None:
                ambulance["stuck_pos"] = tuple(ambulance["stuck_pos"])
            ambulance.update(busy=False, incident=None)
        owners = {}
        for iid, record in self.inc.items():
            if record.get("assign_pos") is not None:
                record["assign_pos"] = tuple(record["assign_pos"])
            aid = record.get("amb")
            if aid and not record.get("closed") and record.get("status") in ACTIVE_STATUSES:
                if aid in owners and owners[aid] != iid:
                    raise ValueError(f"dispatcher state assigns ambulance {aid} to multiple incidents")
                owners[aid] = iid
                self.ambs.setdefault(aid, {"busy": False, "incident": None, "stuck_pos": None})
                self.ambs[aid].update(busy=True, incident=iid)
        self._dirty = True  # persist normalized ownership and stale GPS timestamps

    def persist_state(self):
        """Atomically persist dispatcher state; called after output delivery, before Kafka offset commit."""
        if not self.state_path or not self._dirty:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": STATE_VERSION,
            "t": self.t,
            "pos": self.pos,
            "ambs": self.ambs,
            "inc": self.inc,
        }
        fd, tmp_path = tempfile.mkstemp(prefix=self.state_path.name + ".", suffix=".tmp",
                                        dir=str(self.state_path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(payload, stream, separators=(",", ":"), allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_path, self.state_path)
            self._dirty = False
        except Exception:
            try:
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            raise

    def handle(self, topic, key, value, now):
        if not isinstance(value, dict):
            return []
        if topic == "clean":
            if value.get("kind") == "operator":
                return self.on_control(value, now)
            self.on_telemetry(value)
            return []
        if topic in INCIDENT_TOPICS:
            return self.on_incident(value, now)
        if topic == "stillness":
            return self.on_stillness(value, now)
        return []

    def on_telemetry(self, p):
        vid, ts = p["vehicle_id"], p["ts"]
        if p.get("late"):
            return
        self.t = max(self.t, ts)
        speed = p.get("speed_kmph")
        cur = self.pos.get(vid)
        prev_still = cur["still_since"] if cur else None
        if speed is None:
            still = prev_still  # no speed reading: neither confirms nor breaks stillness
        else:
            still = (prev_still if prev_still is not None else ts) if speed < 3 else None
        self.pos[vid] = {"lat": p["lat"], "lon": p["lon"], "speed": speed, "ts": ts, "still_since": still}
        self._dirty = True
        if p.get("vehicle_type") == "ambulance":
            self.ambs.setdefault(vid, {"busy": False, "incident": None, "stuck_pos": None})

    def on_incident(self, inc, now):
        iid = inc.get("incident_id")
        sev = inc.get("severity")
        if not iid or sev not in RANK:
            return []
        if now - (inc.get("timeline") or {}).get("impact_ts", now) > MAX_AGE_MS:
            return []
        rec = self.inc.get(iid)
        if rec is None:
            timeline = inc.get("timeline") or {}
            impact_ts = timeline.get("impact_ts")
            if impact_ts is not None:
                # Different upstream IDs can describe the same physical impact.
                # Reuse the canonical incident so a duplicate cannot reserve another unit.
                for existing_id, existing in self.inc.items():
                    old_inc = existing.get("inc") or {}
                    old_ts = (old_inc.get("timeline") or {}).get("impact_ts")
                    if (old_inc.get("vehicle_id") == inc.get("vehicle_id")
                            and old_inc.get("type") == inc.get("type")
                            and old_ts == impact_ts):
                        if existing.get("closed") or RANK[sev] <= RANK[old_inc["severity"]]:
                            return []
                        iid, rec = existing_id, existing
                        inc = dict(inc, incident_id=existing_id)
                        break
        if rec is not None and rec["closed"]:
            return []
        if rec is not None and RANK[sev] <= RANK[rec["inc"]["severity"]]:
            return []
        if rec is None:
            rec = self.inc[iid] = {"amb": None, "status": None, "confirmed_ts": None, "closed": False,
                                   "hospital": None, "police": None, "attempts": 0}
        rec["inc"] = inc
        self._dirty = True
        if sev == "critical":
            return self._dispatch(iid, now, "nearest free ALS ambulance")
        if sev == "false_alarm":
            return self._callback(iid, now, "false alarm: operator calls the driver back")
        return []

    def on_stillness(self, m, now):
        vid = m.get("vehicle_id") or m.get("vehicleId") or m.get("key") or (m.get("data") or {}).get("vehicle_id")
        for iid, rec in self.inc.items():
            if rec["inc"].get("vehicle_id") == vid and rec["confirmed_ts"] is None and not rec["closed"]:
                return self._confirm(iid, now)
        return []

    def on_control(self, m, now):
        iid, action = m.get("incident_id"), m.get("action")
        rec = self.inc.get(iid)
        if rec is None or rec["closed"]:
            return []
        if action == "approve" and rec["inc"]["severity"] != "critical":
            rec["inc"] = dict(rec["inc"], severity="critical")
            return self._dispatch(iid, now, "approved by operator")
        if action == "dismiss":
            rec["closed"] = True
            self._dirty = True
            outs = self._callback(iid, now, "dismissed by operator: callback to driver", force=True)
            self._release(rec)
            return outs
        return []

    def tick(self, now):
        outs = []
        for iid, rec in list(self.inc.items()):
            if rec["closed"] or rec["inc"]["severity"] != "critical":
                continue
            if rec["amb"] is None:
                outs += self._dispatch(iid, now, "nearest free ALS ambulance")
                continue
            outs += self._progress(iid, rec, now)
            if rec["confirmed_ts"] is None and rec["inc"]["type"] in ("crash", "rollover"):
                p = self.pos.get(rec["inc"]["vehicle_id"])
                if p and p["still_since"] is not None and self.t - p["still_since"] >= CONFIRM_MS \
                        and p["still_since"] >= rec["inc"]["timeline"]["impact_ts"]:
                    outs += self._confirm(iid, now)
        return outs

    def _progress(self, iid, rec, now):
        if rec["status"] == "enroute" and self.t - rec["assigned_t"] >= ENROUTE_MS:
            outs = self._emit(iid, "closed", now, "ambulance did not reach the scene in 10 min, unit released")
            self._release(rec)
            rec["closed"] = True
            return outs
        amb = self.pos.get(rec["amb"])
        if amb is None:
            return []
        moved = haversine_m(amb["lat"], amb["lon"], *rec["assign_pos"])
        to_scene = haversine_m(amb["lat"], amb["lon"], rec["inc"]["lat"], rec["inc"]["lon"])
        if rec["status"] in ("assigned", "reassigned"):
            if moved >= STUCK_M:
                return self._emit(iid, "enroute", now, "ambulance moving")
            if self.t - rec["assigned_t"] >= STUCK_MS:
                old = rec["amb"]
                self.ambs[old].update(busy=False, incident=None, stuck_pos=(amb["lat"], amb["lon"], self.t))
                rec["amb"] = None
                return self._dispatch(iid, now, f"{old} did not move for 60 s, reassigned", old)
        elif rec["status"] == "enroute" and to_scene > rec["assign_dist"] + MOVED_AWAY_M:
            old = rec["amb"]
            self._release(rec)
            rec["amb"] = None
            return self._dispatch(iid, now, f"{old} is driving away from the scene, reassigned", old)
        elif rec["status"] == "enroute" and to_scene <= ARRIVE_M:
            rec["arrived_t"] = self.t
            return self._emit(iid, "arrived", now, "ambulance at scene")
        elif rec["status"] == "arrived" and self.t - rec["arrived_t"] >= RELEASE_MS:
            self._release(rec)
            rec["closed"] = True
            self._dirty = True
        return []

    def _confirm(self, iid, now):
        rec = self.inc[iid]
        rec["confirmed_ts"] = now
        self._dirty = True
        if rec["amb"] is None:
            return []
        return self._emit(iid, rec["status"], now, "impact confirmed by stillness")

    def _release(self, rec):
        a = self.ambs.get(rec["amb"])
        if a:
            a.update(busy=False, incident=None)
            self._dirty = True

    def _dispatch(self, iid, now, reason, replaced=None):
        rec = self.inc[iid]
        inc = rec["inc"]
        best = None
        for aid, a in self.ambs.items():
            p = self.pos.get(aid)
            if a["busy"] or p is None or self.t - p["ts"] > FRESH_MS:
                continue
            if aid == replaced:
                continue
            sp = a["stuck_pos"]
            if sp and self.t - sp[2] < STUCK_EXPIRE_MS and haversine_m(p["lat"], p["lon"], sp[0], sp[1]) < STUCK_M:
                continue
            d = haversine_m(p["lat"], p["lon"], inc["lat"], inc["lon"])
            if best is None or d < best[0]:
                best = (d, aid)
        rec["hospital"] = rec["hospital"] or min(
            self.hospitals, key=lambda h: haversine_m(inc["lat"], inc["lon"], h["lat"], h["lon"]))
        rec["police"] = rec["police"] or min(
            self.police, key=lambda h: haversine_m(inc["lat"], inc["lon"], h["lat"], h["lon"]))
        if best is None:
            if rec["status"] == "no_unit":
                return []
            return self._emit(iid, "no_unit", now, "no free ambulance available, retrying")
        aid = best[1]
        self.ambs[aid].update(busy=True, incident=iid, stuck_pos=None)
        self._dirty = True
        p = self.pos[aid]
        rec.update(amb=aid, assigned_t=self.t, assign_pos=(p["lat"], p["lon"]),
                   assign_dist=best[0], attempts=rec["attempts"] + 1)
        return self._emit(iid, "reassigned" if replaced else "assigned", now, reason)

    def _emit(self, iid, status, now, reason):
        rec = self.inc[iid]
        inc = rec["inc"]
        rec["status"] = status
        self._dirty = True
        p = self.pos.get(rec["amb"]) or {"lat": inc["lat"], "lon": inc["lon"]}
        km = haversine_m(p["lat"], p["lon"], inc["lat"], inc["lon"]) * ROAD_FACTOR / 1000 if rec["amb"] else None
        h = rec["hospital"]
        return [("orders", iid, {
            "schema": "gh.dispatch.v1",
            "incident_id": iid,
            "status": status,
            "ambulance_id": rec["amb"],
            "hospital": {"id": h["id"], "name": h["name"], "lat": h["lat"], "lon": h["lon"], "trauma": h["trauma"]},
            "distance_km": round(km, 1) if km is not None else None,
            "eta_s": int(km / AVG_KMPH * 3600) if km is not None else None,
            "dispatched_ts": now,
            "reason": reason,
            "police_unit": rec["police"]["id"],
            "notify": ["control_room", "hospital", "fleet_owner", "police"],
            "vehicle_id": inc.get("vehicle_id"),
            "type": inc.get("type"),
            "lat": inc["lat"],
            "lon": inc["lon"],
            "confirmed_ts": rec["confirmed_ts"],
        })]

    def _callback(self, iid, now, reason, force=False):
        rec = self.inc[iid]
        if rec["status"] == "callback" and not force:
            return []
        rec["status"] = "callback"
        self._dirty = True
        inc = rec["inc"]
        return [("orders", iid, {
            "schema": "gh.dispatch.v1",
            "incident_id": iid,
            "status": "callback",
            "ambulance_id": rec["amb"],
            "hospital": None,
            "distance_km": None,
            "eta_s": None,
            "dispatched_ts": now,
            "reason": reason,
            "police_unit": None,
            "notify": ["control_room"],
            "vehicle_id": inc.get("vehicle_id"),
            "type": inc.get("type"),
            "lat": inc["lat"],
            "lon": inc["lon"],
            "confirmed_ts": None,
        })]
