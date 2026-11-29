"""Incidents + ambulance telemetry -> dispatch.orders (gh.dispatch.v1)."""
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


class Dispatcher:
    def __init__(self, places=None):
        places = places if places is not None else config.load_json("places.json")
        self.hospitals = [h for h in places["hospitals"] if h.get("trauma")]
        self.police = places["police"]
        self.t = 0                      # event time: newest telemetry timestamp seen
        self.pos = {}                   # vehicle_id -> {lat, lon, speed, ts, still_since}
        self.ambs = {}                  # ambulance_id -> {busy, incident, stuck_pos}
        self.inc = {}                   # incident_id -> record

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
        if rec is not None and rec["closed"]:
            return []
        if rec is not None and RANK[sev] <= RANK[rec["inc"]["severity"]]:
            return []
        if rec is None:
            rec = self.inc[iid] = {"amb": None, "status": None, "confirmed_ts": None, "closed": False,
                                   "hospital": None, "police": None, "attempts": 0}
        rec["inc"] = inc
        if sev == "critical":
            return self._dispatch(iid, now, "nearest free ALS ambulance")
        if sev == "false_alarm":
            return self._callback(iid, now, "false alarm: operator calls the driver back")
        return []

    def restore(self, order):
        """Rebuild state from one of our own past orders, read back from dispatch.orders after a restart.
        Orders are applied oldest first; the topic is the dispatcher's changelog."""
        iid = order.get("incident_id")
        if not iid or order.get("schema") != "gh.dispatch.v1" or "severity" not in order:
            return
        rec = self.inc.setdefault(iid, {"amb": None, "status": None, "confirmed_ts": None, "closed": False,
                                        "hospital": None, "police": None, "attempts": 0})
        ts = order.get("dispatched_ts") or 0
        rec["inc"] = {"incident_id": iid, "vehicle_id": order.get("vehicle_id"), "type": order.get("type"),
                      "severity": order["severity"], "lat": order["lat"], "lon": order["lon"],
                      "occupants_est": order.get("occupants_est"),
                      "timeline": {"impact_ts": order.get("impact_ts") or ts}}
        rec["status"], rec["confirmed_ts"] = order["status"], order.get("confirmed_ts")
        if order.get("hospital"):
            rec["hospital"] = order["hospital"]
        if order.get("police_unit"):
            rec["police"] = next((p for p in self.police if p["id"] == order["police_unit"]), rec["police"])
        aid = order.get("ambulance_id")
        if rec["amb"] and rec["amb"] != aid:
            self._release(rec)
        if order["status"] in ("assigned", "reassigned", "enroute", "arrived") and aid:
            self.ambs.setdefault(aid, {"busy": False, "incident": None, "stuck_pos": None})
            self.ambs[aid].update(busy=True, incident=iid)
            if rec["amb"] != aid:
                rec.update(amb=aid, assigned_t=ts, assign_pos=None, attempts=rec["attempts"] + 1)
            if order["status"] == "arrived":
                rec["arrived_t"] = ts
        elif order["status"] == "closed":
            self._release(rec)
            rec.update(amb=None, closed=True)
        elif order["status"] == "no_unit":
            rec["amb"] = None
        elif order["status"] == "callback":
            self._release(rec)
            rec.update(amb=None, closed=str(order.get("reason", "")).startswith("dismissed"))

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
            outs = self._callback(iid, now, "dismissed by operator: callback to driver", force=True)
            self._release(rec)
            return outs
        return []

    def tick(self, now):
        outs, waiting = [], []
        for iid, rec in list(self.inc.items()):
            if rec["closed"] or rec["inc"]["severity"] != "critical":
                continue
            if rec["amb"] is None:
                waiting.append(iid)
                continue
            outs += self._progress(iid, rec, now)
            if rec["confirmed_ts"] is None and rec["inc"]["type"] in ("crash", "rollover"):
                p = self.pos.get(rec["inc"]["vehicle_id"])
                if p and p["still_since"] is not None and self.t - p["still_since"] >= CONFIRM_MS \
                        and p["still_since"] >= rec["inc"]["timeline"]["impact_ts"]:
                    outs += self._confirm(iid, now)
        # more incidents than free units: the one with the most people on board goes first, then the oldest
        waiting.sort(key=lambda i: (-(self.inc[i]["inc"].get("occupants_est") or 0),
                                    self.inc[i]["inc"]["timeline"].get("impact_ts") or 0))
        for n, iid in enumerate(waiting):
            reason = "nearest free ALS ambulance"
            if len(waiting) > 1:
                occ = self.inc[iid]["inc"].get("occupants_est")
                reason += f", first of {len(waiting) - n} waiting by people on board ({occ})"
            outs += self._dispatch(iid, now, reason)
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
        if rec["assign_pos"] is None:  # restored after a restart: measure from the first position seen
            rec["assign_pos"] = (amb["lat"], amb["lon"])
            rec["assign_dist"] = haversine_m(amb["lat"], amb["lon"], rec["inc"]["lat"], rec["inc"]["lon"])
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
        return []

    def _confirm(self, iid, now):
        rec = self.inc[iid]
        rec["confirmed_ts"] = now
        if rec["amb"] is None:
            return []
        return self._emit(iid, rec["status"], now, "impact confirmed by stillness")

    def _release(self, rec):
        a = self.ambs.get(rec["amb"])
        if a:
            a.update(busy=False, incident=None)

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
        p = self.pos[aid]
        rec.update(amb=aid, assigned_t=self.t, assign_pos=(p["lat"], p["lon"]),
                   assign_dist=best[0], attempts=rec["attempts"] + 1)
        return self._emit(iid, "reassigned" if replaced else "assigned", now, reason)

    def _emit(self, iid, status, now, reason):
        rec = self.inc[iid]
        inc = rec["inc"]
        rec["status"] = status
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
            "severity": inc["severity"],
            "impact_ts": inc["timeline"].get("impact_ts"),
            "occupants_est": inc.get("occupants_est"),
        })]

    def _callback(self, iid, now, reason, force=False):
        rec = self.inc[iid]
        if rec["status"] == "callback" and not force:
            return []
        rec["status"] = "callback"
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
            "severity": inc["severity"],
            "impact_ts": inc["timeline"].get("impact_ts"),
        })]
