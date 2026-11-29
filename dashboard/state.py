"""In-memory control-room state, SQLite incident store, pipeline stats and hospital briefs."""
import json
import os
import sqlite3
import statistics
import threading
import time
from collections import deque

STAGES = [
    "telemetry.raw",
    "telemetry.clean",
    "geofence.events",
    "telemetry.enriched",
    "incidents.candidates",
    "alerts.stillness",
    "incidents.critical",
    "incidents.review",
    "dispatch.orders",
    "hotspots",
]
TOPIC_STAGE = {t: t for t in STAGES}
ACTIVE = {"assigned", "enroute", "reassigned"}
NO_BRIEF = {"callback", "no_unit", "closed"}
PREP = {
    "crash": "trauma bay and surgical team on standby, blood bank alerted",
    "rollover": "trauma bay, spinal precautions and extrication injuries expected",
    "panic": "security desk and police liaison alerted, medical need not confirmed",
}


def now_ms():
    return int(time.time() * 1000)


class Stats:
    """Rate over the last 10 s and the median lag of the last 20 messages, per stage."""

    def __init__(self):
        self.arrivals = {s: deque() for s in STAGES}
        self.lags = {s: deque(maxlen=20) for s in STAGES}
        self.last_seen = {s: 0 for s in STAGES}

    def hit(self, stage, event_ts):
        t = now_ms()
        self.arrivals[stage].append(t)
        self.last_seen[stage] = t
        if event_ts:
            self.lags[stage].append(max(0, t - event_ts))

    def snapshot(self):
        t = now_ms()
        out = {}
        for s in STAGES:
            q = self.arrivals[s]
            while q and t - q[0] > 10000:
                q.popleft()
            lag = statistics.median(self.lags[s]) if self.lags[s] else None
            age = (t - self.last_seen[s]) / 1000 if self.last_seen[s] else None
            out[s] = {"rate": round(len(q) / 10, 1), "lag_ms": lag, "age_s": age}
        return out


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=5.0)
        self.lock = threading.Lock()
        with self.lock:
            self.db.execute("PRAGMA busy_timeout=5000")
            if path != ":memory:":
                self.db.execute("PRAGMA journal_mode=WAL")
                self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS incidents (id TEXT PRIMARY KEY, ts INTEGER, body TEXT)"
            )
            self.db.commit()

    def save(self, inc):
        ts = (inc.get("timeline") or {}).get("detected_ts") or now_ms()
        with self.lock:
            self.db.execute(
                "INSERT OR REPLACE INTO incidents (id, ts, body) VALUES (?, ?, ?)",
                (inc["incident_id"], ts, json.dumps(inc)),
            )
            self.db.commit()

    def recent(self, limit=100, since=0):
        with self.lock:
            rows = self.db.execute(
                "SELECT body FROM incidents WHERE ts >= ? ORDER BY ts DESC LIMIT ?", (since, limit)
            ).fetchall()
        return [json.loads(r[0]) for r in rows]


def brief_text(inc):
    """Template pre-alert for the receiving hospital. Works with no external service."""
    o = inc.get("order") or {}
    h = o.get("hospital") or {}
    imp = inc.get("impact") or {}
    eta = o.get("eta_s")
    eta_txt = f"{int(eta // 60)} min {int(eta % 60)} s" if eta is not None else "unknown"
    what = {"crash": "Road crash", "rollover": "Rollover", "panic": "Passenger panic alert"}.get(
        inc.get("type"), "Incident"
    )
    where = inc.get("zone") or f"{inc.get('lat', 0):.4f}, {inc.get('lon', 0):.4f}"
    lines = [
        f"PRE-ALERT for {h.get('name', 'receiving hospital')}",
        f"{what} at {where}. {inc.get('vehicle_type', 'vehicle').capitalize()} {inc.get('vehicle_id')}"
        + (f", about {inc['occupants_est']} on board." if inc.get("occupants_est") else "."),
        f"Severity {inc.get('severity')}, confidence {round((inc.get('confidence') or 0) * 100)}%.",
    ]
    if imp.get("peak_g") is not None:
        lines.append(f"Impact {imp['peak_g']} g, speed change {imp.get('delta_v_kmph', '?')} km/h.")
    lines.append(f"Ambulance {o.get('ambulance_id', '?')} arriving in about {eta_txt}.")
    lines.append(f"Prepare: {PREP.get(inc.get('type'), PREP['crash'])}.")
    return "\n".join(lines)


async def llm_brief(template):
    """Optional rewrite through an OpenAI-compatible endpoint. Returns None on any failure."""
    key = os.getenv("LLM_API_KEY")
    if not key:
        return None
    import httpx

    base = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
    body = {
        "model": os.getenv("LLM_MODEL", "gpt-4o-mini"),
        "messages": [
            {
                "role": "user",
                "content": "Rewrite this hospital pre-alert in 4 short plain lines. "
                "Keep every number and name exactly.\n\n" + template,
            }
        ],
    }
    try:
        async with httpx.AsyncClient(timeout=5) as c:
            r = await c.post(f"{base}/chat/completions", json=body, headers={"Authorization": f"Bearer {key}"})
            r.raise_for_status()
            return r.json()["choices"][0]["message"]["content"].strip()
    except Exception:
        return None


class State:
    def __init__(self, store):
        self.store = store
        self.stats = Stats()
        self.vehicles = {}
        self.dirty = set()
        self.incidents = {}
        self.busy = set()
        self.briefs = {}
        self.filtered = deque(maxlen=20)
        self.pending_impact = {}
        today = time.mktime(time.localtime()[:3] + (0, 0, 0, 0, 0, -1))
        for inc in reversed(store.recent(200, int(today * 1000))):
            self.incidents[inc["incident_id"]] = inc
            if inc.get("order"):
                self._busy(inc["order"])
                self.briefs[inc["incident_id"]] = brief_text(inc)

    def _busy(self, order):
        amb = order.get("ambulance_id")
        if order.get("status") in ACTIVE:
            self.busy.add(amb)
            for p in order.get("prev_ambulances", []):
                self.busy.discard(p)
        elif order.get("status") in ("arrived", "closed"):
            self.busy.discard(amb)

    def vehicle(self, m, enriched):
        vid = m.get("vehicle_id")
        if not vid:
            return
        v = self.vehicles.setdefault(vid, {"id": vid})
        v.update(
            type=m.get("vehicle_type", v.get("type")),
            lat=m.get("lat"),
            lon=m.get("lon"),
            spd=m.get("speed_kmph"),
            hdg=m.get("heading_deg"),
            ts=m.get("ts"),
            panic=m.get("panic", False),
        )
        if enriched:
            v["harsh"] = m.get("harsh")
            v["zone"] = m.get("zone")
            if m.get("harsh") == "impact":
                g = m.get("accel_g") or {}
                peak = round((g.get("x", 0) ** 2 + g.get("y", 0) ** 2 + g.get("z", 0) ** 2) ** 0.5, 1)
                self.pending_impact[vid] = (now_ms(), peak, m.get("speed_kmph") or 0)
        self.dirty.add(vid)

    def vehicle_rows(self, ids=None):
        rows = []
        for vid in ids if ids is not None else self.vehicles:
            v = dict(self.vehicles[vid])
            v["busy"] = vid in self.busy
            rows.append(v)
        return rows

    def incident(self, inc):
        iid = inc["incident_id"]
        old = self.incidents.get(iid, {})
        new = {**old, **inc}
        new["timeline"] = {**old.get("timeline", {}), **{k: v for k, v in (inc.get("timeline") or {}).items() if v}}
        self.incidents[iid] = new
        if new.get("order") and new["order"].get("status") not in NO_BRIEF:
            self.briefs[iid] = brief_text(new)
        self.store.save(new)
        return new

    def order(self, o):
        iid = o["incident_id"]
        inc = self.incidents.get(iid)
        if inc is None:
            return None
        prev = (inc.get("order") or {}).get("ambulance_id")
        if o.get("status") == "reassigned" and prev and prev != o.get("ambulance_id"):
            o["prev_ambulances"] = (inc["order"].get("prev_ambulances") or []) + [prev]
        elif inc.get("order"):
            o["prev_ambulances"] = inc["order"].get("prev_ambulances", [])
        self._busy(o)
        inc["order"] = o
        if o.get("confirmed_ts"):
            inc["timeline"] = {**(inc.get("timeline") or {}), "confirmed_ts": o["confirmed_ts"]}
        if o.get("status") not in NO_BRIEF:
            self.briefs[iid] = brief_text(inc)
        self.store.save(inc)
        return inc

    def operator(self, iid, action):
        inc = self.incidents.get(iid)
        if inc is None:
            return None
        inc["op"] = {"approve": "approved", "dismiss": "dismissed"}.get(action, "acked")
        self.store.save(inc)
        return inc

    def flush_filtered(self):
        """A 4+ g spike with no incident 6 s later is reported as a pothole that was ignored."""
        out = []
        t = now_ms()
        for vid, (ts, peak, spd) in list(self.pending_impact.items()):
            if t - ts < 6000:
                continue
            del self.pending_impact[vid]
            has = any(
                i.get("vehicle_id") == vid and abs(((i.get("timeline") or {}).get("impact_ts") or 0) - ts) < 15000
                for i in self.incidents.values()
            )
            if not has:
                ev = {
                    "vehicle_id": vid,
                    "ts": ts,
                    "text": f"{peak} g spike at {round(spd)} km/h, speed held: pothole, no incident raised",
                }
                self.filtered.appendleft(ev)
                out.append(ev)
        return out

    def snapshot(self):
        return {
            "t": "snap",
            "vehicles": self.vehicle_rows(),
            "incidents": list(self.incidents.values()),
            "briefs": self.briefs,
            "filtered": list(self.filtered),
        }
