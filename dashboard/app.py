"""GoldenHour control-room backend: Kafka (or replay) in, WebSocket out."""
import argparse
import asyncio
import json
import logging
from collections import deque
import math
import os
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import feed
from state import State, Store, TOPIC_STAGE, llm_brief, now_ms

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
try:
    from gh.detector import Detector
    from gh.dispatcher import Dispatcher
    from gh.normalizer import Normalizer
    from gh.simulator import KMPH, Sim, Unit
except ImportError:  # dashboard image without the pipeline package
    Sim = Unit = None

log = logging.getLogger("dashboard")
HERE = Path(__file__).parent
REPLAY = os.getenv("REPLAY_FILE")
MODE = "replay" if REPLAY else "live"

DB = ":memory:" if REPLAY else os.getenv("DASHBOARD_DB", str(HERE / "data" / "incidents.db"))
if DB != ":memory:":
    Path(DB).parent.mkdir(parents=True, exist_ok=True)
store = Store(DB)
state = State(store)
clients = set()
kafka = feed.KafkaFeed(lambda *a: handle(*a), lambda s: set_status(s))
status = {"kafka": "replay" if REPLAY else "connecting"}
replay_ctl = {}
active = {}  # scenario name -> Sim while a live demo run is going

# demo scenarios: scripted vehicle, simulated seconds to skip before sending (the quiet lead-in), run length
SCENARIOS = {"s1": "KA51D8812", "s2": "KA01F4521", "s3": "KA57F3390", "s4": "KA01G7745", "s5": "KA03AB1290"}
SKIP = {"s1": 10, "s2": 115, "s3": 20, "s4": 10, "s5": 15}
RUN_SECONDS = 150


def set_status(s):
    status["kafka"] = s


async def broadcast(msg):
    dead = []
    for ws in list(clients):
        try:
            await ws.send_text(json.dumps(msg))
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)


def push(msg):
    asyncio.get_running_loop().create_task(broadcast(msg))


def event_ts(stage, v):
    if stage == "telemetry.raw":
        return v.get("device_ts")
    if stage.startswith("incidents."):
        return (v.get("timeline") or {}).get("detected_ts")
    if stage == "dispatch.orders":
        return v.get("dispatched_ts")
    return v.get("ts")


# latest message seen on each topic, for the stream inspector
last_msg = {}
# one health snapshot per second for the last 5 minutes, for the pipeline page
health_log = deque(maxlen=300)


def handle(suffix, v):
    stage = TOPIC_STAGE.get(suffix)
    if stage is None or not isinstance(v, dict):
        return
    state.stats.hit(stage, event_ts(stage, v))
    last_msg[suffix] = {"seen_ms": now_ms(), "msg": v}
    if suffix in ("telemetry.clean", "telemetry.enriched"):
        state.vehicle(v, suffix == "telemetry.enriched")
    elif stage.startswith("incidents.") and v.get("incident_id"):
        inc = state.incident(v)
        push({"t": "inc", "inc": inc, "brief": state.briefs.get(inc["incident_id"])})
        if inc.get("order"):
            asyncio.get_running_loop().create_task(improve_brief(inc))
    elif suffix == "dispatch.orders" and v.get("incident_id"):
        for sim in active.values():
            sim.on_order(v)
        inc = state.order(v)
        if inc:
            push({"t": "inc", "inc": inc, "brief": state.briefs.get(inc["incident_id"])})
            if v.get("status") in ("assigned", "reassigned"):
                asyncio.get_running_loop().create_task(improve_brief(inc))


async def improve_brief(inc):
    text = await llm_brief(state.briefs.get(inc["incident_id"], ""))
    if text:
        state.briefs[inc["incident_id"]] = text
        await broadcast({"t": "inc", "inc": inc, "brief": text})


async def ticker():
    """Once a second: changed vehicles, pipeline health, ignored potholes."""
    while True:
        await asyncio.sleep(1)
        try:
            if state.dirty:
                ids, state.dirty = list(state.dirty), set()
                await broadcast({"t": "veh", "v": state.vehicle_rows(ids)})
            for ev in state.flush_filtered():
                await broadcast({"t": "filt", "ev": ev})
            snap = state.stats.snapshot()
            health_log.append({"now": now_ms(), "stages": snap})
            await broadcast({"t": "health", "stages": snap, "kafka": status["kafka"], "now": now_ms()})
        except Exception:
            log.exception("ticker")


@asynccontextmanager
async def lifespan(app):
    tasks = [asyncio.create_task(ticker())]
    if REPLAY:
        tasks.append(asyncio.create_task(feed.replay(REPLAY, handle, float(os.getenv("REPLAY_SPEED", "1")), ctl=replay_ctl)))
    else:
        kafka.start(asyncio.get_running_loop())
    yield
    kafka.stop.set()
    for t in tasks:
        t.cancel()


app = FastAPI(lifespan=lifespan)


@app.websocket("/ws")
async def ws(sock: WebSocket):
    await sock.accept()
    clients.add(sock)
    try:
        await sock.send_text(json.dumps({**state.snapshot(), "mode": MODE}))
        while True:
            await sock.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(sock)


async def forward(packet, key):
    """Send a packet into the pipeline: Condense webhook if configured, else telemetry.raw on Kafka."""
    url = os.getenv("CONDENSE_WEBHOOK_URL")
    if url:
        headers = {}
        if os.getenv("CONDENSE_WEBHOOK_TOKEN"):
            headers["Authorization"] = f"Bearer {os.getenv('CONDENSE_WEBHOOK_TOKEN')}"
        try:
            async with httpx.AsyncClient(timeout=5) as c:
                r = await c.post(url, json=packet, headers=headers)
                r.raise_for_status()
        except httpx.HTTPError as e:
            raise HTTPException(502, f"webhook failed: {e}")
        return "condense-webhook"
    if REPLAY:
        return "none (replay mode)"
    await asyncio.to_thread(kafka.produce, "telemetry.raw", key, packet)
    return feed.topic("telemetry.raw")


class Operator(BaseModel):
    action: Literal["approve", "dismiss", "ack"]
    incident_id: str = Field(min_length=1, max_length=128)
    operator: str = Field(default="op-1", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_.-]+$")


@app.post("/api/operator")
async def operator(body: Operator):
    if body.action not in ("approve", "dismiss", "ack"):
        raise HTTPException(400, "bad action")
    inc = state.operator(body.incident_id, body.action)
    if inc is None:
        raise HTTPException(404, "unknown incident")
    msg = {"kind": "operator", "action": body.action, "incident_id": body.incident_id, "operator": body.operator, "ts": now_ms()}
    await forward(msg, body.incident_id)
    await broadcast({"t": "inc", "inc": inc})
    return {"ok": True}


class Sos(BaseModel):
    vehicle_reg: str = Field(max_length=20, pattern=r"^[A-Za-z0-9][A-Za-z0-9 _-]*$")
    lat: float = Field(ge=-90, le=90, allow_inf_nan=False)
    lon: float = Field(ge=-180, le=180, allow_inf_nan=False)
    note: str = Field("", max_length=500)


@app.post("/api/sos")
async def sos(body: Sos):
    packet = {
        "src": "sos-app",
        "vehicle_reg": body.vehicle_reg.strip().upper(),
        "lat": body.lat,
        "lon": body.lon,
        "device_ts": now_ms(),
        "note": body.note[:200],
    }
    sent = await forward(packet, packet["vehicle_reg"])
    return {"ok": True, "sent_to": sent, "packet": packet}


def replay_start(name):
    """Offset in the replay file a few seconds before the scenario's first incident or harsh event."""
    veh = SCENARIOS[name]
    for line in open(REPLAY):
        r = json.loads(line)
        v = r["value"]
        hit = r["topic"] == "incidents.candidates" or (r["topic"] == "telemetry.enriched" and v.get("harsh") == "impact")
        if hit and v.get("vehicle_id") == veh:
            return max(0, r["at"] - 8000)
    return 0


async def run_scenario(name):
    """Drive one scripted vehicle (plus the ambulances) in real time through forward()."""
    sim = Sim([name], background=False, offsets={name: 0})
    for _ in range(SKIP[name]):
        sim.tick(now_ms())
    active[name] = sim
    try:
        for _ in range(RUN_SECONDS):
            packets = sim.tick(now_ms())
            res = await asyncio.gather(*(forward(p, p["vehicle_reg"]) for p in packets), return_exceptions=True)
            for e in res:
                if isinstance(e, Exception):
                    log.warning("scenario %s: %s", name, e)
                    break
            await asyncio.sleep(1)
    finally:
        active.pop(name, None)


class Scenario(BaseModel):
    name: str


@app.post("/api/scenario")
async def scenario(body: Scenario):
    """Demo control. Live: inject the scenario's packets like the SOS page does. Replay: jump to it."""
    if body.name not in SCENARIOS:
        raise HTTPException(400, "unknown scenario")
    if REPLAY:
        replay_ctl["seek"] = replay_start(body.name)
        return {"ok": True, "mode": "replay"}
    if Sim is None:
        raise HTTPException(501, "simulator package not available in this image")
    if active:
        raise HTTPException(409, "a scenario is already running")
    asyncio.get_running_loop().create_task(run_scenario(body.name))
    return {"ok": True, "mode": "live", "seconds": RUN_SECONDS}


TRY_EVENTS = ("crash", "rollover", "pothole", "brake", "accidental", "panic_off_route", "panic_night")
TRY_T0 = 1_764_290_000_000
TRY_AT = 30  # second of the run at which the event happens


class TryRequest(BaseModel):
    event: Literal[TRY_EVENTS]
    peak_g: float = Field(6.0, ge=0, le=20, allow_inf_nan=False)
    speed_before: float = Field(60.0, ge=0, le=140, allow_inf_nan=False)
    speed_after: float = Field(10.0, ge=0, le=140, allow_inf_nan=False)
    night: bool = False
    people: int = Field(3, ge=1, le=80)


if Unit is not None:
    class TryUnit(Unit):
        """One vehicle near the NH44 black spot that does one thing at second TRY_AT."""

        def __init__(self, sim, q):
            super().__init__("KA99T0001", "bus" if q.people >= 10 else "cab", "HOSUR", "861234059999")
            self.q, self.poly = q, sim.routes["HOSUR"]
            self.spot = self.poly.dist_of(*sim.scenes["s1"])
            night = q.night or q.event == "panic_night"
            self.sim_hour = 2.0 if night else 14.0
            self.parked = q.event == "panic_off_route"

        def at(self, k):
            """Position for second k: the vehicle reaches the spot at TRY_AT driving at speed_before."""
            return self.poly.at(max(0.0, self.spot + self.q.speed_before * KMPH * (k - TRY_AT)))

        def step(self, k, t_ms, rng):
            q, r = self.q, k - TRY_AT
            lat, lon, hd = self.at(k)
            sb, sa, pk = q.speed_before, q.speed_after, q.peak_g
            pk_ = lambda **kw: self.packet(t_ms, rng, lat, lon, kw.pop("v"), hd, **kw)
            if q.event == "crash":
                if r < 0:
                    return pk_(v=sb + rng.uniform(-1, 1))
                if r == 0:
                    return pk_(v=sa, ax=-pk * 0.95, ay=1.4, az=1.1, tilt=4.0)
                lat, lon, hd = self.at(TRY_AT)
                return self.packet(t_ms, rng, lat, lon, 0.0, hd, tilt=12.0, ign=0 if r > 3 else 1)
            if q.event == "rollover":
                if r < 0:
                    return pk_(v=sb)
                return pk_(v=max(0.0, sa - 5 * r), ay=pk * 0.6, az=0.4, tilt=min(95.0, 25.0 * (r + 1)))
            if q.event == "pothole":
                if r == 0:
                    return pk_(v=sa, ax=0.5, az=pk)
                return pk_(v=sa if r > 0 else sb)
            if q.event == "brake":
                if 0 <= r < 4:
                    return pk_(v=max(sa, sb - (sb - sa) * (r + 1) / 4), ax=-pk, ptype="HB")
                return pk_(v=sa if r >= 4 else sb)
            if q.event == "accidental":
                return pk_(v=sa if r > 0 else sb, ptype="EA" if r == 0 else "NR", panic=int(r == 0))
            if q.event == "panic_night":
                press = 0 <= r < 5
                return pk_(v=sb, ptype="EA" if press else "NR", panic=int(press))
            # genuine panic, parked about 450 m off the route
            lat, lon, hd = self.at(TRY_AT)
            press = 0 <= r < 4
            return self.packet(t_ms, rng, lat + 0.004, lon, 0.0, hd, ptype="EA" if press else "NR", panic=int(press))


def run_try(q):
    """Simulator -> normalizer -> detector -> dispatcher for one scripted vehicle, in this process."""
    wall = time.perf_counter()
    sim = Sim([], background=False, seed=7)
    sim.scripted.append((0, "try", TryUnit(sim, q)))
    norm, det, disp = Normalizer(), Detector(), Dispatcher()
    naive, incidents, orders = False, [], []
    for n in range(TRY_AT + 40):
        t = TRY_T0 + n * 1000
        outs = []
        for raw in sim.tick(t):
            if raw["vehicle_reg"] == "KA99T0001":
                naive = naive or math.sqrt(raw["ax"] ** 2 + raw["ay"] ** 2 + raw["az"] ** 2) > 4 or bool(raw["emergency_status"])
            for topic, _, clean in norm.process(raw, t):
                if topic != "clean":
                    continue
                disp.handle("clean", None, clean, t)
                for tp, _, v in det.handle("clean", None, clean, t):
                    if tp == "candidates":
                        v["occupants_est"] = q.people
                        incidents.append(v)
                        outs += disp.handle("critical" if v["severity"] == "critical" else "review", None, v, t)
        outs += disp.tick(t)
        for _, _, o in outs:
            orders.append(o)
            sim.on_order(o)
    ms = round((time.perf_counter() - wall) * 1000)
    rank = {"false_alarm": 0, "review": 1, "critical": 2}
    inc = max(incidents, key=lambda i: rank[i["severity"]], default=None)
    order = next((o for o in orders if o["status"] == "assigned" and inc and o["incident_id"] == inc["incident_id"]), None)
    gh = {"incident": inc is not None, "ambulance": order is not None}
    if inc:
        tl = inc["timeline"]
        gh.update(type=inc["type"], severity=inc["severity"], confidence=inc["confidence"], reasons=inc["reasons"],
                  impact_to_detected_ms=tl["detected_ts"] - tl["impact_ts"])
        if inc["severity"] == "false_alarm":
            gh["reasons"] = ["single short press, no corroborating signal"] + [r for r in inc["reasons"] if not r.startswith("zone")]
        gh["verdict"] = {"critical": "critical", "review": "operator review", "false_alarm": "false alarm"}[inc["severity"]]
    else:
        gh.update(verdict="no incident", reasons=["no crash signature, no panic press"])
    if order:
        gh.update(impact_to_dispatched_ms=order["dispatched_ts"] - inc["timeline"]["impact_ts"],
                  ambulance_id=order["ambulance_id"], eta_s=order["eta_s"], hospital=order["hospital"]["name"],
                  dispatch_reason=order["reason"])
    return {"event": q.event, "mode": MODE, "naive": {"ambulance": naive,
            "verdict": "ambulance dispatched" if naive else "no action",
            "rule": "ambulance for any packet over 4 g or any panic press"},
            "goldenhour": gh, "compute_ms": ms, "packets_in_run": TRY_AT + 40, "kafka_used": False}


@app.post("/api/try")
def try_it(body: TryRequest):
    """Naive rule vs the real pipeline on one scripted event. Pure in-process, never touches Kafka."""
    if Sim is None:
        raise HTTPException(501, "pipeline package not available in this image")
    return run_try(body)


@app.get("/api/pipeline")
async def pipeline_history():
    """Per-second rate and lag of every topic over the last 5 minutes."""
    return list(health_log)


@app.get("/api/stream")
async def stream():
    """Latest raw message per topic, as read from the broker or the replay."""
    shown = ("telemetry.raw", "telemetry.clean", "telemetry.enriched", "incidents.candidates", "dispatch.orders")
    return {k: last_msg[k] for k in shown if k in last_msg}


@app.get("/api/history")
async def history(limit: int = Query(default=100, ge=1, le=500)):
    return store.recent(limit)


@app.get("/")
async def index():
    return FileResponse(HERE / "static" / "index.html")


app.mount("/", StaticFiles(directory=HERE / "static"), name="static")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", help="JSONL file of recorded topic messages; runs without Kafka")
    ap.add_argument("--speed", type=float, default=1.0)
    ap.add_argument("--port", type=int, default=int(os.getenv("DASHBOARD_PORT", "8080")))
    a = ap.parse_args()
    if a.replay:
        os.environ["REPLAY_FILE"] = a.replay
        os.environ["REPLAY_SPEED"] = str(a.speed)
    logging.basicConfig(level=logging.INFO)
    uvicorn.run("app:app", host="0.0.0.0", port=a.port, log_level="warning")
