"""GoldenHour control-room backend: Kafka (or replay) in, WebSocket out."""
import argparse
import asyncio
import json
import logging
import os
import sys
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
    from gh.simulator import Sim
except ImportError:  # dashboard image without the simulator package
    Sim = None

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
    for ws in clients:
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


def handle(suffix, v):
    stage = TOPIC_STAGE.get(suffix)
    if stage is None or not isinstance(v, dict):
        return
    state.stats.hit(stage, event_ts(stage, v))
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
        if state.dirty:
            ids, state.dirty = list(state.dirty), set()
            await broadcast({"t": "veh", "v": state.vehicle_rows(ids)})
        for ev in state.flush_filtered():
            await broadcast({"t": "filt", "ev": ev})
        await broadcast({"t": "health", "stages": state.stats.snapshot(), "kafka": status["kafka"], "now": now_ms()})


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
