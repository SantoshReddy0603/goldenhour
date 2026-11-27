"""Records a replay file by running the real pipeline roles (simulator, normalizer, detector, dispatcher)
in one process on virtual time, scenarios s1..s5 plus background traffic.

Usage: python dashboard/tools/make_replay.py > dashboard/replay/sample.jsonl
Each line is {"at": ms from start, "topic": suffix, "value": {...}}. The dashboard shifts the timestamps to "now".
The ksqlDB topics are derived from the same messages: geofence.events from zone changes, alerts.stillness when
an order is confirmed, hotspots from harsh events per geohash cell.
"""
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipeline"))
sys.path.insert(0, str(ROOT / "dashboard"))

from gh.detector import Detector  # noqa: E402
from gh.dispatcher import Dispatcher  # noqa: E402
from gh.normalizer import Normalizer  # noqa: E402
from gh.simulator import Sim  # noqa: E402
from feed import shift  # noqa: E402

T0 = 1_764_290_000_000
SECONDS = 200
BG_EVERY = 2  # background fleet is recorded every 2nd second to keep the file small
OUT = []


def emit(t_ms, topic, value):
    value = json.loads(json.dumps(value))
    shift(value, -T0)
    OUT.append({"at": t_ms - T0, "topic": topic, "value": value})


def main():
    sim = Sim(["all"])
    scripted = {u.reg for _, _, u in sim.scripted}
    ambs = set(sim.ambs)
    norm, det, disp = Normalizer(), Detector(), Dispatcher()
    zone, confirmed, hot = {}, set(), {}
    rng = random.Random(7)
    for n in range(SECONDS):
        t = T0 + n * 1000
        # virtual time has no processing delay, so model one: detector ~100 ms after the packet, dispatcher ~200 ms after that
        td = t + rng.randint(60, 140)
        tx = td + rng.randint(150, 300)
        outs = []
        for raw in sim.tick(t):
            vid = raw.get("vehicle_reg")
            if vid in scripted or vid in ambs or n % BG_EVERY == 0:
                emit(t, "telemetry.raw", raw)
            for topic, _, clean in norm.process(raw, t):
                if topic != "clean":
                    continue
                if clean["vehicle_id"] in scripted or clean["vehicle_id"] in ambs or n % BG_EVERY == 0:
                    emit(t, "telemetry.clean", clean)
                disp.handle("clean", None, clean, t)
                for tp, _, v in det.handle("clean", None, clean, td):
                    if tp == "enriched":
                        rec = v["vehicle_id"] in scripted or v["vehicle_id"] in ambs or n % BG_EVERY == 0
                        if rec:
                            emit(t, "telemetry.enriched", v)
                        if v["zone"] != zone.get(v["vehicle_id"]):
                            old = zone.get(v["vehicle_id"])
                            if old:
                                emit(t, "geofence.events", {"vehicle_id": v["vehicle_id"], "event": "exit", "zone": old, "ts": v["ts"]})
                            if v["zone"]:
                                emit(t, "geofence.events", {"vehicle_id": v["vehicle_id"], "event": "enter", "zone": v["zone"], "ts": v["ts"]})
                            zone[v["vehicle_id"]] = v["zone"]
                        if v.get("harsh"):
                            h = hot.setdefault(v["cell"], {"cell": v["cell"], "harsh_count": 0})
                            h.update(harsh_count=h["harsh_count"] + 1, lat=v["lat"], lon=v["lon"],
                                     window_start=v["ts"], window_end=v["ts"] + 300000)
                            emit(t, "hotspots", h)
                    else:
                        emit(td, "incidents.candidates", v)
                        short = "critical" if v["severity"] == "critical" else "review"
                        emit(td, f"incidents.{short}", v)
                        outs += disp.handle(short, None, v, tx)
        outs += disp.tick(tx)
        for _, _, order in outs:
            emit(tx, "dispatch.orders", order)
            sim.on_order(order)
            if order.get("confirmed_ts") and order["incident_id"] not in confirmed:
                confirmed.add(order["incident_id"])
                emit(tx, "alerts.stillness", {"vehicle_id": order["vehicle_id"], "rule": "impact_recent and speed<3 for 10 s", "ts": order["confirmed_ts"]})
    OUT.sort(key=lambda r: r["at"])
    for r in OUT:
        print(json.dumps(r, separators=(",", ":")))


if __name__ == "__main__":
    main()
