"""Read the output topics after a run, check each scenario outcome and print latencies.

usage: python scripts/check_e2e.py [--bootstrap localhost:19092] [--prefix gh]
Exit code 1 if any scenario has the wrong outcome."""
import argparse
import json
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from gh.scorecard import render, score, summary  # noqa: E402

S = {"s1": "KA51D8812", "s2": "KA01F4521", "s3": "KA57F3390", "s4": "KA01G7745", "s5": "KA03AB1290"}


def read(bootstrap, topic, idle=4.0):
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"check-{time.time()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, last = [], time.time()
    while time.time() - last < idle:
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        last = time.time()
        out.append(json.loads(m.value()))
    c.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:19092")
    ap.add_argument("--prefix", default="gh")
    a = ap.parse_args()
    t = lambda n: f"{a.prefix}.{n}"
    inc = read(a.bootstrap, t("incidents.candidates"))
    orders = read(a.bootstrap, t("dispatch.orders"))
    enriched = read(a.bootstrap, t("telemetry.enriched"))
    by_inc = {}
    for o in orders:
        by_inc.setdefault(o["incident_id"], []).append(o)
    ok = True
    for iid, os_ in by_inc.items():
        ts = [o["dispatched_ts"] for o in os_]
        if ts != sorted(ts):
            print(f"BAD order timestamps for {iid}")
            ok = False
    print(f"{'scenario':8} {'outcome':44} {'impact->detected':>17} {'detected->dispatched':>21} {'impact->dispatched':>19}")
    for sc, vid in S.items():
        mine = [i for i in inc if i["vehicle_id"] == vid]
        top = max(mine, key=lambda i: {"false_alarm": 0, "review": 1, "critical": 2}[i["severity"]], default=None)
        st = [o["status"] for o in by_inc.get(top["incident_id"], [])] if top else []
        if sc in ("s1", "s2"):
            good = bool(top) and top["severity"] == "critical" and "assigned" in st
            if sc == "s2":
                good = good and top["type"] == "panic" and bool(by_inc[top["incident_id"]][0].get("police_unit"))
        elif sc == "s3":
            good = bool(top) and top["severity"] == "false_alarm" and st == ["callback"]
        elif sc == "s4":
            good = bool(top) and "assigned" in st and "reassigned" in st
        else:
            pot = any(e["vehicle_id"] == vid and e["harsh"] == "impact" for e in enriched)
            good = not mine and not st and pot
        ok &= good
        lat = ("", "", "")
        if top and st and top["severity"] == "critical":
            first = by_inc[top["incident_id"]][0]
            tl = top["timeline"]
            lat = (f"{tl['detected_ts'] - tl['impact_ts']} ms", f"{first['dispatched_ts'] - tl['detected_ts']} ms",
                   f"{first['dispatched_ts'] - tl['impact_ts']} ms")
        desc = f"{top['type'] if top else 'no incident'} {top['severity'] if top else ''} {','.join(st)}"
        print(f"{sc:8} {('OK ' if good else 'BAD ') + desc:44.44} {lat[0]:>17} {lat[1]:>21} {lat[2]:>19}")
    sc = score(inc, orders)
    print()
    print(render(summary(sc), 1))
    ok &= sc["raised_true"] == sc["raised"] and sc["background_incidents"] == 0
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
