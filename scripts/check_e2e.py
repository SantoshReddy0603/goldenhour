"""Read the output topics after a run, check each scenario outcome and print latencies.

usage: python scripts/check_e2e.py [--bootstrap localhost:19092] [--prefix gh] [--window 900]
Connection and SASL settings come from the same env variables as the pipeline (KAFKA_BOOTSTRAP,
KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_*); --bootstrap overrides the broker. Only messages from the last
--window seconds are read, so older runs on the same topics are not counted.
Exit code 1 if any scenario has the wrong outcome."""
import argparse
import json
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from gh import config  # noqa: E402
from gh.scorecard import render, score, summary  # noqa: E402

S = {"s1": "KA51D8812", "s2": "KA01F4521", "s3": "KA57F3390", "s4": "KA01G7745", "s5": "KA03AB1290"}


def read(bootstrap, topic, window, idle=4.0):
    conf = config.kafka_conf("check")
    if bootstrap:
        conf["bootstrap.servers"] = bootstrap
    conf.update({"group.id": f"{config.group_id('check')}-{int(time.time())}", "enable.auto.commit": False})
    c = Consumer(conf)
    since = int((time.time() - window) * 1000)
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    start = c.offsets_for_times([TopicPartition(topic, p, since) for p in parts], 10)
    # stop at the end offsets seen now, so a topic that is still being written does not keep us reading
    end = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
    todo = {tp.partition for tp in start if 0 <= tp.offset < end[tp.partition]}
    c.assign([tp for tp in start if tp.partition in todo])
    out, last = [], time.time()
    while todo and time.time() - last < idle:
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        last = time.time()
        if m.offset() >= end[m.partition()] - 1:
            todo.discard(m.partition())
        if m.offset() >= end[m.partition()]:
            continue
        out.append(json.loads(m.value()))
    c.close()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap")
    ap.add_argument("--prefix", default="gh")
    ap.add_argument("--window", type=int, default=900, help="only read messages from the last N seconds")
    a = ap.parse_args()
    t = lambda n: f"{a.prefix}.{n}"
    inc = read(a.bootstrap, t("incidents.candidates"), a.window)
    orders = read(a.bootstrap, t("dispatch.orders"), a.window)
    enriched = read(a.bootstrap, t("telemetry.enriched"), a.window)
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
