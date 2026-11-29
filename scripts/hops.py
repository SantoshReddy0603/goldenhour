"""Per-hop latency of each dispatched incident, from the Kafka record timestamps each stage writes.

usage: python scripts/hops.py [--prefix gh] [--window 900] [--json out.json]
Uses the same env variables as the pipeline (KAFKA_BOOTSTRAP, KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_*).

For every incident with an order on dispatch.orders, the packet that triggered it is the last
telemetry.clean packet of that vehicle written before the incident. The same packet (vehicle, frame, time)
is looked up on telemetry.raw. Each hop is the gap between the record timestamps of consecutive
topics, so it covers the stage's processing plus the broker round trip in between:
  device -> raw        simulator builds and produces the packet
  raw -> clean         normalizer
  clean -> candidate   detector
  candidate -> order   dispatcher (for crashes this includes the stillness check)
"""
import argparse
import json
import statistics
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from gh import config  # noqa: E402

HOPS = ("device->raw", "raw->clean", "clean->candidate", "candidate->order")


def read(topic, since_ms, idle=4.0):
    """Return (record_ts_ms, value) for every message on topic written after since_ms."""
    conf = config.kafka_conf("hops")
    conf.update({"group.id": f"{config.group_id('hops')}-{int(time.time())}", "enable.auto.commit": False})
    c = Consumer(conf)
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    start = c.offsets_for_times([TopicPartition(topic, p, since_ms) for p in parts], 10)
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
        try:
            out.append((m.timestamp()[1], json.loads(m.value())))
        except ValueError:
            pass
    c.close()
    return out


def trace(raw, clean, cands, orders):
    first_order = {}
    for ts, o in sorted(orders, key=lambda x: x[0]):
        if o.get("status") in ("assigned", "callback"):
            first_order.setdefault(o["incident_id"], (ts, o))
    raw_at = {(v.get("vehicle_reg"), v.get("frame_no"), v.get("device_ts")): ts for ts, v in raw}
    rows, seen = [], set()
    for c_ts, inc in sorted(cands, key=lambda x: x[0]):
        iid = inc["incident_id"]
        if iid in seen or iid not in first_order:
            continue
        seen.add(iid)
        vid = inc["vehicle_id"]
        before = [(ts, p) for ts, p in clean if p["vehicle_id"] == vid and ts <= c_ts]
        if not before:
            continue
        cl_ts, pkt = max(before, key=lambda x: x[0])
        r_ts = raw_at.get((vid, pkt["seq"], pkt["ts"]))
        if r_ts is None:
            continue
        o_ts, order = first_order[iid]
        stamps = (pkt["ts"], r_ts, cl_ts, c_ts, o_ts)
        rows.append({
            "incident_id": iid, "vehicle_id": vid, "type": inc["type"], "severity": inc["severity"],
            "status": order["status"],
            "hops_ms": {h: stamps[i + 1] - stamps[i] for i, h in enumerate(HOPS)},
            "trigger_to_order_ms": o_ts - pkt["ts"],
            "impact_to_order_ms": o_ts - inc["timeline"]["impact_ts"],
        })
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default=config.prefix())
    ap.add_argument("--window", type=int, default=900, help="read messages from the last N seconds")
    ap.add_argument("--json", help="also write the rows to this file")
    a = ap.parse_args()
    since = int((time.time() - a.window) * 1000)
    t = lambda n: f"{a.prefix}.{n}" if a.prefix else n
    cands = read(t("incidents.candidates"), since)
    orders = read(t("dispatch.orders"), since)
    clean = read(t("telemetry.clean"), since)
    raw = read(t("telemetry.raw"), since)
    rows = trace(raw, clean, cands, orders)
    print(f"{'vehicle':11} {'incident':18} {'order':9}" + "".join(f" {h:>17}" for h in HOPS)
          + f" {'trigger->order':>15} {'impact->order':>14}")
    for r in rows:
        print(f"{r['vehicle_id']:11} {r['type'] + ' ' + r['severity']:18} {r['status']:9}"
              + "".join(f" {r['hops_ms'][h]:>14} ms" for h in HOPS)
              + f" {r['trigger_to_order_ms']:>12} ms {r['impact_to_order_ms']:>11} ms")
    for name, f in (("median", statistics.median), ("max", max)):
        if rows:
            print(f"{name:40}" + "".join(f" {f(r['hops_ms'][h] for r in rows):>14} ms" for h in HOPS)
                  + f" {f(r['trigger_to_order_ms'] for r in rows):>12} ms {f(r['impact_to_order_ms'] for r in rows):>11} ms")
    print(f"\n{len(rows)} incidents, read {len(raw)} raw / {len(clean)} clean / {len(cands)} candidate / "
          f"{len(orders)} order records")
    if a.json:
        Path(a.json).write_text(json.dumps(rows, indent=1) + "\n")


if __name__ == "__main__":
    main()
