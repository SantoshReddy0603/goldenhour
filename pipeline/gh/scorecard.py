"""Accuracy and latency against the simulator's ground truth (the five scripted vehicles)."""
import statistics

# vehicle -> what really happened. Everything else (background traffic) must stay silent.
TRUTH = {"KA51D8812": "crash", "KA01F4521": "panic", "KA01G7745": "crash",
         "KA57F3390": "accidental", "KA03AB1290": "pothole"}
REAL = {v for v, k in TRUTH.items() if k in ("crash", "panic")}
ACCIDENTAL = {v for v, k in TRUTH.items() if k == "accidental"}


def score(incidents, orders, packets=0):
    """Counts and per-event latencies (ms) for one run. packets = clean telemetry packets the run produced."""
    first = {}
    for o in orders:
        if o["status"] == "assigned" and o["incident_id"] not in first:
            first[o["incident_id"]] = o
    raised = [i for i in incidents if i["severity"] != "false_alarm"]
    filtered = [i for i in incidents if i["severity"] == "false_alarm" and i["incident_id"] not in first]
    dispatched = {i["vehicle_id"]: first[i["incident_id"]] for i in raised if i["incident_id"] in first}
    lat = [first[i["incident_id"]]["dispatched_ts"] - i["timeline"]["impact_ts"]
           for i in raised if i["vehicle_id"] in REAL and i["incident_id"] in first]
    return {
        "packets": packets,
        "incidents_total": len(incidents),
        "raised": len(raised),
        "raised_true": sum(i["vehicle_id"] in REAL for i in raised),
        "real": len(REAL),
        "real_dispatched": len(REAL & set(dispatched)),
        "accidental": len(ACCIDENTAL),
        "accidental_filtered": len({i["vehicle_id"] for i in filtered} & ACCIDENTAL),
        "background_incidents": sum(i["vehicle_id"] not in TRUTH for i in incidents),
        "pothole_incidents": sum(TRUTH.get(i["vehicle_id"]) == "pothole" for i in incidents),
        "lat_ms": lat,
    }


def merge(parts):
    out = {k: 0 for k in parts[0] if k != "lat_ms"}
    out["lat_ms"] = []
    for p in parts:
        for k, v in p.items():
            out[k] += v
    return out


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))] if xs else None


def summary(s, compute_ms=()):
    """Headline numbers from merged counts."""
    return {
        "precision": s["raised_true"] / s["raised"] if s["raised"] else 1.0,
        "recall": s["real_dispatched"] / s["real"],
        "false_alarm_suppression": s["accidental_filtered"] / s["accidental"],
        "background_incidents": s["background_incidents"],
        "pothole_incidents": s["pothole_incidents"],
        "events": s["real"],
        "packets": s["packets"],
        "incidents_total": s["incidents_total"],
        "event_ms_p50": statistics.median(s["lat_ms"]) if s["lat_ms"] else None,
        "event_ms_p95": pct(s["lat_ms"], 0.95),
        "compute_ms_p50": statistics.median(compute_ms) if compute_ms else None,
        "compute_ms_p95": pct(compute_ms, 0.95),
    }


def render(m, runs=1):
    f = lambda x: "-" if x is None else f"{x:.1f}"
    return "\n".join([
        f"Scorecard ({runs} seeds, {m['events']} real events, ground truth = simulator, background traffic on)",
        f"  raw packets -> incidents    {m['packets']} -> {m['incidents_total']}  (1 incident per {m['packets'] // max(1, m['incidents_total'])} packets)",
        f"  incident precision          {m['precision']:.3f}",
        f"  incident recall             {m['recall']:.3f}",
        f"  false-alarm suppression     {m['false_alarm_suppression']:.3f}  (accidental panics sent to callback, no ambulance)",
        f"  pothole incidents           {m['pothole_incidents']}",
        f"  background incidents        {m['background_incidents']}",
        f"  impact->dispatch (sim time) p50 {f(m['event_ms_p50'])} ms   p95 {f(m['event_ms_p95'])} ms",
        f"  pipeline compute per tick   p50 {f(m['compute_ms_p50'])} ms   p95 {f(m['compute_ms_p95'])} ms  (no network or broker)",
    ])
