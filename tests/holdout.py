"""Held-out check: events the thresholds were never tuned on.

Every run draws new events from its own seed (101 and up, the tuned scenarios use 1-5 and fixed
values): crashes anywhere on any route at 30-80 km/h and 4.5-9 g, rollovers, genuine panics in three
patterns, accidental presses, potholes and hard braking, over the background fleet, with 2% of packets
dropped, 2% duplicated and 2% delivered one second late."""
import math
import random

from gh.simulator import KMPH, Sim, Unit
from harness import run

POSITIVE = ("crash", "rollover", "panic")


class Event(Unit):
    """A vehicle driving a route that does one thing at second `at` (k counts from its start)."""

    def __init__(self, reg, vtype, rid, poly, rng, kind, at):
        super().__init__(reg, vtype, rid, "8612349" + reg[-5:])
        self.poly, self.kind, self.at = poly, kind, at
        self.v = rng.uniform(30, 80) if kind in ("crash", "rollover", "brake") else rng.uniform(20, 50)
        self.d0 = rng.uniform(0.15, 0.6) * poly.length
        self.sim_hour = rng.choice((1.5, 3.0, 23.0)) if kind == "panic" else rng.uniform(6.0, 21.5)
        self.peak = rng.uniform(4.5, 9.0)
        self.after = rng.uniform(0, 20)
        self.az = rng.uniform(3.5, 6.0)
        self.pattern = rng.choice(("off_route_hold", "repeat", "night_moving_hold"))
        self.stopped = kind == "accidental" and rng.random() < 0.5
        self.d = self.d0

    def _drive(self, t_ms, rng, v, **kw):
        self.d = min(self.poly.length, self.d + v * KMPH)
        lat, lon, hd = self.poly.at(self.d)
        return self.packet(t_ms, rng, lat, lon, v, hd, **kw)

    def step(self, k, t_ms, rng):
        r, at = k - self.at, self.at
        if self.kind == "crash":
            if r < 0:
                return self._drive(t_ms, rng, self.v + rng.uniform(-2, 2))
            if r == 0:
                a = -self.peak * 0.95
                return self._drive(t_ms, rng, self.after, ax=a, ay=rng.uniform(-2, 2), az=1.0, tilt=5.0)
            return self._drive(t_ms, rng, 0.0, tilt=10.0, ign=0 if r > 3 else 1)
        if self.kind == "rollover":
            if r < 0:
                return self._drive(t_ms, rng, self.v)
            tilt = min(rng.uniform(70, 100), 25.0 * (r + 1))
            return self._drive(t_ms, rng, max(0.0, self.v - 30 * (r + 1)), ay=2.5, az=0.4, tilt=tilt)
        if self.kind == "brake":
            if 0 <= r < 4:
                return self._drive(t_ms, rng, max(8.0, self.v - 15 * (r + 1)), ax=-0.7, ptype="HB")
            return self._drive(t_ms, rng, self.v if r < 0 else 10.0)
        if self.kind == "pothole":
            if r == 0:
                return self._drive(t_ms, rng, self.v - 1, ax=0.5, az=self.az)
            return self._drive(t_ms, rng, self.v + rng.uniform(-1.5, 1.5))
        if self.kind == "accidental":
            v = 0.0 if self.stopped and -8 <= r <= 3 else self.v
            return self._drive(t_ms, rng, v, ptype="EA" if r == 0 else "NR", panic=int(r == 0))
        # genuine panic
        if self.pattern == "night_moving_hold":
            press = 0 <= r < 5
            return self._drive(t_ms, rng, self.v, ptype="EA" if press else "NR", panic=int(press))
        stop = r >= -25
        if self.pattern == "off_route_hold" and stop:
            lat, lon, hd = self.poly.at(self.d)
            lat += 0.004  # parked about 450 m off the route
            press = 0 <= r < 4
            return self.packet(t_ms, rng, lat, lon, 0.0, hd, ptype="EA" if press else "NR", panic=int(press))
        press = r in (0, 15, 30)
        return self._drive(t_ms, rng, 0.0 if stop else self.v, ptype="EA" if press else "NR", panic=int(press))


def make_sim(seed):
    sim = Sim(["background"], seed=seed)
    rng = random.Random(seed * 7919)
    routes = [k for k in sim.routes if k != "S2_DETOUR"]
    kinds = ["crash"] * 3 + ["rollover", "panic", "panic", "accidental", "accidental",
                             "pothole", "pothole", "brake", "brake"]
    truth = {}
    for i, kind in enumerate(kinds):
        rid = rng.choice(routes)
        reg = f"KA99H{seed % 100:02d}{i:02d}X"
        vtype = rng.choice(("bus", "truck", "cab"))
        u = Event(reg, vtype, rid, sim.routes[rid], rng, kind, at=40)
        sim.scripted.append((5 + i * 9 + rng.randint(0, 5), f"h{i}", u))
        truth[reg] = kind
    return sim, truth


def faults(seed):
    rng = random.Random(seed)
    held = []

    def f(packets):
        nonlocal held
        out, held = held, []
        for p in packets:
            x = rng.random()
            if x < 0.02:
                continue
            if x < 0.04:
                out += [p, dict(p)]
            elif x < 0.06:
                held.append(p)
            else:
                out.append(p)
        return out
    return f


def outcome(r, vid):
    """What the pipeline did for one vehicle: dispatched, review, callback or none."""
    best = "none"
    for inc in r.incidents_of(vid):
        st = [o["status"] for o in r.orders_of(inc["incident_id"])]
        if "assigned" in st:
            return "dispatched"
        if inc["severity"] == "review":
            best = "review"
        elif inc["severity"] == "false_alarm" and best == "none":
            best = "callback"
    return best


def naive_tap(f, fired):
    """Wraps the fault function and records the vehicles a naive rule would send an ambulance to:
    any packet with |accel| above 4 g, or any panic press."""
    def g(packets):
        out = f(packets)
        for p in out:
            if (p["ax"] ** 2 + p["ay"] ** 2 + p["az"] ** 2) ** 0.5 > 4 or p["emergency_status"]:
                fired.add(p["vehicle_reg"])
        return out
    return g


def holdout(seeds=range(101, 111), seconds=260):
    counts, lat, background = {}, [], 0
    naive = {"crash": 0, "panic": 0, "false": 0}
    for sd in seeds:
        sim, truth = make_sim(sd)
        fired = set()
        r = run([], seconds, sim=sim, faults=naive_tap(faults(sd), fired), mode="candidates")
        for vid in fired:
            kind = truth.get(vid)
            if kind in ("crash", "rollover"):
                naive["crash"] += 1
            elif kind == "panic":
                naive["panic"] += 1
            else:
                naive["false"] += 1
        background += sum(i["vehicle_id"] not in truth for i in r.incidents)
        for vid, kind in truth.items():
            oc = outcome(r, vid)
            counts.setdefault(kind, {}).setdefault(oc, 0)
            counts[kind][oc] += 1
            if oc == "dispatched" and kind != "panic":
                inc = next(i for i in r.incidents_of(vid) if "assigned" in
                           [o["status"] for o in r.orders_of(i["incident_id"])])
                o = next(o for o in r.orders_of(inc["incident_id"]) if o["status"] == "assigned")
                lat.append(o["dispatched_ts"] - inc["timeline"]["impact_ts"])
    n = lambda k, *ocs: sum(counts.get(k, {}).get(o, 0) for o in ocs)
    tot = lambda k: sum(counts.get(k, {}).values())
    m = {
        "runs": len(seeds),
        "crash_dispatched": n("crash", "dispatched") + n("rollover", "dispatched"),
        "crash_total": tot("crash") + tot("rollover"),
        "panic_escalated": n("panic", "dispatched", "review"),
        "panic_dispatched": n("panic", "dispatched"),
        "panic_total": tot("panic"),
        "accidental_callback": n("accidental", "callback", "none"),
        "accidental_total": tot("accidental"),
        "quiet_negatives": n("pothole", "none") + n("brake", "none"),
        "negatives_total": tot("pothole") + tot("brake"),
        "background_incidents": background,
        "naive": naive,
        "false_ambulances": sum(counts.get(k, {}).get("dispatched", 0)
                                for k in ("accidental", "pothole", "brake")) + background,
        "crash_dispatch_ms_max": max(lat) if lat else None,
        "detail": counts,
    }
    return m


def compare(m):
    """Side-by-side of the naive rule (ambulance on any packet over 4 g or any panic press) and the pipeline."""
    n = m["naive"]
    rows = [("crashes and rollovers caught", f"{n['crash']}/{m['crash_total']}", f"{m['crash_dispatched']}/{m['crash_total']}"),
            ("genuine panics caught", f"{n['panic']}/{m['panic_total']}", f"{m['panic_escalated']}/{m['panic_total']}"),
            ("false ambulances", str(n["false"]), str(m["false_ambulances"]))]
    out = [f"  {'same held-out stream':<32}{'naive g>4 rule':>16}{'GoldenHour':>12}"]
    out += [f"  {a:<32}{b:>16}{c:>12}" for a, b, c in rows]
    return "\n".join(out)


def render(m):
    r = lambda a, b: f"{m[a]}/{m[b]} ({m[a] / m[b]:.0%})" if m[b] else "-"
    return "\n".join([
        f"Held-out check ({m['runs']} unseen seeds, randomised events, 2% drop / 2% duplicate / 2% late packets)",
        f"  crashes and rollovers dispatched   {r('crash_dispatched', 'crash_total')}",
        f"  genuine panics escalated           {r('panic_escalated', 'panic_total')}  "
        f"(dispatched {m['panic_dispatched']}, rest to operator review)",
        f"  accidental presses, no ambulance   {r('accidental_callback', 'accidental_total')}",
        f"  potholes and hard brakes quiet     {r('quiet_negatives', 'negatives_total')}",
        f"  incidents from background traffic  {m['background_incidents']}",
        f"  slowest crash impact->dispatch     {m['crash_dispatch_ms_max']} ms (sim time)",
        "",
        "Naive rule vs GoldenHour (false ambulances: potholes, hard brakes, accidental presses, background traffic)",
        compare(m),
    ])


if __name__ == "__main__":
    print(render(holdout()))
