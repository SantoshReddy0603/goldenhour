"""Runs simulator -> normalizer -> detector -> dispatcher in one process on virtual time."""
import time

from gh.detector import Detector
from gh.dispatcher import Dispatcher
from gh.normalizer import Normalizer
from gh.scorecard import merge, render, score, summary
from gh.simulator import Sim

T0 = 1_764_290_000_000


class Result:
    def __init__(self):
        self.clean, self.enriched, self.incidents, self.orders = [], [], [], []
        self.compute_ms = []  # wall time per tick that produced a first dispatch

    def incidents_of(self, vid):
        return [i for i in self.incidents if i["vehicle_id"] == vid]

    def orders_of(self, iid):
        return [o for o in self.orders if o["incident_id"] == iid]


def run(scenarios, seconds, offsets=None, mode="split", background=True, control=None, alerts=False, seed=7,
        sim=None, faults=None):
    """mode: 'split' routes candidates by severity like the Split utility, 'candidates' feeds them all.
    control: {second: message} operator actions injected at that second.
    sim: a prepared Sim to use instead of building one; faults: f(packets) -> packets applied every tick."""
    sim = sim or Sim(scenarios, background=background, offsets=offsets, seed=seed)
    norm, det, disp = Normalizer(), Detector(), Dispatcher()
    res = Result()
    for n in range(seconds):
        t = T0 + n * 1000
        wall = time.perf_counter()
        outs = []
        packets = sim.tick(t)
        for raw in faults(packets) if faults else packets:
            for topic, _, clean in norm.process(raw, t):
                if topic != "clean":
                    continue
                res.clean.append(clean)
                disp.handle("clean", None, clean, t)
                for tp, _, v in det.handle("clean", None, clean, t):
                    if tp == "enriched":
                        res.enriched.append(v)
                    else:
                        res.incidents.append(v)
                        short = "candidates" if mode == "candidates" else \
                            "critical" if v["severity"] == "critical" else "review"
                        outs += disp.handle(short, None, v, t)
        if control and n in control:
            outs += disp.handle("clean", None, control[n], t)
        outs += disp.tick(t)
        if any(o[2]["status"] == "assigned" for o in outs):
            res.compute_ms.append((time.perf_counter() - wall) * 1000)
        for _, _, order in outs:
            res.orders.append(order)
            sim.on_order(order)
    res.disp = disp
    return res


def scorecard(seeds=range(1, 6), seconds=200):
    """All five scenarios over background traffic, once per seed; returns (summary, text)."""
    runs = [run(["all"], seconds, seed=sd) for sd in seeds]
    total = merge([score(r.incidents, r.orders, len(r.clean)) for r in runs])
    m = summary(total, [x for r in runs for x in r.compute_ms])
    return m, render(m, len(runs))
