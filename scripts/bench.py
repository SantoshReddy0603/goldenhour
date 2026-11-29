"""Throughput of normalizer -> detector -> dispatcher in one process, one core, no broker.

usage: python scripts/bench.py [--copies 28] [--seconds 120]
Records the background fleet for --seconds, then copies every vehicle --copies times under new ids
(about 30 x copies vehicles at 1 packet/s) and times all three stages on every packet."""
import argparse
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline"))

from gh.detector import Detector  # noqa: E402
from gh.dispatcher import Dispatcher  # noqa: E402
from gh.normalizer import Normalizer  # noqa: E402
from gh.simulator import Sim  # noqa: E402

T0 = 1_764_290_000_000

ap = argparse.ArgumentParser()
ap.add_argument("--copies", type=int, default=28)
ap.add_argument("--seconds", type=int, default=120)
a = ap.parse_args()

sim = Sim(["background"], seed=3)
ticks = [[p for p in sim.tick(T0 + n * 1000) if p["vehicle_type"] != "ambulance"] for n in range(a.seconds)]
vehicles = {p["vehicle_reg"] for p in ticks[0]}
norm, det, disp = Normalizer(), Detector(), Dispatcher()
per_tick, n_pkt, incidents = [], 0, 0
start = time.perf_counter()
for n, tick in enumerate(ticks):
    t = T0 + n * 1000
    w = time.perf_counter()
    for c in range(a.copies):
        for p in tick:
            raw = dict(p, vehicle_reg=f"{p['vehicle_reg']}-{c}", imei=f"{p['imei']}{c:02d}")
            for topic, _, clean in norm.process(raw, t):
                if topic != "clean":
                    continue
                disp.handle("clean", None, clean, t)
                for tp, _, v in det.handle("clean", None, clean, t):
                    if tp == "candidates":
                        incidents += 1
                        disp.handle("candidates", None, v, t)
            n_pkt += 1
    disp.tick(t)
    per_tick.append(time.perf_counter() - w)
total = time.perf_counter() - start
us = [x / (len(vehicles) * a.copies) * 1e6 for x in per_tick]
print(f"vehicles {len(vehicles) * a.copies}, packets {n_pkt}, incidents {incidents}")
print(f"throughput {n_pkt / total:,.0f} packets/s on one core (all three stages)")
print(f"per packet p50 {statistics.median(us):.0f} us, worst tick {max(per_tick) * 1000:.0f} ms "
      f"for {len(vehicles) * a.copies} packets (budget 1000 ms at 1 Hz)")
