"""Seeded property checks over the simulator: ordinary traffic must never raise an incident."""
import pytest

from gh.detector import Detector
from gh.normalizer import Normalizer
from gh.simulator import Sim

from harness import T0, run

SEEDS = [1, 2, 3, 5, 8]


@pytest.mark.parametrize("seed", SEEDS)
def test_background_traffic_raises_no_incident_and_no_order(seed):
    r = run([], 100, seed=seed, background=True)
    assert r.clean, "simulator produced no telemetry"
    assert r.incidents == []
    assert r.orders == []


@pytest.mark.parametrize("seed", SEEDS)
def test_background_traffic_only_has_routine_telemetry(seed):
    norm, det = Normalizer(), Detector()
    sim = Sim([], background=True, seed=seed)
    harsh = 0
    for n in range(80):
        t = T0 + n * 1000
        for pkt in sim.tick(t):
            for _, _, c in norm.process(pkt, t):
                for topic, _, v in det.handle("clean", None, c, t):
                    assert topic == "enriched"
                    harsh += v["harsh"] == "impact"
    assert norm.dropped == {}
    assert harsh == 0


@pytest.mark.parametrize("seed", [1, 4, 9])
def test_same_seed_is_reproducible(seed):
    a = [p for n in range(30) for p in Sim([], seed=seed).tick(T0 + n * 1000)][:50]
    b = [p for n in range(30) for p in Sim([], seed=seed).tick(T0 + n * 1000)][:50]
    assert a == b


def test_different_seeds_give_different_fleets():
    regs = [{p["vehicle_reg"] for p in Sim([], seed=s).tick(T0)} for s in (1, 2, 3)]
    assert regs[0] != regs[1] or regs[1] != regs[2]


@pytest.mark.parametrize("seed", [2, 6, 11])
def test_scripted_scenarios_over_background_never_dispatch_for_background_vehicles(seed):
    r = run(["all"], 200, seed=seed)
    scripted = {"KA51D8812", "KA01F4521", "KA57F3390", "KA01G7745", "KA03AB1290"}
    assert {i["vehicle_id"] for i in r.incidents} <= scripted
    assert {o["vehicle_id"] for o in r.orders if o["vehicle_id"]} <= scripted


@pytest.mark.parametrize("seed", [2, 6, 11])
def test_pothole_scenario_stays_quiet_for_every_seed(seed):
    r = run(["s5"], 120, offsets={"s5": 5}, seed=seed)
    assert r.incidents_of("KA03AB1290") == []
    assert any(e["vehicle_id"] == "KA03AB1290" and e["harsh"] == "impact" for e in r.enriched)


@pytest.mark.parametrize("seed", [2, 6, 11])
def test_crash_scenario_detected_exactly_once_for_every_seed(seed):
    r = run(["s1"], 90, offsets={"s1": 5}, seed=seed)
    crashes = [i for i in r.incidents_of("KA51D8812") if i["type"] == "crash"]
    assert len(crashes) == 1
