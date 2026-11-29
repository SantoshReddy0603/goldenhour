import pytest

from harness import run

S1, S2, S3, S4, S5 = "KA51D8812", "KA01F4521", "KA57F3390", "KA01G7745", "KA03AB1290"


@pytest.mark.parametrize("mode", ["split", "candidates"])
def test_s1_night_crash_dispatches(mode):
    r = run(["s1"], 90, offsets={"s1": 5}, mode=mode)
    inc = [i for i in r.incidents_of(S1) if i["type"] == "crash"]
    assert len(inc) == 1 and inc[0]["severity"] == "critical"
    assert inc[0]["zone"] == "NH44-07"
    assert any("night" in x for x in inc[0]["reasons"])
    orders = r.orders_of(inc[0]["incident_id"])
    first = orders[0]
    assert first["status"] == "assigned" and first["ambulance_id"].startswith("AMB-108")
    assert first["hospital"]["trauma"] and first["police_unit"]
    assert first["dispatched_ts"] - inc[0]["timeline"]["impact_ts"] < 1000
    assert any(o["status"] == "enroute" for o in orders)
    assert orders[-1]["confirmed_ts"] is not None


def test_s2_panic_deviation_critical_with_police():
    r = run(["s2"], 175, offsets={"s2": 2})
    inc = r.incidents_of(S2)
    crit = [i for i in inc if i["severity"] == "critical"]
    assert crit and crit[0]["type"] == "panic"
    assert any("off route" in x for x in crit[0]["reasons"])
    o = r.orders_of(crit[0]["incident_id"])[0]
    assert o["status"] == "assigned" and o["police_unit"]


def test_s3_accidental_panic_is_false_alarm():
    r = run(["s3"], 60, offsets={"s3": 2})
    inc = r.incidents_of(S3)
    assert len(inc) == 1 and inc[0]["severity"] == "false_alarm"
    orders = r.orders_of(inc[0]["incident_id"])
    assert [o["status"] for o in orders] == ["callback"]
    assert orders[0]["ambulance_id"] is None
    assert not any(o["status"] == "assigned" for o in r.orders)


def test_s4_stuck_ambulance_is_reassigned():
    r = run(["s4"], 120, offsets={"s4": 5})
    inc = r.incidents_of(S4)[0]
    orders = r.orders_of(inc["incident_id"])
    st = [o["status"] for o in orders]
    assert st[0] == "assigned" and "reassigned" in st
    re = next(o for o in orders if o["status"] == "reassigned")
    assert re["ambulance_id"] != orders[0]["ambulance_id"]
    assert re["dispatched_ts"] - orders[0]["dispatched_ts"] >= 60000
    assert orders[-1]["status"] == "enroute" and orders[-1]["ambulance_id"] == re["ambulance_id"]


def test_s5_pothole_makes_no_incident():
    r = run(["s5"], 70, offsets={"s5": 2})
    assert not r.incidents_of(S5)
    assert not r.orders
    assert any(e["vehicle_id"] == S5 and e["harsh"] == "impact" for e in r.enriched)


def test_background_is_quiet():
    r = run(["background"], 40)
    assert not r.incidents and not r.orders
    assert len({c["vehicle_id"] for c in r.clean}) >= 36
    assert all(e["cell"] and len(e["cell"]) == 6 for e in r.enriched)


def test_scorecard_is_perfect():
    from harness import scorecard
    m, _ = scorecard(seeds=range(1, 4))
    assert m["precision"] == 1.0 and m["recall"] == 1.0 and m["false_alarm_suppression"] == 1.0
    assert m["background_incidents"] == 0 and m["pothole_incidents"] == 0
    assert m["events"] == 9 and m["compute_ms_p95"] < 1000
    assert m["packets"] > 1000 and m["incidents_total"] < m["packets"] / 100


def test_holdout_unseen_events():
    from holdout import holdout
    m = holdout(seeds=range(101, 106))
    assert m["crash_dispatched"] >= 0.9 * m["crash_total"]
    assert m["panic_escalated"] == m["panic_total"]
    assert m["accidental_callback"] == m["accidental_total"]
    assert m["quiet_negatives"] == m["negatives_total"] and m["background_incidents"] == 0
    assert m["crash_dispatch_ms_max"] < 3000


def test_naive_rule_sends_more_false_ambulances():
    from holdout import holdout
    m = holdout(seeds=[101, 102])
    assert m["naive"]["false"] > m["false_ambulances"] == 0
    assert m["naive"]["panic"] >= m["panic_escalated"] >= 1
