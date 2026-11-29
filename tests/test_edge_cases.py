"""Edge cases across normalizer, triage, detector and dispatcher."""
import pytest

from gh.detector import Detector, severity, triage
from gh.dispatcher import Dispatcher
from gh.normalizer import Normalizer

NOW = 1_764_290_000_000


def raw(seq=1, ts=NOW, **kw):
    p = {"imei": "861234050001234", "vehicle_reg": "KA01F4521", "vehicle_type": "bus", "packet_type": "NR",
         "frame_no": seq, "device_ts": ts, "lat": 12.9352, "lat_dir": "N", "lon": 77.6245, "lon_dir": "E",
         "speed": 38.5, "heading": 112, "ign": 1, "main_pwr": 1, "emergency_status": 0, "tamper": "C",
         "ax": 0.02, "ay": -0.11, "az": 1.01, "tilt": 3.0, "gsm": 24, "route_id": "500D", "src": "ais140-sim"}
    p.update(kw)
    return p


def clean(ts, speed, ax=0.0, ay=0.0, az=1.0, tilt=0.0, vid="V1", **kw):
    p = {"schema": "gh.telemetry.v1", "vehicle_id": vid, "vehicle_type": "truck", "source": "ais140-sim",
         "ts": ts, "ingest_ts": ts, "seq": ts, "lat": 12.9, "lon": 77.6, "speed_kmph": speed,
         "heading_deg": 0, "ignition": True, "main_power": True, "panic": False,
         "accel_g": {"x": ax, "y": ay, "z": az}, "tilt_deg": tilt, "route_id": None, "packet_type": "NR"}
    p.update(kw)
    return p


def feed(det, seq):
    incs = []
    for p in seq:
        _, i = det.process(p, p["ts"])
        incs += i
    return incs


# normalizer: garbled input

@pytest.mark.parametrize("garbage", [None, 42, "GARBLED$$FRAME", b"\x00\x01", 3.14, True, ()])
def test_non_object_payloads_are_dropped_and_counted(garbage):
    n = Normalizer()
    assert n.process(garbage, NOW) == []
    assert n.dropped == {"not_json_object": 1}


def test_empty_object_and_empty_batch():
    n = Normalizer()
    assert n.process({}, NOW) == []
    assert n.process([], NOW) == []
    assert sum(n.dropped.values()) == 1


@pytest.mark.parametrize("field,value,reason", [
    ("lat", "12.9N", "missing_coords"),
    ("lon", None, "missing_coords"),
    ("lat", 91.0, "bad_coords"),
    ("lon", -181.0, "bad_coords"),
    ("speed", "fast", "bad_speed"),
    ("speed", -5, "bad_speed"),
    ("speed", 900, "bad_speed"),
    ("device_ts", "yesterday", "bad_ts"),
    ("ax", "boom", "bad_accel"),
    ("az", 250, "bad_accel"),
    ("tilt", 720, "bad_tilt"),
    ("tilt", "sideways", "bad_tilt"),
    ("vehicle_reg", "", "missing_vehicle_id"),
    ("vehicle_reg", "  ", "missing_vehicle_id"),
    ("vehicle_reg", "KA01\x07", "bad_vehicle_id"),
])
def test_corrupted_field_is_rejected_with_reason(field, value, reason):
    n = Normalizer()
    assert n.process(raw(**{field: value}), NOW) == []
    assert n.dropped.get(reason) == 1


def test_null_island_gps_is_rejected():
    n = Normalizer()
    assert n.process(raw(lat=0.0, lon=0.0), NOW) == []
    assert n.dropped["bad_coords"] == 1


def test_missing_gps_fix_is_not_forwarded_but_next_fix_is():
    n = Normalizer()
    nofix = raw(1)
    del nofix["lat"], nofix["lon"]
    assert n.process(nofix, NOW) == []
    out = n.process(raw(2, ts=NOW + 1000), NOW + 1000)
    assert len(out) == 1 and out[0][2]["lat"] == 12.9352


def test_southern_and_western_hemisphere_flags_flip_sign():
    p = n_out(raw(lat_dir="S", lon_dir="W"))
    assert p["lat"] < 0 and p["lon"] < 0


def n_out(r):
    return Normalizer().process(r, NOW)[0][2]


def test_missing_speed_is_kept_as_none():
    r = raw()
    del r["speed"]
    assert n_out(r)["speed_kmph"] is None


def test_bad_packet_in_batch_does_not_poison_good_ones():
    n = Normalizer()
    out = n.process([raw(1), "junk", raw(2, ts=NOW + 1000, lat="x"), raw(3, ts=NOW + 2000)], NOW + 2000)
    assert [o[2]["seq"] for o in out] == [1, 3]
    assert n.dropped == {"not_json_object": 1, "missing_coords": 1}


def test_operator_message_without_action_is_dropped():
    n = Normalizer()
    assert n.process({"kind": "operator", "incident_id": "INC-1"}, NOW) == []
    assert n.dropped["bad_operator_action"] == 1


# normalizer: duplicates and ordering

def test_exact_duplicate_is_dropped_once_per_repeat():
    n = Normalizer()
    assert len(n.process(raw(5), NOW)) == 1
    assert n.process(raw(5), NOW) == [] and n.process(raw(5), NOW) == []
    assert n.dropped["duplicate"] == 2


def test_same_frame_number_from_two_vehicles_is_not_a_duplicate():
    n = Normalizer()
    assert len(n.process(raw(5), NOW)) == 1
    assert len(n.process(raw(5, vehicle_reg="KA02ZZ0001"), NOW)) == 1


def test_out_of_order_packets_are_marked_late_and_do_not_move_the_clock():
    n = Normalizer()
    seqs = [(1, 0), (3, 2000), (2, 1000), (4, 3000)]
    out = [n.process(raw(s, ts=NOW + t), NOW + 5000)[0][2] for s, t in seqs]
    assert [bool(p.get("late")) for p in out] == [False, False, True, False]
    assert n.last_ts["KA01F4521"] == NOW + 3000


def test_late_packet_is_still_forwarded_downstream():
    n = Normalizer()
    n.process(raw(2, ts=NOW + 2000), NOW + 3000)
    out = n.process(raw(1, ts=NOW + 1000), NOW + 3000)
    assert len(out) == 1 and out[0][2]["late"] is True


# triage scoring

def test_moving_vs_stopped_panic_differs_by_stopped_bonus():
    moving, _ = triage(40.0, 0, 0, False, 1, 0, False)
    stopped, why = triage(0.0, 0, 0, False, 1, 0, False)
    assert round(stopped - moving, 2) == 0.20 and "vehicle stopped" in why


def test_unknown_speed_is_not_treated_as_stopped():
    score, why = triage(None, None, 0, False, 1, 0, False)
    assert score == 0.10 and why == []


def test_off_route_tiers():
    assert triage(30, 50, 0, False, 1, 0, False)[0] == 0.10
    assert triage(30, 150, 0, False, 1, 0, False)[0] == 0.22
    assert triage(30, 500, 0, False, 1, 0, False)[0] == 0.35


def test_night_adds_fifteen_points():
    day, _ = triage(30, 0, 0, False, 1, 0, False)
    night, why = triage(30, 0, 0, True, 1, 0, False)
    assert round(night - day, 2) == 0.15 and "night hours" in why


def test_tamper_alone_reaches_review_and_with_stop_is_critical():
    s, why = triage(30, 0, 0, False, 1, 0, True)
    assert s == 0.40 and severity(s) == "review" and "tamper or power cut" in why
    s, _ = triage(0.0, 0, 0, False, 1, 0, True)
    assert s == 0.60 and severity(s) == "review"
    s, _ = triage(0.0, 0, 0, True, 1, 0, True)
    assert s == 0.75 and severity(s) == "critical"


def test_app_sos_adds_thirty_points():
    base, _ = triage(30, 0, 0, False, 1, 0, False)
    app, why = triage(30, 0, 0, False, 1, 0, False, app_sos=True)
    assert round(app - base, 2) == 0.30 and "passenger app SOS" in why


def test_score_is_capped_at_one():
    s, _ = triage(0.0, 1000, 600, True, 9, 60, True, True)
    assert s == 1.0


def test_hold_under_three_seconds_does_not_count():
    assert triage(30, 0, 0, False, 1, 2.9, False)[0] == 0.10
    assert triage(30, 0, 0, False, 1, 3.0, False)[0] == 0.25


def test_repeated_presses_in_detector_escalate_and_old_presses_expire():
    d = Detector()
    base = dict(vehicle_type="bus", sim_hour=14.0)
    feed(d, [clean(NOW + i * 1000, 30, **base) for i in range(2)])
    seq = []
    t = NOW + 2000
    for _ in range(3):  # three presses with a release in between
        seq.append(clean(t, 30, panic=True, packet_type="EA", **base))
        seq.append(clean(t + 1000, 30, **base))
        t += 2000
    incs = feed(d, seq)
    assert incs[-1]["severity"] in ("review", "critical")
    assert any("3 presses" in r for r in incs[-1]["reasons"])
    assert len({i["incident_id"] for i in incs}) == 1
    # a press 90 s later only counts as one press again
    later = feed(d, [clean(t + 90_000, 30, panic=True, packet_type="EA", **base)])
    assert all("presses" not in r for i in later for r in i["reasons"])


def test_tamper_packet_then_panic_raises_severity():
    d = Detector()
    base = dict(vehicle_type="bus", sim_hour=14.0)
    feed(d, [clean(NOW, 30, **base), clean(NOW + 1000, 30, packet_type="TA", main_power=False, **base)])
    incs = feed(d, [clean(NOW + 2000, 30, panic=True, packet_type="EA", **base)])
    assert incs and "tamper or power cut" in incs[0]["reasons"]
    assert incs[0]["severity"] == "review"


def test_night_panic_uses_sim_hour_boundaries():
    for hour, night in ((21.9, False), (22.0, True), (4.9, True), (5.0, False)):
        incs = feed(Detector(), [clean(NOW, 30, panic=True, packet_type="EA", sim_hour=hour)])
        assert any("night hours" in r for r in incs[0]["reasons"]) is night


def test_panic_off_route_is_scored_from_the_route_polyline():
    d = Detector()
    on = feed(d, [clean(NOW, 30, panic=True, packet_type="EA", route_id="500D", sim_hour=14.0, lat=12.99, lon=77.5, vid="A")])
    assert on and any("off route" in r for r in on[0]["reasons"])


def test_app_sos_each_press_counts_as_a_fresh_press():
    d = Detector()

    def sos(t):
        return clean(t, None, panic=True, source="sos-app", packet_type="EA", sim_hour=14.0, vehicle_type="bus")

    incs = feed(d, [sos(NOW), sos(NOW + 5000), sos(NOW + 10000)])
    assert incs[-1]["severity"] == "critical"
    assert any("3 presses" in r for r in incs[-1]["reasons"])
    assert len({i["incident_id"] for i in incs}) == 1


# detector: crash, rollover, pothole

def test_rollover_below_threshold_is_ignored_and_at_threshold_fires():
    assert feed(Detector(), [clean(NOW, 30), clean(NOW + 1000, 25, tilt=59.9)]) == []
    incs = feed(Detector(), [clean(NOW, 30), clean(NOW + 1000, 25, tilt=60.0)])
    assert incs[0]["type"] == "rollover"


def test_rollover_with_heavy_impact_under_four_g_still_detected():
    d = Detector()
    incs = feed(d, [clean(NOW, 50), clean(NOW + 1000, 15, ax=3.9, tilt=85.0)])
    assert len(incs) == 1 and incs[0]["type"] == "rollover" and incs[0]["severity"] == "critical"
    assert incs[0]["confidence"] > 0.7


def test_crash_just_below_peak_threshold_is_not_a_crash():
    d = Detector()
    seq = [clean(NOW + i * 1000, 60) for i in range(3)] + [clean(NOW + 3000, 10, ax=-3.7), clean(NOW + 4000, 0)]
    assert feed(d, seq) == []


def test_crash_with_small_speed_drop_is_ignored():
    d = Detector()
    seq = [clean(NOW + i * 1000, 60) for i in range(3)] + [clean(NOW + 3000, 45, ax=-6.0), clean(NOW + 4000, 40)]
    assert feed(d, seq) == []


def test_pothole_at_high_speed_leaves_no_incident_and_flags_impact():
    d = Detector()
    out = [d.process(clean(NOW + i * 1000, 70, az=6.5 if i == 5 else 1.0), NOW + i * 1000) for i in range(12)]
    assert [i for _, incs in out for i in incs] == []
    assert out[5][0]["harsh"] == "impact"


def test_second_crash_after_cooldown_is_reported():
    d = Detector()
    first = feed(d, [clean(NOW, 60), clean(NOW + 1000, 10, ax=-6.0)])
    t = NOW + 130_000
    second = feed(d, [clean(t, 60), clean(t + 1000, 10, ax=-6.0)])
    assert len(first) == 1 and len(second) == 1
    assert first[0]["incident_id"] != second[0]["incident_id"]


def test_crash_zone_and_occupant_estimate():
    d = Detector()
    bus = feed(d, [clean(NOW, 60, vehicle_type="bus"), clean(NOW + 1000, 10, ax=-6.0, vehicle_type="bus")])
    assert bus[0]["occupants_est"] == 38
    d2 = Detector()
    cab = feed(d2, [clean(NOW, 60, vehicle_type="cab"), clean(NOW + 1000, 10, ax=-6.0, vehicle_type="cab")])
    assert cab[0]["occupants_est"] == 3
    other = feed(Detector(), [clean(NOW, 60, vehicle_type="tuk"), clean(NOW + 1000, 10, ax=-6.0, vehicle_type="tuk")])
    assert other[0]["occupants_est"] == 2


def test_missing_speed_after_spike_uses_last_known_speed():
    d = Detector()
    feed(d, [clean(NOW, 60), clean(NOW + 1000, 60)])
    out, incs = d.process(clean(NOW + 2000, None, ax=-6.0), NOW + 2000)
    assert incs == [] and out["harsh"] == "impact"


def test_duplicate_late_packet_cannot_trigger_rollover():
    d = Detector()
    feed(d, [clean(NOW, 30), clean(NOW + 1000, 30)])
    _, incs = d.process(clean(NOW - 3000, 10, tilt=80.0, late=True), NOW)
    assert incs == []


# dispatcher

def amb(vid, lat, lon, ts):
    return {"vehicle_id": vid, "vehicle_type": "ambulance", "ts": ts, "lat": lat, "lon": lon, "speed_kmph": 0.0}


def inc(iid, occ, impact=NOW, lat=12.95, lon=77.60, sev="critical", typ="crash"):
    return {"incident_id": iid, "vehicle_id": "V-" + iid, "vehicle_type": "bus", "type": typ, "severity": sev,
            "confidence": 0.9, "reasons": [], "lat": lat, "lon": lon, "zone": None, "occupants_est": occ,
            "timeline": {"impact_ts": impact, "detected_ts": impact, "confirmed_ts": None}}


def one_ambulance():
    d = Dispatcher()
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW))
    return d


def test_people_on_board_get_the_only_ambulance_first():
    d = one_ambulance()
    d.ambs["AMB-A"]["busy"] = True
    for iid, occ, dt in (("INC-CAB", 3, 0), ("INC-BUS", 38, 500), ("INC-TRUCK", 2, 1000)):
        assert d.on_incident(inc(iid, occ, NOW + dt), NOW + dt)[0][2]["status"] == "no_unit"
    d.ambs["AMB-A"]["busy"] = False
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW + 2000))
    out = d.tick(NOW + 2000)
    assigned = [o[2] for o in out if o[2]["status"] == "assigned"]
    assert [o["incident_id"] for o in assigned] == ["INC-BUS"]
    assert "first of 3 waiting by people on board (38)" in assigned[0]["reason"]


def test_equal_occupants_oldest_incident_goes_first():
    d = one_ambulance()
    d.ambs["AMB-A"]["busy"] = True
    d.on_incident(inc("INC-LATE", 3, NOW + 5000), NOW + 5000)
    d.on_incident(inc("INC-EARLY", 3, NOW), NOW + 5000)
    d.ambs["AMB-A"]["busy"] = False
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW + 6000))
    out = [o[2] for o in d.tick(NOW + 6000) if o[2]["status"] == "assigned"]
    assert [o["incident_id"] for o in out] == ["INC-EARLY"]


def test_waiting_incident_is_served_when_a_unit_frees_up_later():
    d = Dispatcher()
    first = d.on_incident(inc("INC-1", 3), NOW)
    assert first[0][2]["status"] == "no_unit" and first[0][2]["ambulance_id"] is None
    assert d.on_incident(inc("INC-1", 3), NOW + 1) == []
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW + 5000))
    out = d.tick(NOW + 5000)
    assert out[0][2]["status"] == "assigned" and out[0][2]["ambulance_id"] == "AMB-A"


def test_stale_ambulance_position_is_not_dispatched():
    d = Dispatcher()
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW))
    d.on_telemetry({"vehicle_id": "BUS", "vehicle_type": "bus", "ts": NOW + 40_000, "lat": 12.9, "lon": 77.6,
                    "speed_kmph": 30.0})
    assert d.on_incident(inc("INC-1", 3, NOW + 40_000), NOW + 40_000)[0][2]["status"] == "no_unit"


def test_stuck_ambulance_reassigned_at_sixty_seconds_not_before():
    d = Dispatcher()
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW))
    d.on_telemetry(amb("AMB-B", 13.05, 77.70, NOW))
    d.on_incident(inc("INC-1", 3), NOW)
    seen = []
    for s in range(1, 66):
        t = NOW + s * 1000
        d.on_telemetry(amb("AMB-A", 12.951, 77.601, t))
        d.on_telemetry(amb("AMB-B", 13.05, 77.70, t))
        for o in d.tick(t):
            seen.append((s, o[2]))
    assert len(seen) == 1
    s, o = seen[0]
    assert 59 <= s <= 61
    assert o["status"] == "reassigned" and o["ambulance_id"] == "AMB-B"
    assert "AMB-A did not move for 60 s" in o["reason"]


def test_stuck_ambulance_with_no_replacement_reports_no_unit():
    d = one_ambulance()
    d.on_incident(inc("INC-1", 3), NOW)
    out = []
    for s in range(1, 70):
        t = NOW + s * 1000
        d.on_telemetry(amb("AMB-A", 12.951, 77.601, t))
        out += [o[2] for o in d.tick(t)]
    assert [o["status"] for o in out] == ["no_unit"]


def test_moving_ambulance_is_never_reassigned():
    d = Dispatcher()
    d.on_telemetry(amb("AMB-A", 12.951, 77.601, NOW))
    d.on_telemetry(amb("AMB-B", 13.05, 77.70, NOW))
    d.on_incident(inc("INC-1", 3), NOW)
    out = []
    for s in range(1, 90):
        t = NOW + s * 1000
        d.on_telemetry(amb("AMB-A", 12.951 - 0.0002 * min(s, 8), 77.601, t))
        d.on_telemetry(amb("AMB-B", 13.05, 77.70, t))
        out += [o[2]["status"] for o in d.tick(t)]
    assert "reassigned" not in out and out[0] == "enroute"


def test_review_incident_does_not_take_an_ambulance_until_approved():
    d = one_ambulance()
    assert d.on_incident(inc("INC-1", 3, sev="review", typ="panic"), NOW) == []
    assert d.tick(NOW + 1000) == []
    out = d.on_control({"incident_id": "INC-1", "action": "approve"}, NOW + 2000)
    assert out[0][2]["status"] == "assigned" and out[0][2]["reason"] == "approved by operator"


def test_ack_does_not_dispatch_and_unknown_incident_is_ignored():
    d = one_ambulance()
    d.on_incident(inc("INC-1", 3, sev="review", typ="panic"), NOW)
    assert d.on_control({"incident_id": "INC-1", "action": "ack"}, NOW) == []
    assert d.on_control({"incident_id": "INC-404", "action": "approve"}, NOW) == []


def test_lower_severity_update_does_not_downgrade_dispatched_incident():
    d = one_ambulance()
    d.on_incident(inc("INC-1", 3), NOW)
    assert d.on_incident(inc("INC-1", 3, sev="false_alarm", typ="panic"), NOW + 1000) == []
    assert d.inc["INC-1"]["inc"]["severity"] == "critical"


def test_invalid_incident_messages_are_ignored():
    d = one_ambulance()
    assert d.on_incident({"severity": "critical"}, NOW) == []
    assert d.on_incident({"incident_id": "X", "severity": "apocalyptic"}, NOW) == []
    assert d.handle("critical", None, "not a dict", NOW) == []
    assert d.handle("hotspots", None, {"a": 1}, NOW) == []


def test_order_nearest_hospital_is_trauma_and_police_assigned():
    d = one_ambulance()
    o = d.on_incident(inc("INC-1", 3), NOW)[0][2]
    assert o["hospital"]["trauma"] is True
    assert o["police_unit"] and "ambulance" not in o["notify"]
    assert o["notify"][0] == "control_room" and o["eta_s"] > 0
