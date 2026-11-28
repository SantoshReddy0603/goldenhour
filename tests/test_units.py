import copy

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


# normalizer

def test_normalizer_maps_ais140():
    out = Normalizer().process(raw(), NOW + 150)
    t, key, p = out[0]
    assert t == "clean" and key == "KA01F4521"
    assert p["schema"] == "gh.telemetry.v1" and p["seq"] == 1 and p["ingest_ts"] == NOW + 150
    assert p["speed_kmph"] == 38.5 and p["panic"] is False and p["ignition"] is True
    assert p["accel_g"] == {"x": 0.02, "y": -0.11, "z": 1.01}


def test_normalizer_dedupes_by_vehicle_and_seq():
    n = Normalizer()
    assert len(n.process(raw(5), NOW)) == 1
    assert n.process(raw(5), NOW + 5) == []
    assert len(n.process(raw(6, ts=NOW + 1000), NOW)) == 1
    assert n.dropped["duplicate"] == 1


def test_normalizer_accepts_frame_reset_after_reboot():
    n = Normalizer()
    assert len(n.process(raw(1), NOW)) == 1
    assert len(n.process(raw(1, ts=NOW + 60000), NOW + 60000)) == 1


def test_normalizer_dedupe_is_bounded():
    n = Normalizer(dedupe_size=3)
    for i in range(1, 6):
        n.process(raw(i, ts=NOW + i * 1000), NOW)
    assert len(n.seen) == 3
    assert len(n.process(raw(1, ts=NOW + 1000), NOW)) == 1  # evicted, accepted again


def test_normalizer_flags_late_not_drops():
    n = Normalizer()
    n.process(raw(1, ts=NOW + 5000), NOW)
    out = n.process(raw(2, ts=NOW + 1000), NOW)
    assert out[0][0] == "clean" and out[0][2]["late"] is True
    assert "late" not in n.process(raw(3, ts=NOW + 6000), NOW)[0][2]


def test_normalizer_dlq_reasons():
    n = Normalizer()
    cases = [
        ("not json", "not_json_object"),
        ({"lat": 12.9, "lon": 77.6}, "missing_vehicle_id"),
        (raw(lat=None), "missing_coords"),
        (raw(lat=123.0), "bad_coords"),
        (raw(device_ts="yesterday"), "bad_ts"),
        (raw(speed=-5), "bad_speed"),
    ]
    for value, reason in cases:
        before = n.dropped.get(reason, 0)
        assert n.process(value, NOW) == []
        assert n.dropped[reason] == before + 1


def test_normalizer_sos_app_packet():
    out = Normalizer().process({"src": "sos-app", "vehicle_reg": "KA01F4521", "lat": 12.93, "lon": 77.62,
                                "device_ts": NOW, "note": "driver unwell"}, NOW)
    p = out[0][2]
    assert p["panic"] is True and p["source"] == "sos-app" and p["speed_kmph"] is None


def test_normalizer_condense_telematics_guess():
    out = Normalizer().process({"deviceId": "VEH-17", "timestamp": "2026-11-28T10:00:00Z",
                                "location": {"latitude": 12.97, "longitude": 77.59}, "speed": 41,
                                "ignition": "ON"}, NOW)
    p = out[0][2]
    assert p["vehicle_id"] == "VEH-17" and p["source"] == "condense-sim"
    assert p["lat"] == 12.97 and p["speed_kmph"] == 41.0 and p["ignition"] is True
    assert p["ts"] == 1795860000000


def test_normalizer_unknown_shape_goes_to_dlq():
    n = Normalizer()
    assert n.process({"foo": "bar", "id": "x"}, NOW) == []
    assert n.dropped["missing_coords"] == 1


def test_normalizer_passes_operator_actions_through():
    op = {"kind": "operator", "action": "approve", "incident_id": "INC-1", "operator": "op-1", "ts": NOW}
    assert Normalizer().process(op, NOW) == [("clean", "INC-1", op)]
    n = Normalizer()
    assert n.process({"kind": "operator", "action": "approve"}, NOW) == []


def test_detector_and_dispatcher_route_operator_messages():
    op = {"kind": "operator", "action": "dismiss", "incident_id": "INC-X-1"}
    assert Detector().handle("clean", None, op, NOW) == []
    d = dispatcher_with_ambs()
    d.on_incident(incident(sev="review", typ="panic"), NOW)
    assert d.handle("clean", None, op, NOW)[0][2]["status"] == "callback"


def test_normalizer_accepts_batches():
    outs = Normalizer().process([raw(1), raw(2, ts=NOW + 1000)], NOW)
    assert len(outs) == 2


# triage

def test_triage_thresholds():
    s, _ = triage(28.0, 10, 0, False, 1, 0, False)
    assert s == 0.10 and severity(s) == "false_alarm"
    s, _ = triage(0.0, 20, 25, False, 1, 0, False)
    assert s == 0.45 and severity(s) == "review"
    s, _ = triage(0.0, 450, 25, True, 1, 4, False)
    assert s == 1.0 and severity(s) == "critical"
    s, _ = triage(30.0, 10, 0, False, 3, 0, True)
    assert s == 0.70 and severity(s) == "critical"
    assert severity(0.4) == "review" and severity(0.39) == "false_alarm"


def test_triage_repeated_presses_raise_score():
    one, _ = triage(30.0, 0, 0, False, 1, 0, False)
    two, _ = triage(30.0, 0, 0, False, 2, 0, False)
    three, _ = triage(30.0, 0, 0, False, 3, 0, False)
    assert one < two < three


# detector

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


def test_detector_crash_rule():
    d = Detector()
    seq = [clean(NOW + i * 1000, 60) for i in range(3)] + [clean(NOW + 3000, 20, ax=-6.6), clean(NOW + 4000, 0)]
    incs = feed(d, seq)
    assert len(incs) == 1 and incs[0]["type"] == "crash" and incs[0]["impact"]["peak_g"] >= 6.5
    assert incs[0]["timeline"]["impact_ts"] == NOW + 3000


def test_detector_pothole_is_not_a_crash():
    d = Detector()
    seq = [clean(NOW + i * 1000, 40) for i in range(3)] + [clean(NOW + 3000, 38, az=4.5)] + \
          [clean(NOW + 4000 + i * 1000, 40) for i in range(4)]
    out = [d.process(p, p["ts"]) for p in seq]
    assert not [i for _, incs in out for i in incs]
    assert out[3][0]["harsh"] == "impact" and out[3][0]["impact_recent"] is True


def test_detector_speed_drop_needs_a_spike():
    d = Detector()
    seq = [clean(NOW, 60), clean(NOW + 1000, 20), clean(NOW + 2000, 0)]
    assert feed(d, seq) == []


def test_detector_rollover_by_tilt():
    d = Detector()
    incs = feed(d, [clean(NOW, 30), clean(NOW + 1000, 25, tilt=75.0)])
    assert len(incs) == 1 and incs[0]["type"] == "rollover" and incs[0]["severity"] == "critical"


def test_detector_crash_cooldown():
    d = Detector()
    seq = [clean(NOW, 60), clean(NOW + 1000, 10, ax=-6.0), clean(NOW + 2000, 0, ax=-5.0)]
    assert len(feed(d, seq)) == 1


def test_detector_late_packets_do_not_change_state():
    d = Detector()
    feed(d, [clean(NOW, 60), clean(NOW + 1000, 60)])
    _, incs = d.process(clean(NOW - 5000, 0, ax=-7.0, late=True), NOW)
    assert incs == []


def test_detector_still_and_impact_recent():
    d = Detector()
    out = [d.process(clean(NOW + i * 1000, 0, ax=-5.0 if i == 0 else 0.0), NOW + i * 1000)[0] for i in range(7)]
    assert out[0]["impact_recent"] and not out[0]["still"]
    assert out[6]["still"] and out[6]["impact_recent"]


def test_detector_panic_escalates_with_hold():
    d = Detector()
    base = dict(vehicle_type="bus", sim_hour=14.0)
    feed(d, [clean(NOW + i * 1000, 28, **base) for i in range(3)])
    pan = [clean(NOW + 3000 + i * 1000, 0, panic=True, packet_type="EA", **base) for i in range(4)]
    incs = feed(d, pan)
    assert [i["severity"] for i in incs] == ["false_alarm", "review"]  # press, then the hold escalates it
    assert len({i["incident_id"] for i in incs}) == 1


def test_detector_geofence_zone_optional():
    d = Detector()
    d.handle("geofence", None, {"vehicle_id": "V1", "zone": "SCHOOL-1", "event": "enter"}, NOW)
    e, _ = d.process(clean(NOW, 20), NOW)
    assert e["zone"] == "SCHOOL-1"
    d.handle("geofence", None, {"vehicle_id": "V1", "zone": "SCHOOL-1", "event": "exit"}, NOW)
    e, _ = d.process(clean(NOW + 1000, 20), NOW)
    assert e["zone"] is None


# dispatcher

def amb_pkt(vid, lat, lon, ts):
    return {"vehicle_id": vid, "vehicle_type": "ambulance", "ts": ts, "lat": lat, "lon": lon, "speed_kmph": 0.0}


def incident(iid="INC-X-1", sev="critical", typ="crash"):
    return {"incident_id": iid, "vehicle_id": "X", "vehicle_type": "bus", "type": typ, "severity": sev,
            "confidence": 0.9, "reasons": [], "lat": 12.95, "lon": 77.6, "zone": None,
            "timeline": {"impact_ts": NOW, "detected_ts": NOW, "confirmed_ts": None}}


def dispatcher_with_ambs():
    d = Dispatcher()
    d.on_telemetry(amb_pkt("AMB-A", 12.951, 77.601, NOW))   # near
    d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, NOW))     # far
    return d


def test_dispatcher_picks_nearest_free_ambulance_and_trauma_hospital():
    d = dispatcher_with_ambs()
    o = d.on_incident(incident(), NOW)[0][2]
    assert o["ambulance_id"] == "AMB-A" and o["status"] == "assigned" and o["hospital"]["trauma"]
    o2 = d.on_incident(incident("INC-X-2"), NOW)[0][2]
    assert o2["ambulance_id"] == "AMB-B"  # first one is busy


def test_dispatcher_review_waits_for_approval_then_dismiss_calls_back():
    d = dispatcher_with_ambs()
    assert d.on_incident(incident(sev="review", typ="panic"), NOW) == []
    out = d.on_control({"action": "approve", "incident_id": "INC-X-1"}, NOW + 1000)
    assert out[0][2]["status"] == "assigned" and "operator" in out[0][2]["reason"]
    d2 = dispatcher_with_ambs()
    d2.on_incident(incident(sev="review", typ="panic"), NOW)
    out = d2.on_control({"action": "dismiss", "incident_id": "INC-X-1"}, NOW + 1000)
    assert out[0][2]["status"] == "callback"


def test_dispatcher_false_alarm_only_callback():
    d = dispatcher_with_ambs()
    o = d.on_incident(incident(sev="false_alarm", typ="panic"), NOW)
    assert [x[2]["status"] for x in o] == ["callback"]
    assert d.on_incident(incident(sev="false_alarm", typ="panic"), NOW) == []


def test_dispatcher_escalation_from_false_alarm_to_critical():
    d = dispatcher_with_ambs()
    d.on_incident(incident(sev="false_alarm", typ="panic"), NOW)
    o = d.on_incident(incident(sev="critical", typ="panic"), NOW + 1000)
    assert o[0][2]["status"] == "assigned"


def test_dispatcher_waits_when_no_ambulance_then_assigns():
    d = Dispatcher()
    d.on_telemetry({"vehicle_id": "X", "vehicle_type": "bus", "ts": NOW, "lat": 12.95, "lon": 77.6, "speed_kmph": 0.0})
    first = d.on_incident(incident(), NOW)
    assert [o[2]["status"] for o in first] == ["no_unit"] and first[0][2]["ambulance_id"] is None
    assert d.tick(NOW + 500) == []  # told once, not on every tick
    d.on_telemetry(amb_pkt("AMB-A", 12.951, 77.601, NOW + 1000))
    out = d.tick(NOW + 1000)
    assert out and out[0][2]["ambulance_id"] == "AMB-A" and out[0][2]["status"] == "assigned"


def test_dispatcher_stillness_alert_confirms():
    d = dispatcher_with_ambs()
    d.on_incident(incident(), NOW)
    out = d.on_stillness({"vehicle_id": "X"}, NOW + 12000)
    assert out[0][2]["confirmed_ts"] == NOW + 12000 and out[0][2]["status"] == "assigned"


def test_dispatcher_ignores_stale_incidents_after_replay():
    d = dispatcher_with_ambs()
    old = incident()
    old["timeline"]["detected_ts"] = NOW - 3_600_000
    assert d.on_incident(old, NOW) == []


def test_dispatcher_reassigns_after_60s_without_movement():
    d = dispatcher_with_ambs()
    d.on_incident(incident(), NOW)
    out = []
    for s in range(1, 70):
        t = NOW + s * 1000
        d.on_telemetry(amb_pkt("AMB-A", 12.951, 77.601, t))
        d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, t))
        out += d.tick(t)
    st = [o[2] for o in out]
    assert st and st[0]["status"] == "reassigned" and st[0]["ambulance_id"] == "AMB-B"


def test_dispatcher_releases_enroute_ambulance_that_never_arrives():
    d = dispatcher_with_ambs()
    d.on_incident(incident(), NOW)
    out = []
    for s in range(1, 700):
        t = NOW + s * 1000
        # AMB-A drives away from base (so it counts as moving) but never reaches the scene
        d.on_telemetry(amb_pkt("AMB-A", 12.951 + 0.0002 * min(s, 5), 77.601 + 0.01, t))
        d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, t))
        out += [o[2] for o in d.tick(t)]
    states = [o["status"] for o in out]
    assert "enroute" in states and states[-1] == "closed"
    assert d.ambs["AMB-A"]["busy"] is False
    # the unit is free again for a new incident
    again = incident("INC-X-2")
    again["timeline"]["detected_ts"] = NOW + 700_000
    o = d.on_incident(again, NOW + 700_000)[0][2]
    assert o["status"] == "assigned" and o["ambulance_id"] == "AMB-A"
