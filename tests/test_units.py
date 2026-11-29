import copy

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


def test_normalizer_parses_string_emergency_and_power_flags():
    n = Normalizer()
    off = n.process(raw(1, emergency_status="0", main_pwr="0"), NOW)[0][2]
    on = n.process(raw(2, emergency_status="1", main_power="0", main_pwr=None), NOW)[0][2]
    assert off["panic"] is False and off["main_power"] is False
    assert on["panic"] is True and on["main_power"] is False


def test_normalizer_sos_app_packet():
    out = Normalizer().process({"src": "sos-app", "vehicle_reg": "KA01F4521", "lat": 12.93, "lon": 77.62,
                                "device_ts": NOW, "note": "driver unwell"}, NOW)
    p = out[0][2]
    assert p["panic"] is True and p["source"] == "sos-app" and p["speed_kmph"] is None


def test_normalizer_condense_telematics_guess():
    out = Normalizer().process({"deviceId": "VEH-17", "timestamp": "2026-11-28T10:00:00Z",
                                "location": {"latitude": 12.97, "longitude": 77.59}, "speed": 41,
                                "ignition": "ON"}, 1795860000500)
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



def test_normalizer_rejects_nonfinite_and_extreme_sensor_values():
    n = Normalizer()
    cases = [
        (raw(1, ax=float("nan")), "bad_accel"),
        (raw(2, ay=float("inf")), "bad_accel"),
        (raw(3, tilt=float("nan")), "bad_tilt"),
        (raw(4, speed=float("nan")), "bad_speed"),
        (raw(5, ax=1e308), "bad_accel"),
    ]
    for packet, reason in cases:
        before = n.dropped.get(reason, 0)
        assert n.process(packet, NOW) == []
        assert n.dropped[reason] == before + 1


def test_normalizer_rejects_oversized_vehicle_identifier():
    n = Normalizer()
    assert n.process(raw(vehicle_reg="V" * 65), NOW) == []
    assert n.dropped["bad_vehicle_id"] == 1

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



def test_detector_rollover_accepts_negative_tilt():
    d = Detector()
    incs = feed(d, [clean(NOW, 30), clean(NOW + 1000, 25, tilt=-75.0)])
    assert len(incs) == 1
    assert incs[0]["type"] == "rollover"
    assert incs[0]["impact"]["tilt_deg"] == -75
    assert any("tilt -75" in reason for reason in incs[0]["reasons"])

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
    second = incident("INC-X-2")
    second["timeline"].update(impact_ts=NOW + 1000, detected_ts=NOW + 1000)
    o2 = d.on_incident(second, NOW + 1000)[0][2]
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
    old["timeline"]["impact_ts"] = NOW - 3_600_000
    old["timeline"]["detected_ts"] = NOW  # the detector stamps detected_ts with replay time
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
        d.on_telemetry(amb_pkt("AMB-A", 12.951 + 0.0002 * min(s, 5), 77.601 + 0.005, t))
        d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, t))
        out += [o[2] for o in d.tick(t)]
    states = [o["status"] for o in out]
    assert "enroute" in states and states[-1] == "closed"
    assert d.ambs["AMB-A"]["busy"] is False
    # the unit is free again for a new incident
    again = incident("INC-X-2")
    again["timeline"].update(impact_ts=NOW + 700_000, detected_ts=NOW + 700_000)
    o = d.on_incident(again, NOW + 700_000)[0][2]
    assert o["status"] == "assigned" and o["ambulance_id"] == "AMB-A"


# regression tests for the audit fixes

def test_normalizer_drops_far_future_timestamp():
    n = Normalizer()
    assert n.process(raw(1, ts=NOW * 1000), NOW) == []  # microseconds read as milliseconds
    assert n.process(raw(2, ts=NOW + 3_600_000), NOW) == []
    assert n.dropped["future_ts"] == 2
    assert len(n.process(raw(3, ts=NOW + 60_000), NOW)) == 1


def test_normalizer_clock_reset_is_not_late():
    n = Normalizer()
    n.process(raw(1, ts=NOW + 200_000), NOW + 200_000)
    out = n.process(raw(2, ts=NOW), NOW + 201_000)  # device clock jumped back 200 s
    assert "late" not in out[0][2]
    assert "late" not in n.process(raw(3, ts=NOW + 1000), NOW + 202_000)[0][2]


def test_normalizer_nan_timestamp_is_bad_ts():
    n = Normalizer()
    assert n.process(raw(device_ts="nan"), NOW) == []
    assert n.process(raw(2, device_ts="inf"), NOW) == []
    assert n.dropped["bad_ts"] == 2


def test_dispatcher_dismissed_incident_does_not_take_a_unit_when_it_escalates():
    d = dispatcher_with_ambs()
    d.on_incident(incident(sev="review"), NOW)
    d.on_control({"incident_id": "INC-X-1", "action": "dismiss"}, NOW + 1000)
    assert d.on_incident(incident(sev="critical"), NOW + 2000) == []
    assert not any(a["busy"] for a in d.ambs.values())


def test_dispatcher_stale_guard_uses_impact_time():
    d = dispatcher_with_ambs()
    old = incident()
    old["timeline"].update(impact_ts=NOW - 1_800_000, detected_ts=NOW)
    assert d.on_incident(old, NOW) == []


def test_dispatcher_stuck_marker_expires():
    d = dispatcher_with_ambs()
    d.ambs["AMB-A"]["stuck_pos"] = (12.951, 77.601, NOW)
    assert d.on_incident(incident(), NOW)[0][2]["ambulance_id"] == "AMB-B"
    d = dispatcher_with_ambs()
    d.ambs["AMB-A"]["stuck_pos"] = (12.951, 77.601, NOW)
    later = NOW + 130_000
    d.on_telemetry(amb_pkt("AMB-A", 12.951, 77.601, later))
    d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, later))
    assert d.on_incident(incident(), later)[0][2]["ambulance_id"] == "AMB-A"


def test_dispatcher_releases_unit_driving_away_from_scene():
    d = dispatcher_with_ambs()
    d.on_incident(incident(), NOW)
    d.on_telemetry(amb_pkt("AMB-A", 12.9525, 77.601, NOW + 1000))
    assert d.tick(NOW + 1000)[0][2]["status"] == "enroute"
    d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, NOW + 2000))
    d.on_telemetry(amb_pkt("AMB-A", 12.975, 77.601, NOW + 2000))  # about 2.8 km past the scene
    o = d.tick(NOW + 2000)[0][2]
    assert o["status"] == "reassigned" and o["ambulance_id"] == "AMB-B"
    assert d.ambs["AMB-A"]["busy"] is False


def test_dispatcher_missing_speed_does_not_confirm_stillness():
    d = Dispatcher()
    d.on_telemetry({"vehicle_id": "X", "vehicle_type": "bus", "ts": NOW, "lat": 12.95, "lon": 77.6, "speed_kmph": 40.0})
    d.on_telemetry({"vehicle_id": "X", "vehicle_type": "bus", "ts": NOW + 1000, "lat": 12.95, "lon": 77.6, "speed_kmph": None})
    assert d.pos["X"]["still_since"] is None



def test_kafka_health_readiness_distinguishes_alive_from_connected():
    import json
    import urllib.error
    import urllib.request
    from gh.kafkaio import Health

    health = Health(0)
    try:
        port = health.server.server_address[1]
        with urllib.request.urlopen("http://127.0.0.1:%s/" % port) as response:
            assert response.status == 200
            assert json.loads(response.read())["ok"] is True
        try:
            urllib.request.urlopen("http://127.0.0.1:%s/ready" % port)
        except urllib.error.HTTPError as error:
            assert error.code == 503
        else:
            raise AssertionError("readiness should fail before Kafka connects")
        health.stats["connected"] = True
        with urllib.request.urlopen("http://127.0.0.1:%s/ready" % port) as response:
            assert response.status == 200
            assert json.loads(response.read())["connected"] is True
    finally:
        health.close()

def test_kafka_consumer_error_does_not_tear_down_client(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from gh import kafkaio

    class Err:
        def __init__(self, fatal):
            self._fatal = fatal

        def fatal(self):
            return self._fatal

        def code(self):
            return -195

        def __str__(self):
            return "transport"

    class Msg:
        def __init__(self, e):
            self.e = e

        def error(self):
            return self.e

    class Consumer:
        made = 0
        calls = 0
        commits = 0

        def __init__(self):
            Consumer.made += 1

        def consume(self, **kw):
            Consumer.calls += 1
            if Consumer.calls >= 3:
                kafkaio.stop.set()
            return [Msg(Err(False))]

        def close(self):
            pass

        def commit(self, offsets=None, asynchronous=True):
            Consumer.commits += 1

    class Producer:
        def poll(self, t):
            pass

        def flush(self, t):
            return 0

    monkeypatch.setattr(kafkaio, "make_consumer", lambda *a, **k: Consumer())
    monkeypatch.setattr(kafkaio, "make_producer", lambda *a, **k: Producer())
    monkeypatch.setattr(kafkaio, "install_signals", lambda: None)
    kafkaio.stop.clear()
    try:
        kafkaio.run("t", Normalizer(), {"raw": "raw"}, {"clean": "clean"})
    finally:
        kafkaio.stop.clear()
    assert Consumer.made == 1 and Consumer.calls == 3
    assert Consumer.commits == 0  # error-only poll batches must not advance offsets



def test_kafka_offsets_commit_only_after_outputs_are_acknowledged(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from gh import kafkaio

    class Message:
        def error(self):
            return None

        def topic(self):
            return "raw"

        def partition(self):
            return 0

        def offset(self):
            return 41

        def key(self):
            return b"V1"

        def value(self):
            return b'{"sample": true}'

    class Consumer:
        commits = []

        def __init__(self):
            self.calls = 0

        def consume(self, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return [Message()]
            kafkaio.stop.set()
            return []

        def commit(self, offsets=None, asynchronous=True):
            assert producer.flushed
            Consumer.commits.append(offsets)

        def close(self):
            pass

    class Producer:
        flushed = False

        def produce(self, topic, value, key, on_delivery):
            class Delivered:
                def topic(self):
                    return topic
            on_delivery(None, Delivered())

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            self.flushed = True
            return 0

    producer = Producer()
    consumer = Consumer()
    class Processor:
        def handle(self, topic, key, value, now):
            return [("clean", key, {"ok": True})]

    monkeypatch.setattr(kafkaio, "make_consumer", lambda *a, **k: consumer)
    monkeypatch.setattr(kafkaio, "make_producer", lambda *a, **k: producer)
    monkeypatch.setattr(kafkaio, "install_signals", lambda: None)
    kafkaio.stop.clear()
    try:
        kafkaio.run("test", Processor(), {"raw": "raw"}, {"clean": "clean"})
    finally:
        kafkaio.stop.clear()
    assert len(Consumer.commits) == 1
    assert Consumer.commits[0][0].offset == 42

def test_kafka_failed_output_restores_processor_state(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from gh import kafkaio

    class Message:
        def error(self):
            return None
        def topic(self):
            return "raw"
        def partition(self):
            return 0
        def offset(self):
            return 9
        def key(self):
            return b"V1"
        def value(self):
            return b'{"sample": true}'

    class Consumer:
        commits = 0
        def consume(self, **kwargs):
            return [Message()]
        def commit(self, offsets=None, asynchronous=True):
            Consumer.commits += 1
        def close(self):
            pass

    class Producer:
        def flush(self, timeout):
            kafkaio.stop.set()
            return 1
        def poll(self, timeout):
            pass
        def produce(self, topic, value, key, on_delivery):
            pass

    class Processor:
        def __init__(self):
            self.count = 0
        def handle(self, topic, key, value, now):
            self.count += 1
            return [("clean", key, {"ok": True})]

    proc = Processor()
    consumer = Consumer()
    monkeypatch.setattr(kafkaio, "make_consumer", lambda *a, **k: consumer)
    monkeypatch.setattr(kafkaio, "make_producer", lambda *a, **k: Producer())
    monkeypatch.setattr(kafkaio, "install_signals", lambda: None)
    kafkaio.stop.clear()
    try:
        kafkaio.run("test", proc, {"raw": "raw"}, {"clean": "clean"})
    finally:
        kafkaio.stop.clear()
    assert proc.count == 0
    assert Consumer.commits == 0


def test_kafka_partition_commit_error_restores_processor_state(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from gh import kafkaio

    class Message:
        def error(self): return None
        def topic(self): return "raw"
        def partition(self): return 0
        def offset(self): return 12
        def key(self): return b"V1"
        def value(self): return b'{"sample": true}'

    class PartitionResult:
        error = RuntimeError("broker rejected offset commit")

    class Consumer:
        def consume(self, **kwargs): return [Message()]
        def commit(self, offsets=None, asynchronous=True):
            assert producer.flushed
            kafkaio.stop.set()
            return [PartitionResult()]
        def close(self): pass

    class Producer:
        flushed = False
        def produce(self, topic, value, key, on_delivery):
            class Delivered:
                def topic(self): return topic
            on_delivery(None, Delivered())
        def poll(self, timeout): pass
        def flush(self, timeout):
            self.flushed = True
            return 0

    class Processor:
        def __init__(self): self.count = 0
        def handle(self, topic, key, value, now):
            self.count += 1
            return [("clean", key, {"ok": True})]

    producer = Producer()
    consumer = Consumer()
    proc = Processor()
    monkeypatch.setattr(kafkaio, "make_consumer", lambda *a, **k: consumer)
    monkeypatch.setattr(kafkaio, "make_producer", lambda *a, **k: producer)
    monkeypatch.setattr(kafkaio, "install_signals", lambda: None)
    kafkaio.stop.clear()
    try:
        kafkaio.run("test", proc, {"raw": "raw"}, {"clean": "clean"})
    finally:
        kafkaio.stop.clear()
    assert proc.count == 0


def test_simulator_consumes_orders_whenever_sink_is_kafka(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from gh import simulator

    class Consumer:
        def consume(self, **kw):
            return []

        def close(self):
            pass

    made = []
    monkeypatch.delenv("KAFKA_BOOTSTRAP", raising=False)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.setattr(simulator, "kafka_sink", lambda: (lambda packets: None))
    monkeypatch.setattr(simulator, "orders_consumer", lambda: made.append(1) or Consumer())
    simulator.main(["--scenario", "s1", "--duration", "2", "--sink", "kafka"])
    assert made == [1]


def test_sos_endpoint_rejects_markup_and_non_finite_coordinates():
    pytest.importorskip("confluent_kafka")
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
    from pydantic import ValidationError
    from app import Sos
    assert Sos(vehicle_reg="KA01AB1234", lat=12.9, lon=77.6).vehicle_reg == "KA01AB1234"
    for bad in ('<img src=x onerror=alert(1)>', 'A' * 40, "KA'01", "   "):
        try:
            Sos(vehicle_reg=bad, lat=12.9, lon=77.6)
        except ValidationError:
            continue
        raise AssertionError(bad)
    for lat, lon in ((float("nan"), 77.6), (12.9, float("inf")), (float("-inf"), 77.6)):
        try:
            Sos(vehicle_reg="KA01AB1234", lat=lat, lon=lon)
        except ValidationError:
            continue
        raise AssertionError((lat, lon))



def test_operator_request_schema_rejects_invalid_actions_and_identifiers():
    pytest.importorskip("confluent_kafka")
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
    from pydantic import ValidationError
    from app import Operator

    assert Operator(action="approve", incident_id="INC-123").action == "approve"
    for payload in (
        {"action": "execute", "incident_id": "INC-123"},
        {"action": "dismiss", "incident_id": ""},
        {"action": "ack", "incident_id": "I" * 129},
        {"action": "ack", "incident_id": "INC-123", "operator": "bad operator name"},
    ):
        try:
            Operator(**payload)
        except ValidationError:
            continue
        raise AssertionError(payload)



def test_dashboard_sqlite_store_uses_wal_and_persists_incidents(tmp_path):
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
    from state import Store
    path = tmp_path / "incidents.db"
    store = Store(str(path))
    assert store.db.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    record = {"incident_id": "INC-PERSIST", "timeline": {"detected_ts": NOW}, "severity": "critical"}
    store.save(record)
    store.db.close()
    recovered = Store(str(path))
    assert recovered.recent(10)[0]["incident_id"] == "INC-PERSIST"
    recovered.db.close()

def test_dashboard_history_rejects_out_of_range_limits():
    pytest.importorskip("confluent_kafka")
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
    from fastapi.testclient import TestClient
    from app import app
    client = TestClient(app)
    assert client.get("/api/history?limit=0").status_code == 422
    assert client.get("/api/history?limit=-1").status_code == 422
    assert client.get("/api/history?limit=501").status_code == 422



def test_dashboard_websocket_reconnect_uses_backoff_and_guards_bad_messages():
    from pathlib import Path
    js = (Path(__file__).resolve().parents[1] / "dashboard" / "static" / "app.js").read_text()
    assert "reconnectDelay = Math.min(reconnectDelay * 2, 30000)" in js
    assert "Math.random() * Math.min(delay * 0.2, 1000)" in js
    assert "Ignoring malformed dashboard WebSocket message" in js
    assert 'window.addEventListener("online"' in js
    assert "socket.readyState === WebSocket.CONNECTING" in js



def test_dashboard_stops_offline_replay_when_live_websocket_opens():
    from pathlib import Path
    js = (Path(__file__).resolve().parents[1] / "dashboard" / "static" / "app.js").read_text()
    assert "stopStatic();" in js[js.index("ws.onopen"):js.index("ws.onmessage")]
    assert "let staticTimer = null;" in js
    assert "if (staticTimer !== null) clearInterval(staticTimer);" in js
    assert "if (!st) return;" in js
    assert "if (!socket || socket.readyState !== WebSocket.OPEN) playStatic(rec);" in js

def test_dashboard_escapes_ids_in_map_tooltips():
    import re
    from pathlib import Path
    js = (Path(__file__).resolve().parents[1] / "dashboard" / "static" / "app.js").read_text()
    for call in re.findall(r"bindTooltip\(`([^`]*)`", js):
        for ref in re.findall(r"\$\{([^}]*)\}", call):
            assert ref.startswith("esc(") or "Math." in ref or ref in ("eta", "h.trauma ? \", trauma\" : \"\""), ref


def test_dispatcher_restart_rebuilds_state_from_its_orders():
    d = dispatcher_with_ambs()
    log = [o[2] for o in d.on_incident(incident(), NOW)]
    log += [o[2] for o in d.on_incident(incident("INC-X-2", sev="false_alarm", typ="panic"), NOW)]
    assert [o["status"] for o in log] == ["assigned", "callback"]

    d2 = dispatcher_with_ambs()  # restarted process: telemetry again, orders read back from dispatch.orders
    d2.on_telemetry(amb_pkt("AMB-C", 12.96, 77.61, NOW))
    for o in log:
        d2.restore(o)
    assert d2.on_incident(incident(), NOW + 1000) == []  # redelivered candidate: no second ambulance
    assert d2.ambs["AMB-A"]["busy"] and not d2.ambs["AMB-C"]["busy"]
    new = d2.on_incident(incident("INC-X-3"), NOW + 1000)[0][2]
    assert new["ambulance_id"] == "AMB-C"  # AMB-A is still out on INC-X-1
    out = []
    for s in range(1, 70):  # AMB-A never moves after the restart: still re-assigned after 60 s
        t = NOW + s * 1000
        for aid, lat, lon in (("AMB-A", 12.951, 77.601), ("AMB-B", 13.05, 77.70), ("AMB-C", 12.96, 77.61)):
            d2.on_telemetry(amb_pkt(aid, lat, lon, t))
        out += [o[2] for o in d2.tick(t) if o[1] == "INC-X-1"]
    assert out and out[0]["status"] == "reassigned" and out[0]["ambulance_id"] == "AMB-B"


def test_dispatcher_restore_dismissed_incident_frees_ambulance():
    d = dispatcher_with_ambs()
    log = [o[2] for o in d.on_incident(incident(), NOW)]
    log += [o[2] for o in d.on_control({"action": "dismiss", "incident_id": "INC-X-1"}, NOW + 1000)]
    d2 = dispatcher_with_ambs()
    for o in log:
        d2.restore(o)
    assert d2.inc["INC-X-1"]["closed"] and not d2.ambs["AMB-A"]["busy"]
    assert d2.on_incident(incident("INC-X-5"), NOW + 2000)[0][2]["ambulance_id"] == "AMB-A"


def test_dispatcher_shortage_serves_most_people_first():
    d = Dispatcher()
    d.on_telemetry({"vehicle_id": "X", "vehicle_type": "bus", "ts": NOW, "lat": 12.95, "lon": 77.6, "speed_kmph": 0.0})
    for n, (iid, occ) in enumerate((("INC-TRUCK", 2), ("INC-BUS", 38), ("INC-CAB", 4))):
        inc = incident(iid)
        inc["occupants_est"] = occ
        inc["timeline"]["impact_ts"] = NOW + n
        assert d.on_incident(inc, NOW + 10)[0][2]["status"] == "no_unit"
    got = []
    for k, aid in enumerate(("AMB-1", "AMB-2", "AMB-3")):  # one unit frees up at a time
        t = NOW + 1000 * (k + 1)
        d.on_telemetry(amb_pkt(aid, 12.951, 77.601, t))
        got += [(o[1], o[2]["reason"]) for o in d.tick(t) if o[2]["status"] == "assigned"]
    assert [g[0] for g in got] == ["INC-BUS", "INC-CAB", "INC-TRUCK"]
    assert "first of 3 waiting by people on board (38)" in got[0][1]


def test_dispatcher_restore_follows_reassignment():
    d = dispatcher_with_ambs()
    log = [o[2] for o in d.on_incident(incident(), NOW)]
    for s in range(1, 70):
        t = NOW + s * 1000
        d.on_telemetry(amb_pkt("AMB-A", 12.951, 77.601, t))
        d.on_telemetry(amb_pkt("AMB-B", 13.05, 77.70, t))
        log += [o[2] for o in d.tick(t)]
    assert [o["status"] for o in log][:2] == ["assigned", "reassigned"]
    d2 = dispatcher_with_ambs()
    for o in log:
        d2.restore(o)
    assert d2.inc["INC-X-1"]["amb"] == "AMB-B" and d2.ambs["AMB-B"]["busy"]
    assert not d2.ambs["AMB-A"]["busy"]
