import sys
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
sys.path.insert(0, str(ROOT / "pipeline"))

import app as dash  # noqa: E402

client = TestClient(dash.app)


def run(event, **kw):
    r = client.post("/api/try", json={"event": event, **kw})
    assert r.status_code == 200, r.text
    return r.json()


def test_crash_dispatches():
    r = run("crash", peak_g=6, speed_before=60, speed_after=10)
    assert r["goldenhour"]["ambulance"] and r["goldenhour"]["severity"] == "critical"
    assert r["naive"]["ambulance"]
    assert r["goldenhour"]["impact_to_dispatched_ms"] is not None
    assert r["kafka_used"] is False


def test_pothole_no_ambulance_while_naive_sends_one():
    r = run("pothole", peak_g=4.4, speed_before=38, speed_after=37)
    assert r["naive"]["ambulance"] is True
    assert r["goldenhour"]["ambulance"] is False


def test_accidental_press_no_ambulance():
    r = run("accidental", speed_before=28, speed_after=28)
    assert r["naive"]["ambulance"] is True
    assert r["goldenhour"]["ambulance"] is False
    assert r["goldenhour"]["severity"] == "false_alarm"


def test_genuine_panic_off_route_dispatches():
    assert run("panic_off_route", night=True)["goldenhour"]["ambulance"]


def test_bounds_rejected():
    assert client.post("/api/try", json={"event": "crash", "peak_g": 99}).status_code == 422
    assert client.post("/api/try", json={"event": "nope"}).status_code == 422
    assert client.post("/api/try", json={"event": "crash", "people": 0}).status_code == 422
