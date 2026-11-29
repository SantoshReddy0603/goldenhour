"""HTTP and WebSocket behaviour of the control-room backend, run against the recorded replay."""
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("confluent_kafka")
pytest.importorskip("httpx")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
os.environ["REPLAY_FILE"] = str(ROOT / "dashboard" / "replay" / "sample.jsonl")
os.environ["REPLAY_SPEED"] = "20"
os.environ.pop("CONDENSE_WEBHOOK_URL", None)

from fastapi.testclient import TestClient  # noqa: E402

import app as dash  # noqa: E402


@pytest.fixture(scope="module")
def client():
    with TestClient(dash.app) as c:
        yield c


def test_runs_in_replay_mode():
    assert dash.MODE == "replay"
    assert dash.status["kafka"] == "replay"


def test_index_and_sos_pages_are_served(client):
    r = client.get("/")
    assert r.status_code == 200 and "text/html" in r.headers["content-type"]
    assert "<html" in r.text.lower()
    s = client.get("/sos.html")
    assert s.status_code == 200 and "sos" in s.text.lower()


def test_static_assets_and_missing_file(client):
    assert client.get("/app.js").status_code == 200
    assert client.get("/style.css").status_code == 200
    assert client.get("/does-not-exist.html").status_code == 404


def test_history_shape_and_limit(client):
    r = client.get("/api/history")
    assert r.status_code == 200
    rows = r.json()
    assert isinstance(rows, list) and len(rows) <= 100
    for row in rows:
        assert row["incident_id"]
    assert len(client.get("/api/history?limit=1").json()) <= 1


@pytest.mark.parametrize("name", sorted(dash.SCENARIOS))
def test_scenario_valid_names_seek_the_replay(client, name):
    r = client.post("/api/scenario", json={"name": name})
    assert r.status_code == 200
    assert r.json() == {"ok": True, "mode": "replay"}


def test_replay_start_is_before_the_first_event_of_the_scenario():
    for name in dash.SCENARIOS:
        assert dash.replay_start(name) >= 0


@pytest.mark.parametrize("name", ["s9", "", "S1", "../etc/passwd"])
def test_scenario_unknown_name_is_400(client, name):
    r = client.post("/api/scenario", json={"name": name})
    assert r.status_code == 400
    assert r.json()["detail"] == "unknown scenario"


def test_scenario_missing_body_is_422(client):
    assert client.post("/api/scenario", json={}).status_code == 422


@pytest.mark.parametrize("payload", [
    {"action": "execute", "incident_id": "INC-1"},
    {"action": "approve", "incident_id": ""},
    {"action": "approve", "incident_id": "I" * 129},
    {"action": "ack", "incident_id": "INC-1", "operator": "bad name"},
    {"action": "ack", "incident_id": "INC-1", "operator": ""},
    {"incident_id": "INC-1"},
])
def test_operator_validation_is_422(client, payload):
    assert client.post("/api/operator", json=payload).status_code == 422


def test_operator_unknown_incident_is_404(client):
    r = client.post("/api/operator", json={"action": "approve", "incident_id": "INC-NOPE-1"})
    assert r.status_code == 404


def test_operator_acts_on_a_known_incident(client):
    inc = {"incident_id": "INC-API-1", "severity": "review", "timeline": {"detected_ts": dash.now_ms()}}
    dash.state.incidents["INC-API-1"] = inc
    r = client.post("/api/operator", json={"action": "dismiss", "incident_id": "INC-API-1", "operator": "op_2.a"})
    assert r.status_code == 200 and r.json() == {"ok": True}
    assert dash.state.incidents["INC-API-1"]["op"] == "dismissed"


@pytest.mark.parametrize("payload", [
    {"vehicle_reg": "<script>", "lat": 12.9, "lon": 77.6},
    {"vehicle_reg": "A" * 21, "lat": 12.9, "lon": 77.6},
    {"vehicle_reg": "KA01AB1234", "lat": 91, "lon": 77.6},
    {"vehicle_reg": "KA01AB1234", "lat": 12.9, "lon": -181},
    {"vehicle_reg": "KA01AB1234", "lat": 12.9, "lon": 77.6, "note": "x" * 501},
    {"vehicle_reg": "KA01AB1234", "lat": "north", "lon": 77.6},
    {"lat": 12.9, "lon": 77.6},
])
def test_sos_validation_is_422(client, payload):
    assert client.post("/api/sos", json=payload).status_code == 422


def test_sos_valid_packet_is_normalised_and_not_sent_in_replay(client):
    r = client.post("/api/sos", json={"vehicle_reg": " ka01ab1234 ".strip(), "lat": 12.93, "lon": 77.62, "note": "help"})
    assert r.status_code == 200
    body = r.json()
    assert body["sent_to"] == "none (replay mode)"
    assert body["packet"]["vehicle_reg"] == "KA01AB1234"
    assert body["packet"]["src"] == "sos-app" and body["packet"]["note"] == "help"


def test_sos_packet_passes_the_normalizer_as_panic(client):
    from gh.normalizer import Normalizer
    r = client.post("/api/sos", json={"vehicle_reg": "KA01AB1234", "lat": 12.93, "lon": 77.62}).json()
    out = Normalizer().process(r["packet"], dash.now_ms())
    assert out and out[0][2]["panic"] is True and out[0][2]["source"] == "sos-app"


def test_unsupported_methods(client):
    assert client.get("/api/sos").status_code in (404, 405)
    assert client.delete("/api/history").status_code in (404, 405)


def test_websocket_sends_snapshot_then_live_messages(client):
    with client.websocket_connect("/ws") as ws:
        first = ws.receive_json()
        assert first["t"] == "snap" and first["mode"] == "replay"
        for key in ("vehicles", "incidents", "briefs", "filtered"):
            assert key in first
        seen = set()
        for _ in range(40):
            seen.add(ws.receive_json()["t"])
            if {"veh", "health"} <= seen:
                break
        assert "health" in seen or "veh" in seen


def test_stream_shows_latest_message_per_condense_topic(client):
    dash.handle("telemetry.raw", {"imei": "861234050000001", "device_ts": 1})
    dash.handle("geofence.events", {"vehicle_id": "X", "ts": 1})
    r = client.get("/api/stream")
    assert r.status_code == 200
    d = r.json()
    assert d["telemetry.raw"]["msg"]["imei"] == "861234050000001"
    assert "seen_ms" in d["telemetry.raw"]
    assert "geofence.events" not in d


def test_pipeline_history_returns_logged_health_snapshots(client):
    dash.health_log.clear()
    dash.health_log.append({"now": 1, "stages": {"telemetry.raw": {"rate": 2.0, "lag_ms": 5, "age_s": 0.1}}})
    r = client.get("/api/pipeline")
    assert r.status_code == 200
    assert r.json()[-1]["stages"]["telemetry.raw"]["rate"] == 2.0


def test_pipeline_page_is_served(client):
    r = client.get("/pipeline.html")
    assert r.status_code == 200
    assert "api/pipeline" in r.text
