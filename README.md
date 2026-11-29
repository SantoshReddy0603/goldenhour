# GoldenHour

Real-time crash and panic response for Bengaluru buses, trucks and cabs: detect the incident from AIS-140 telemetry, filter false alarms, dispatch the nearest ambulance and trauma hospital in seconds, and show it all on a live control-room dashboard. The pipeline runs on Condense.

## Judges: start here

1. See it with no setup: `pip install -r dashboard/requirements.txt`, then `cd dashboard && python app.py --replay replay/sample.jsonl` and open http://localhost:8080 (demo buttons s1 to s5 jump to each scenario).
2. Run the checks: `pip install -r pipeline/requirements.txt pytest`, then `python -m pytest -q tests` and `python scripts/scorecard.py` (in-process, no Kafka).
3. Run the full pipeline locally: `scripts/run_local.sh all` (Docker), then `python scripts/check_e2e.py`. On Condense: [docs/condense-deploy.md](docs/condense-deploy.md).

| | Status |
|---|---|
| Real | The pipeline code (normalizer, detector, dispatcher) running as four custom nodes on Condense; the dashboard, its Kafka consumer and the SOS page; the offline test suite and scorecard |
| Simulated | All vehicle, ambulance and tracker data (AIS-140 style packets from `pipeline/gh/simulator.py`); hospital and police positions are approximate; "minutes saved" is a model |
| Limits | Dispatcher state is in memory only, so a restarted dispatcher forgets open incidents |

Docs: [contract and schemas](docs/event-schemas.md), [write-up](docs/writeup.md), [Condense deployment](docs/condense-deploy.md), [declarations](docs/declarations.md).

## The problem

- India recorded about 1.72 lakh road deaths in 2023 (MoRTH).
- AIIMS and Law Commission estimates say around 50,000 deaths a year could be avoided with timely care.
- On highways an ambulance often takes 25-35 minutes to arrive, and at night nobody may call at all.
- Panic buttons on AIS-140 trackers fire by accident; control rooms learn to ignore them.

## What it does

- Detects crashes (g-force plus sudden speed drop) and rollovers (tilt) from raw tracker packets, and ignores potholes.
- Scores panic presses (moving or stopped, off route, night, repeated press, tamper) into critical, review or false alarm.
- Dispatches the nearest free ambulance and a trauma hospital, re-assigns if the ambulance does not move for 60 s.
- Operator can approve or dismiss review incidents. Passenger SOS page sends an alert from a phone.
- Dashboard shows the map, incident timeline (impact, detected, confirmed, dispatched), hospital pre-alerts and live pipeline health.

![Architecture](docs/architecture.png)

## How we use Condense

The pipeline runs on Condense (workspace "wake up neo") as four custom Transform nodes built from one image (`pipeline/`, `ROLE` env picks the stage). The workspace catalog has no prebuilt HTTP Input, Geofence, Alerts, Split or ksqlDB nodes, so every stage is our code.

| Node | `ROLE` | Reads | Writes |
|---|---|---|---|
| `gh-simulator` (input) | simulator | `dispatch.orders` (ambulances move after an order) | `telemetry.raw` |
| `gh-normalizer` | normalizer | `telemetry.raw` | `telemetry.clean` |
| `gh-detector` | detector | `telemetry.clean` | `telemetry.enriched`, `incidents.candidates` |
| `gh-dispatcher` | dispatcher (`DISPATCH_INPUT=candidates`) | `telemetry.clean`, `incidents.candidates` | `dispatch.orders` |

Zone checks (black spots, hospital areas) and the stillness check run inside the detector and dispatcher, not in separate nodes. Five topics carry the flow on Condense: `telemetry.raw`, `telemetry.clean`, `telemetry.enriched`, `incidents.candidates`, `dispatch.orders`. The contract defines 10 topics in total (the limit); `geofence.events`, `alerts.stillness`, `incidents.critical`, `incidents.review` and `hotspots` are optional inputs for prebuilt nodes and are not written on Condense. Topic names are `<prefix>.<topic>`, for example `wake-up-neo_.telemetry.raw`. Schemas: [docs/event-schemas.md](docs/event-schemas.md).

## Where to look, by judging criterion

| Criterion | Evidence |
|---|---|
| Use of Condense (30) | Four custom Transform nodes on one image, topic table above, [docs/condense-deploy.md](docs/condense-deploy.md), screenshot `docs/screenshots/condense_pipeline_running.jpg` |
| Mobility impact (25) | Problem figures above, minutes-saved card on the dashboard, [docs/writeup.md](docs/writeup.md) |
| Technical completeness (20) | Tests in `tests/`, offline scorecard (`python scripts/scorecard.py`), local compose, retry and reconnect in every Kafka client |
| Innovation (15) | False-alarm triage of panic presses, stuck-ambulance re-assignment, hospital pre-alert |
| Presentation (10) | Replay dashboard, demo buttons, [docs/video-script.md](docs/video-script.md) |

## Repo layout

- `pipeline/` simulator and Kafka transforms (one image, `ROLE` env)
- `dashboard/` FastAPI + WebSocket backend, static Leaflet frontend, `static/sos.html` passenger page
- `dashboard/replay/sample.jsonl` recorded messages for all scenarios (no Kafka needed)
- `ksql/` optional hotspots query, not deployed on Condense
- `docs/` contract, architecture, write-up, declarations, video script, screenshots
- `docker-compose.yml` local Redpanda plus all roles

## Setup

Local, no Condense (Docker): `scripts/run_local.sh all` starts Redpanda, creates the topics, runs normalizer, detector and dispatcher, then plays all five scenarios. For the dashboard on live topics: `docker compose --profile dashboard up -d dashboard`, then open http://localhost:8080. The passenger SOS page is http://localhost:8080/sos.html. Check the run with `python scripts/check_e2e.py --prefix <TOPIC_PREFIX>` (reads the last 15 minutes by default, `--window <seconds>` changes it; broker and SASL settings come from the same env variables as the pipeline). Packets the normalizer rejects are counted by reason (`bad_ts`, `future_ts`, `duplicate`, ...) and shown under `rejected` on its health endpoint. Kafka transforms use manual, synchronous offset commits after all outputs from a consumed batch are broker-acknowledged. This provides at-least-once delivery: a crash between output publication and input commit can produce duplicates, so downstream consumers should be idempotent.

Dashboard alone with recorded data:
```
pip install -r dashboard/requirements.txt
cd dashboard && python app.py --replay replay/sample.jsonl
```
On Condense: see [docs/condense-deploy.md](docs/condense-deploy.md).

### Environment variables (copy `.env.example` to `.env`)

| Name | Purpose |
|---|---|
| `TOPIC_PREFIX` | Team prefix for every topic and consumer group |
| `KAFKA_BOOTSTRAP` | Broker address |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` on the Condense sandbox, `PLAINTEXT` locally |
| `KAFKA_SASL_MECHANISM` | e.g. `SCRAM-SHA-512` |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | Broker credentials |
| `CONDENSE_WEBHOOK_URL`, `CONDENSE_WEBHOOK_TOKEN` | Optional webhook for SOS and operator actions; when unset they are produced to `telemetry.raw` |
| `DASHBOARD_PORT` | Dashboard port (default 8080) |
| `LLM_API_KEY` | Optional. Rewrites the hospital brief; the template text is used when empty. `LLM_BASE_URL` and `LLM_MODEL` are optional extras for an OpenAI-compatible endpoint |

## Results

Measured against the simulator's ground truth: all five scenarios over the 30-vehicle background fleet, 5 random seeds, 15 real events (`python scripts/scorecard.py`; the same numbers are asserted in `tests/test_scenarios.py` and printed by `scripts/check_e2e.py` against a live topic set).

| Metric | Result |
|---|---|
| Incident precision (raised incidents that were real) | 1.00 |
| Incident recall (real crashes and panics dispatched) | 1.00 |
| Accidental panics filtered (callback, no ambulance) | 5 of 5 (100%) |
| Raw tracker packets per incident raised (5 seeds, 40,615 packets, 20 incidents incl. 5 false alarms sent to callback) | about 2,000 to 1 |
| Pothole spikes turned into incidents | 0 |
| Incidents raised by background traffic | 0 |
| Impact to dispatch, wall clock, local stack (s1 / s2 / s4) | 267 ms / 474 ms / 290 ms (see `docs/condense-deploy.md`) |
| Impact to dispatch, wall clock, on the four Condense nodes (s1 / s2 / s4) | 527 ms / 305 ms / 547 ms; s3 callback only, s5 no incident (see `docs/condense-deploy.md`) |
| Pipeline compute for the tick that dispatches, p50 / p95 | about 15-20 ms / 15-35 ms (in-process, no network or broker) |
| Minutes saved per dispatched incident vs a 30 min phone call | 12 to 17 min (model, see write-up) |

Condense end-to-end numbers, per scenario, are in `docs/condense-deploy.md`. The scenarios are the ones the thresholds were tuned on, so treat precision and recall as regression checks, not field accuracy.

## Data generator and the 5 scenarios

The simulator (`pipeline/`) drives about 30 vehicles and 6 ambulances on Bengaluru routes: `cd pipeline && ROLE=simulator python -m gh.main --scenario s1` (`--sink http --url <webhook>` posts to a webhook instead of Kafka). Scenarios: `s1_night_crash`, `s2_panic_deviation`, `s3_accidental_panic`, `s4_ambulance_stuck`, `s5_pothole`. Pass one with `--scenario`, several comma separated, or `all`. To see all of them without any infrastructure use the replay command above. The dashboard header has demo buttons for s1..s5: live, they inject that scenario's packets through the same path as the SOS page (`CONDENSE_WEBHOOK_URL`, or `telemetry.raw`); in replay mode they jump to the scenario.

## What is simulated

Vehicles, incidents, ambulances and tracker packets are synthetic. Hospital locations are approximate public locations. "Minutes saved" is a model: 30 min phone-call baseline minus our dispatch time and ETA.

## Limitations

- No real vehicle or ambulance data; ETAs use straight-line or precomputed routes, not live traffic.
- Thresholds are starting values tuned on synthetic data only.
- Dashboard has one shared operator identity and no login.

## License and attribution

MIT. Map data (c) OpenStreetMap contributors, ODbL. Tiles from tile.openstreetmap.org for demo use.


### Dispatcher state recovery

The dispatcher can persist incident and ambulance-assignment state across container restarts. Set DISPATCH_STATE_PATH to a writable file on a persistent volume. The local Docker Compose stack configures /var/lib/goldenhour/dispatcher-state.json on the named dispatcher_state volume. State snapshots are atomically replaced after output delivery and before Kafka input offsets are committed. On restart, ambulance ownership is reconstructed from active incident records, conflicting assignments fail startup, and cached GPS positions are treated as stale until fresh telemetry arrives. Keep a single active dispatcher writer for a given state file; multi-replica coordination requires a shared transactional store or Kafka-backed state log.

The dashboard SQLite history is also mounted at /app/data through the named dashboard_data volume in Docker Compose. File-backed SQLite uses WAL mode and a five-second busy timeout to improve concurrent read/write behavior; replay mode continues to use an in-memory database.
