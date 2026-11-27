# GoldenHour

Real-time crash and panic response for Bengaluru buses, trucks and cabs: detect the incident from AIS-140 telemetry, filter false alarms, dispatch the nearest ambulance and trauma hospital in seconds, and show it all on a live control-room dashboard. The pipeline runs on Condense.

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

| Stage | Condense feature | Ours or prebuilt |
|---|---|---|
| HTTP Input | Webhook connector for simulator, SOS and operator posts | prebuilt |
| Data Simulator | Telematics profile feeds `telemetry.raw` | prebuilt |
| normalizer | Validate, dedupe, map to canonical schema | custom transform |
| Geofence | Black spots and hospital zones | prebuilt |
| detector | Crash, rollover, panic triage | custom transform |
| Alerts | Stillness 10 s after impact | prebuilt utility |
| Split | critical vs everything else | prebuilt utility |
| dispatcher | Ambulance and hospital choice, re-assign | custom transform |
| ksqlDB | Harsh-event hotspots per 5 min window | prebuilt KSQL |

Exactly 10 topics, all prefixed with the team prefix: `telemetry.raw`, `telemetry.clean`, `geofence.events`, `telemetry.enriched`, `incidents.candidates`, `alerts.stillness`, `incidents.critical`, `incidents.review`, `dispatch.orders`, `hotspots`. Schemas: [docs/event-schemas.md](docs/event-schemas.md).

## Repo layout

- `pipeline/` simulator and Kafka transforms (one image, `ROLE` env)
- `dashboard/` FastAPI + WebSocket backend, static Leaflet frontend, `static/sos.html` passenger page
- `dashboard/replay/sample.jsonl` recorded messages for all scenarios (no Kafka needed)
- `docs/` contract, architecture, write-up, declarations, video script, screenshots
- `docker-compose.yml` local Redpanda plus all roles

## Setup

Local, no Condense (Docker): `scripts/run_local.sh all` starts Redpanda, creates the topics, runs normalizer, detector and dispatcher, then plays all five scenarios. For the dashboard on live topics: `docker compose --profile dashboard up -d dashboard`, then open http://localhost:8080. Check the run with `python scripts/check_e2e.py --prefix <TOPIC_PREFIX>`.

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
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` on Condense, `PLAINTEXT` locally |
| `KAFKA_SASL_MECHANISM` | e.g. `SCRAM-SHA-512` |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | Broker credentials |
| `CONDENSE_WEBHOOK_URL`, `CONDENSE_WEBHOOK_TOKEN` | HTTP Input; SOS and operator actions are posted here, or to `telemetry.raw` when unset |
| `DASHBOARD_PORT` | Dashboard port (default 8080) |
| `LLM_API_KEY` | Optional. Rewrites the hospital brief; the template text is used when empty. `LLM_BASE_URL` and `LLM_MODEL` are optional extras for an OpenAI-compatible endpoint |

## Results

Measured against the simulator's ground truth: all five scenarios over the 30-vehicle background fleet, 5 random seeds, 15 real events (`python scripts/scorecard.py`; the same numbers are asserted in `tests/test_scenarios.py` and printed by `scripts/check_e2e.py` against a live topic set).

| Metric | Result |
|---|---|
| Incident precision (raised incidents that were real) | 1.00 |
| Incident recall (real crashes and panics dispatched) | 1.00 |
| Accidental panics filtered (callback, no ambulance) | 5 of 5 (100%) |
| Pothole spikes turned into incidents | 0 |
| Incidents raised by background traffic | 0 |
| Impact to dispatch, event time, p50 / p95 | 0 ms / 0 ms (dispatched on the packet that confirms it) |
| Pipeline compute for the tick that dispatches, p50 / p95 | about 15-20 ms / 15-35 ms (in-process, no network or broker) |
| Minutes saved per dispatched incident vs a 30 min phone call | 12 to 17 min (model, see write-up) |

Broker and network time on Condense is not included; it is recorded separately in `docs/condense-deploy.md` once deployed. The scenarios are the ones the thresholds were tuned on, so treat precision and recall as regression checks, not field accuracy.

## Data generator and the 5 scenarios

The simulator (`pipeline/`) drives about 30 vehicles and 6 ambulances on Bengaluru routes: `cd pipeline && ROLE=simulator python -m gh.main --scenario s1` (`--sink http --url <webhook>` posts to the Condense HTTP Input instead of Kafka). Scenarios: `s1_night_crash`, `s2_panic_deviation`, `s3_accidental_panic`, `s4_ambulance_stuck`, `s5_pothole`. Pass one with `--scenario`, several comma separated, or `all`. To see all of them without any infrastructure use the replay command above. The dashboard header has demo buttons for s1..s5: live, they inject that scenario's packets through the same path as the SOS page (`CONDENSE_WEBHOOK_URL`, or `telemetry.raw`); in replay mode they jump to the scenario.

## What is simulated

Vehicles, incidents, ambulances and tracker packets are synthetic. Hospital locations are approximate public locations. "Minutes saved" is a model: 30 min phone-call baseline minus our dispatch time and ETA.

## Limitations

- No real vehicle or ambulance data; ETAs use straight-line or precomputed routes, not live traffic.
- Thresholds are starting values tuned on synthetic data only.
- Dashboard has one shared operator identity and no login.

## License and attribution

MIT. Map data (c) OpenStreetMap contributors, ODbL. Tiles from tile.openstreetmap.org for demo use.
