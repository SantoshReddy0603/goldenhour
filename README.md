# GoldenHour

[![tests](https://github.com/SantoshReddy0603/goldenhour/actions/workflows/tests.yml/badge.svg)](https://github.com/SantoshReddy0603/goldenhour/actions/workflows/tests.yml)

Real-time crash and panic response for Bengaluru buses, trucks and cabs: detect the incident from AIS-140 telemetry, filter false alarms, dispatch the nearest ambulance and trauma hospital in seconds, and show it all on a live control-room dashboard. The pipeline runs on Condense.

**[Live dashboard (no login)](https://goldenhour-live.onrender.com)** · **[Demo video](https://youtu.be/mwhbJberaig)** · **[Passenger SOS page](https://goldenhour-live.onrender.com/sos.html)** · **[Try it yourself](https://goldenhour-live.onrender.com/try.html)** · [Condense deployment](docs/condense-deploy.md) · [Every measured number](docs/MEASURED.md)

![GoldenHour control room: a crash is detected, the nearest ambulance and trauma hospital are dispatched, and the hospital gets a pre-alert](docs/screenshots/dashboard.gif)

| Measured | Naive rule (ambulance for any packet over 4 g or any panic press) | GoldenHour |
|---|---|---|
| Crashes and rollovers dispatched (held-out, 10 unseen seeds) | 29 of 40 | **39 of 40** |
| False ambulances (potholes, hard brakes, accidental presses) | 35 | **0** |
| Impact to dispatch order, on the four live Condense nodes | none | **389 ms median, 541 ms max** (16 incidents) |
| Ambulance waiting time removed (model, vs a 30 min phone call) | none | **12-17 min per incident** |

Measured: on the four live Condense nodes, the first order on `dispatch.orders` follows the impact by 389 ms median (541 ms max) over 16 incidents (12 dispatches, 4 callbacks). On held-out events the thresholds never saw, it dispatches 39 of 40 crashes and rollovers, and sends no ambulance for any of 60 potholes, hard brakes and accidental presses.

## Judges: start here

0. Open the live dashboard: https://goldenhour-live.onrender.com (free hosting, so the first load after idle can take about 50 s). It runs the dashboard backend on the recorded topic messages in `dashboard/replay/sample.jsonl`; the S1 to S5 buttons jump to each scenario, and Passenger SOS opens the phone view. The pipeline itself runs live on Condense (below).
1. See it with no install at all: open `dashboard/static/index.html` in a browser. It plays a bundled 200 s recording of the dashboard (`dashboard/static/replay_static.js`, made by `python dashboard/tools/make_static.py`), and the s1 to s5 buttons jump to each scenario; operator buttons need the backend. The same folder works on any static host.
   With the backend: `pip install -r dashboard/requirements.txt`, then `cd dashboard && python app.py --replay replay/sample.jsonl` and open http://localhost:8080 (demo buttons s1 to s5 jump to each scenario).
2. Run the checks: `pip install -r pipeline/requirements.txt pytest`, then `python -m pytest -q tests`, `python scripts/scorecard.py` and `python scripts/holdout.py` (in-process, no Kafka).
3. Run the full pipeline locally: `scripts/run_local.sh all` (Docker), then `python scripts/check_e2e.py`. On Condense: [docs/condense-deploy.md](docs/condense-deploy.md).
4. On the dashboard: Try it sends your own crash, panic or pothole through the real pipeline code and shows our verdict next to a naive g > 4 rule; the Stream tab in the incident panel shows the newest raw message on each of the five Condense topics, key fields highlighted; the Voice toggle reads each new critical incident aloud; Pipeline (or a click on any topic in the bottom strip) opens a page with a 5-minute rate and lag chart per topic.

| | Status |
|---|---|
| Real | The pipeline code (normalizer, detector, dispatcher) running as four custom nodes on Condense; the dashboard, its Kafka consumer and the SOS page; the offline test suite and scorecard |
| Simulated | All vehicle, ambulance and tracker data (AIS-140 style packets from `pipeline/gh/simulator.py`); hospital and police positions are approximate; "minutes saved" is a model |
| Limits | Normalizer and detector windows are in memory (a few seconds of history, rebuilt from the next packets). The dispatcher's open incidents survive a restart: on start it reads its own last 15 min of `dispatch.orders` back and rebuilds them (`tests/test_units.py`, checked against the live Condense topic: 52 orders read back in 0.7 s) |

Docs: [contract and schemas](docs/event-schemas.md), [write-up](docs/writeup.md), [Condense deployment](docs/condense-deploy.md), [measured results](docs/MEASURED.md), [declarations and rules checklist](docs/declarations.md).

## The problem

- India recorded about 1.72 lakh road deaths in 2023 (MoRTH).
- AIIMS and Law Commission estimates say around 50,000 deaths a year could be avoided with timely care.
- On highways an ambulance often takes 25-35 minutes to arrive, and at night nobody may call at all.
- Panic buttons on AIS-140 trackers fire by accident; control rooms learn to ignore them.

## What it does

- Detects crashes (g-force plus sudden speed drop) and rollovers (tilt) from raw tracker packets, and ignores potholes.
- Scores panic presses (moving or stopped, off route, night, repeated press, tamper) into critical, review or false alarm.
- Dispatches the nearest free ambulance and a trauma hospital, re-assigns if the ambulance does not move for 60 s.
- When there are more critical incidents than free ambulances, the next free unit goes to the incident with the most people on board (a 38-seat bus before a 2-person truck), then the oldest.
- Survives a dispatcher restart: it reads its own recent `dispatch.orders` back and rebuilds open incidents and busy ambulances.
- Voice alerts (header toggle, off by default): the control room hears each new critical incident read out, with vehicle, zone and people on board.
- Operator can approve or dismiss review incidents. Passenger SOS page sends an alert from a phone.
- Dashboard shows the map, incident timeline (impact, detected, confirmed, dispatched), hospital pre-alerts and live pipeline health.
- Coverage map: every accident black spot is ringed green, amber or red by how fast the nearest free ambulance can reach it, so the control room sees where the next crash would wait longest.

![Architecture](docs/architecture.png)

## How we use Condense

The pipeline runs on Condense (workspace "wake up neo") as four custom nodes (the simulator as input, then normalizer, detector and dispatcher as transforms), with the control-room dashboard packaged as a fifth, output node, all built from one image (`Dockerfile`, `ROLE` env picks the stage). The workspace catalog has no prebuilt HTTP Input, Geofence, Alerts, Split or ksqlDB nodes, so every stage is our code.

| Node | `ROLE` | Reads | Writes |
|---|---|---|---|
| `gh-simulator` (input) | simulator | `dispatch.orders` (ambulances move after an order) | `telemetry.raw` |
| `gh-normalizer` | normalizer | `telemetry.raw` | `telemetry.clean` |
| `gh-detector` | detector | `telemetry.clean` | `telemetry.enriched`, `incidents.candidates` |
| `gh-dispatcher` | dispatcher (`DISPATCH_INPUT=candidates`) | `telemetry.clean`, `incidents.candidates` | `dispatch.orders` |
| `gh-dashboard` (output, HTTPS exposed) | dashboard | all five topics | the control-room web page and WebSocket; demo buttons and the SOS page write `telemetry.raw` |

Zone checks (black spots, hospital areas) and the stillness check run inside the detector and dispatcher, not in separate nodes. Five topics carry the flow on Condense: `telemetry.raw`, `telemetry.clean`, `telemetry.enriched`, `incidents.candidates`, `dispatch.orders`. The contract defines 10 topics in total (the limit); `geofence.events`, `alerts.stillness`, `incidents.critical`, `incidents.review` and `hotspots` are optional inputs for prebuilt nodes and are not written on Condense. Topic names are `<prefix>.<topic>`, for example `wake-up-neo_.telemetry.raw`. Schemas: [docs/event-schemas.md](docs/event-schemas.md).

## Where to look, by judging criterion

| Criterion | Evidence |
|---|---|
| Use of Condense (30) | Four custom Transform nodes plus the `gh-dashboard` output node (HTTPS exposed) on one image, topic table above, measured end-to-end and per-node latency on Condense in [docs/condense-deploy.md](docs/condense-deploy.md) (raw rows in `docs/evidence/condense_hops.json`), screenshot `docs/screenshots/condense_pipeline_running.jpg` |
| Mobility impact (25) | Problem figures above, minutes-saved card on the dashboard, [docs/writeup.md](docs/writeup.md), the [try page](https://goldenhour-live.onrender.com/try.html) (naive g>4 rule vs GoldenHour on the same input) |
| Technical completeness (20) | Test suite in `tests/` (`python -m pytest -q tests`), scorecard on the tuned scenarios plus a held-out check on unseen randomised events with packet loss (`scripts/holdout.py`), throughput bench (`scripts/bench.py`), local compose, retry and reconnect in every Kafka client, dispatcher restart recovery from `dispatch.orders` |
| Innovation (15) | False-alarm triage of panic presses, stuck-ambulance re-assignment, people-on-board priority when ambulances run short, hospital pre-alert, live golden-hour coverage map (each black spot coloured by the ETA of the nearest free ambulance, turning red the moment that unit is dispatched) |
| Presentation (10) | Live dashboard, GIF at the top, screenshots below, demo buttons, [demo video](https://youtu.be/mwhbJberaig), [docs/video-script.md](docs/video-script.md) |

## Screenshots

<table>
<tr>
<td align="center" width="25%"><a href="docs/screenshots/replay_s1_s3_dispatch.png"><img src="docs/screenshots/replay_s1_s3_dispatch.png" alt="S1 dispatch"></a><br>S1 night crash dispatched, S3 press sent to callback</td>
<td align="center" width="25%"><a href="docs/screenshots/replay_s2_panic.png"><img src="docs/screenshots/replay_s2_panic.png" alt="S2 panic"></a><br>S2 panic off route, ambulance and police unit</td>
<td align="center" width="25%"><a href="docs/screenshots/replay_s4_assigned.png"><img src="docs/screenshots/replay_s4_assigned.png" alt="S4 assigned"></a><br>S4 bus crash, first ambulance assigned</td>
<td align="center" width="25%"><a href="docs/screenshots/replay_s4_reassigned.png"><img src="docs/screenshots/replay_s4_reassigned.png" alt="S4 reassigned"></a><br>S4 re-assigned to the next unit after 60 s</td>
</tr>
<tr>
<td align="center"><a href="docs/screenshots/replay_s5_pothole.png"><img src="docs/screenshots/replay_s5_pothole.png" alt="S5 pothole"></a><br>S5 pothole spike, no incident</td>
<td align="center"><a href="docs/screenshots/sos.png"><img src="docs/screenshots/sos.png" alt="SOS page"></a><br>Passenger SOS page on a phone</td>
<td align="center"><a href="docs/screenshots/condense_pipeline_running.jpg"><img src="docs/screenshots/condense_pipeline_running.jpg" alt="Condense pipeline"></a><br>Pipeline running on Condense</td>
<td align="center"><a href="docs/screenshots/try.png"><img src="docs/screenshots/try.png" alt="Try page"></a><br>Try page: naive rule vs GoldenHour</td>
</tr>
</table>

## Repo layout

- `pipeline/` simulator and Kafka transforms (one image, `ROLE` env)
- `dashboard/` FastAPI + WebSocket backend, static Leaflet frontend, `static/sos.html` passenger page
- `dashboard/replay/sample.jsonl` recorded messages for all scenarios (no Kafka needed)
- `dashboard/static/replay_static.js` the dashboard's own message stream for one replay pass, so `index.html` runs from disk
- `ksql/` optional hotspots query, not deployed on Condense
- `docs/` contract, architecture, write-up, declarations, video script, screenshots
- `docker-compose.yml` local Redpanda plus all roles

## Setup

Local, no Condense (Docker): `scripts/run_local.sh all` starts Redpanda, creates the topics, runs normalizer, detector and dispatcher, then plays all five scenarios. For the dashboard on live topics: `docker compose --profile dashboard up -d dashboard`, then open http://localhost:8080. The passenger SOS page is http://localhost:8080/sos.html. Check the run with `python scripts/check_e2e.py --prefix <TOPIC_PREFIX>` (reads the last 15 minutes by default, `--window <seconds>` changes it; broker and SASL settings come from the same env variables as the pipeline). Packets the normalizer rejects are counted by reason (`bad_ts`, `future_ts`, `duplicate`, ...) and shown under `rejected` on its health endpoint.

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
| Per node on Condense, median over 16 incidents (normalizer / detector / dispatcher) | 100 ms / 123 ms / 154 ms, impact to first order median 389 ms, max 541 ms (`python scripts/hops.py`) |
| Throughput, all three stages on one core, no broker | about 2,200-2,800 packets/s depending on the machine (that many vehicles at 1 Hz), 0.35-0.45 ms per packet (`python scripts/bench.py`) |
| Pipeline compute for the tick that dispatches, p50 / p95 | about 15-20 ms / 15-35 ms (in-process, no network or broker) |
| Minutes saved per dispatched incident vs a 30 min phone call | 12 to 17 min (model, see write-up) |
| Golden-hour coverage: black spots a free ambulance reaches within 10 min (replay start / after S1 dispatch) | 1 of 4 / 1 of 4; NH44-07 goes from 14 min (amber) to red once AMB-108-05 is busy |

Condense end-to-end numbers, per scenario, are in `docs/condense-deploy.md`. The scenarios above are the ones the thresholds were tuned on, so they are regression checks. The held-out check (`python scripts/holdout.py`, also asserted in `tests/test_scenarios.py`) uses events the thresholds never saw: 10 unseen seeds, crashes anywhere on any route at 30 to 80 km/h and 4.5 to 9 g, rollovers, three panic patterns, accidental presses, potholes and hard braking, with 2% of packets dropped, 2% duplicated and 2% late.

| Held-out (10 seeds, 120 events) | Result |
|---|---|
| Crashes and rollovers dispatched | 39 of 40 (the miss: the only packet with the impact was dropped) |
| Genuine panics escalated | 20 of 20 (12 dispatched, 8 to operator review) |
| Accidental presses, no ambulance sent | 20 of 20 |
| Potholes and hard brakes, no incident | 40 of 40 |
| Incidents from background traffic | 0 |
| Slowest crash impact to dispatch | 2 s (simulated time) |

Naive rule vs GoldenHour on the same held-out packets (naive: send an ambulance on any packet over 4 g or any panic press; `python scripts/holdout.py`, shown in the dashboard footer):

| Held-out (10 seeds) | Naive g>4 rule | GoldenHour |
|---|---|---|
| Crashes and rollovers caught | 29 of 40 | 39 of 40 |
| Genuine panics caught | 20 of 20 | 20 of 20 |
| False ambulances (potholes, hard brakes, accidental presses) | 35 | 0 |

It is still synthetic data, not field accuracy.

## Data generator and the 5 scenarios

The simulator (`pipeline/`) drives about 30 vehicles and 6 ambulances on Bengaluru routes: `cd pipeline && ROLE=simulator python -m gh.main --scenario s1` (`--sink http --url <webhook>` posts to a webhook instead of Kafka). Scenarios: `s1_night_crash`, `s2_panic_deviation`, `s3_accidental_panic`, `s4_ambulance_stuck`, `s5_pothole`. Pass one with `--scenario`, several comma separated, or `all`.

| Scenario | What you should see |
|---|---|
| s1 night truck crash on NH44 | critical crash, nearest ambulance and trauma hospital assigned within a second, hospital pre-alert, then enroute |
| s2 bus leaves its route, stops, panic held | critical panic with reasons (off route, stopped, night, held), ambulance plus police unit |
| s3 one short press on a moving bus | false alarm, callback order, no ambulance |
| s4 bus crash, first ambulance does not move | assigned, then reassigned to the next unit after 60 s |
| s5 pothole spike | impact flag on the packet, no incident |

To see all of them without any infrastructure use the replay command above. The dashboard header has demo buttons for s1..s5: live, they inject that scenario's packets through the same path as the SOS page (`CONDENSE_WEBHOOK_URL`, or `telemetry.raw`); in replay mode they jump to the scenario.

## What is simulated

Vehicles, incidents, ambulances and tracker packets are synthetic. Hospital locations are approximate public locations. "Minutes saved" is a model: 30 min phone-call baseline minus our dispatch time and ETA.

## Limitations

- No real vehicle or ambulance data; ETAs use straight-line or precomputed routes, not live traffic.
- Thresholds are starting values tuned on synthetic data only.
- Dashboard has one shared operator identity and no login.

## License and attribution

MIT. Map data (c) OpenStreetMap contributors, ODbL. Tiles from tile.openstreetmap.org for demo use.

### Dashboard history storage


The dashboard SQLite history is also mounted at /app/data through the named dashboard_data volume in Docker Compose. File-backed SQLite uses WAL mode and a five-second busy timeout to improve concurrent read/write behavior; replay mode continues to use an in-memory database.
