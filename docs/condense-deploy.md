# Deploying GoldenHour on Condense

One image, five roles (four pipeline stages plus the dashboard). The image is built from the root `Dockerfile` (python:3.12-slim, entry `python -m gh.main`).
`ROLE` picks the transform: `normalizer`, `detector`, `dispatcher` or `simulator`.

## Environment variables

Condense injects nothing by itself, so every value below is set as an ENV on the transform. Names are also read in
upper and lower case, and a few aliases are accepted.

| Variable | Used for | Notes |
| --- | --- | --- |
| `ROLE` | role to run | required |
| `TOPIC_PREFIX` | topic names are `${TOPIC_PREFIX}.telemetry.raw` ... | default `gh` |
| `KAFKA_BOOTSTRAP` | broker address | aliases `KAFKA_BOOTSTRAP_SERVERS`, `BOOTSTRAP_SERVERS`, `KAFKA_BOOTSTRAP_SERVER_URL` (the name Condense's own connectors use). In-cluster default of Condense connectors: `my-cluster-kafka-bootstrap.kafka:9092` |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT`, `SASL_PLAINTEXT` or `SASL_SSL` | default `SASL_PLAINTEXT` when a username is set, else `PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | default `SCRAM-SHA-512` | |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | credentials | aliases `KAFKA_USERNAME`, `KAFKA_PASSWORD`; set in the Condense secret store or your local `.env`, never in files |
| `KAFKA_SSL_CA_LOCATION` | optional CA file | |
| `GROUP_ID` | consumer group (alias `KAFKA_CONSUMER_GROUP`) | default `${TOPIC_PREFIX}-gh-${ROLE}` |
| `INPUT_TOPICS`, `OUTPUT_TOPIC` | override topics | optional; Condense transforms usually set these from the pipeline wiring |
| `DISPATCH_INPUT` | dispatcher only | `split` (default: reads `incidents.critical` and `incidents.review`) or `candidates` (reads `incidents.candidates` directly, no Split needed) |
| `PORT` or `HEALTH_PORT` | optional health endpoint | `GET /` returns 200 while the loop runs; must match the port Condense exposes |
| `GH_DATA_DIR` | routes and places JSON | `/app/data` in the image |
| `CONDENSE_WEBHOOK_URL`, `CONDENSE_WEBHOOK_TOKEN` | simulator http sink | token is sent as a Bearer header |
| `SIM_SCENARIO`, `SIM_SPEED`, `SIM_DURATION`, `SIM_SINK` | simulator only | same as the `--scenario`, `--speed`, `--duration`, `--sink` flags (`SIM_SCENARIO=s1` or `all`), so a Condense node can run a scenario without a command line |

## Topics per role

| Role | Reads | Writes |
| --- | --- | --- |
| normalizer | `telemetry.raw` | `telemetry.clean` |
| detector | `telemetry.clean`, optional `geofence.events` | `telemetry.enriched`, `incidents.candidates` |
| dispatcher | `telemetry.clean`, `alerts.stillness`, `incidents.critical`, `incidents.review` | `dispatch.orders` |
| simulator | `dispatch.orders` (ambulances move after an order) | `telemetry.raw` or the HTTP webhook |

Only the 10 contract topics are used. Bad packets are logged and counted, not forwarded. Operator actions arrive as
`{"kind":"operator",...}` on `telemetry.raw`, pass through the normalizer to `telemetry.clean`, and the dispatcher reads them there.

Restart recovery: on start the dispatcher reads its own last 15 min of `dispatch.orders` back (from the record timestamps, up to the
end offsets at that moment, without committing a group) and rebuilds open incidents and busy ambulances, so a pod restart neither
drops an open incident nor sends a second ambulance when the candidate is redelivered. Needs an image newer than 1.0.6 on `gh-dispatcher`;
the read-back itself was checked against the live `wake-up-neo_.dispatch.orders` topic (52 orders from the last hour in 0.7 s).

## Dockerfile expectations

- Context is the repo root; the image copies `pipeline/gh`, `data` and `dashboard` (see `.dockerignore`).
- No build arguments. Runtime config is all ENV. The process runs until SIGTERM, then flushes and exits cleanly.
- Image size is small (slim base plus confluent-kafka wheels). It reconnects with backoff when the broker is away.

## Deploy each role as a custom transform

1. Push the repo, point Condense at the root `Dockerfile`.
2. Create four custom transforms from the same image with `ROLE=simulator` (the input stage), `normalizer`, `detector`, `dispatcher` (`DISPATCH_INPUT=candidates`). Set the ENV above.
   Wire inputs and outputs to the topics in the table; the health `PORT` is optional.
3. The simulator can also run from a laptop: `python -m gh.main --scenario all` with the Kafka ENV set, or `--sink http --url $CONDENSE_WEBHOOK_URL` for a webhook.

## Condense workspace status (28 Nov)

The workspace catalog (free plan, v3.0.0) lists only Scania, NATS and Data Simulator connectors and no prebuilt transforms, so
HTTP Input, Geofence, Alerts, Split and KSQL are not available there. The deployed pipeline therefore uses the same image for every stage:
`gh-normalizer`, `gh-detector`, `gh-dispatcher` and `gh-simulator` run (screenshot: `docs/screenshots/condense_pipeline_running.jpg`). The dispatcher is set to
`DISPATCH_INPUT=candidates` (no Split) and confirms stillness itself. Input comes from the fourth node, `gh-simulator`, with
`ROLE=simulator`, `SIM_SCENARIO=<s1..s5|all>`, writing straight to `wake-up-neo_.telemetry.raw`. Image version 1.0.6.

## Optional prebuilt stages (not available in this workspace)

Not deployed. The contract in `docs/event-schemas.md` lists them, and the code reads their topics if a workspace has them:
HTTP Input webhook (writes `telemetry.raw`), Geofence (`geofence.events`), Alerts (`alerts.stillness`), Split (`incidents.critical`, `incidents.review`)
and KSQL (`ksql/hotspots.sql`, writes `hotspots`; replace `PREFIX` with the team prefix).

## Condense end-to-end results

Run on the four Condense nodes (image 1.0.6, `SIM_SCENARIO=all`, `SIM_SPEED=1`, 29 Nov 01:04 IST), read back from
`wake-up-neo_.incidents.candidates` and `wake-up-neo_.dispatch.orders` in the Kafka portal. Impact time is the crash packet's
event time; detected and dispatched are wall-clock stamps written by the detector and dispatcher nodes.

| Scenario | Outcome on dispatch.orders | impact -> detected | detected -> dispatched | impact -> dispatched |
| --- | --- | --- | --- | --- |
| s1 night truck crash | assigned AMB-108-05 + PCR-ECT-1, enroute 2 s later | 347 ms | 180 ms | 527 ms |
| s2 route-deviation panic | assigned AMB-108-03 + PCR-MAR-1, enroute | 164 ms | 141 ms | 305 ms |
| s3 accidental press | callback, no ambulance | - | - | - |
| s4 bus crash, ambulance stuck | assigned AMB-108-06, reassigned to AMB-108-04 after 60 s without movement, enroute | 358 ms | 189 ms | 547 ms |
| s5 pothole | no incident | - | - | - |

Four candidates and no false dispatch over the run. An earlier run on image 1.0.5 gave 271 / 435 / 291 ms (s1 / s2 / s4)
impact to dispatched; the spread between runs comes from broker round trips between the nodes.

### Per-hop latency on Condense

`python scripts/hops.py --window 3600` reads the record timestamps each node writes on the five topics and follows the packet
that triggered every incident through the pipeline. Run on 29 Nov 13:10 IST over the last hour: four simulator cycles,
16 incidents (12 dispatched, 4 accidental presses sent to callback), 147,210 raw packets. Rows: `docs/evidence/condense_hops.json`.

| Hop (node) | median | max |
| --- | --- | --- |
| device -> `telemetry.raw` (gh-simulator) | 1 ms | 2 ms |
| `telemetry.raw` -> `telemetry.clean` (gh-normalizer) | 100 ms | 201 ms |
| `telemetry.clean` -> `incidents.candidates` (gh-detector) | 123 ms | 226 ms |
| `incidents.candidates` -> `dispatch.orders` (gh-dispatcher) | 154 ms | 307 ms |
| impact packet -> first order, all 16 | 389 ms | 541 ms |

Each hop is the node's processing plus one broker round trip. Most of the time is the round trip between pods, not our code:
the same three stages take under 0.5 ms per packet in-process (`python scripts/bench.py`).

## Local run and measured latency

```
scripts/run_local.sh all          # compose up, then scenarios s1..s5 over the background fleet (200 s at 1x)
python scripts/check_e2e.py --prefix <TOPIC_PREFIX>
```
Compose services: `redpanda`, `topics` (creates the 10 topics), `normalizer`, `detector`, `dispatcher`, `simulator` (profile `sim`),
`dashboard` (profile `dashboard`). Local compose has no Split or Alerts utility, so the dispatcher runs with `DISPATCH_INPUT=candidates`
and confirms stillness itself.

Measured on the local stack at `--speed 1` (impact time is the simulated crash packet's event time, wall-clock stamps from the pipeline):

| Scenario | Outcome on dispatch.orders | impact -> detected | detected -> dispatched | impact -> dispatched |
| --- | --- | --- | --- | --- |
| s1 night truck crash | assigned, enroute | 234 ms | 33 ms | 267 ms |
| s2 route-deviation panic | assigned, enroute (police unit set) | 349 ms | 125 ms | 474 ms |
| s3 accidental press | callback, no ambulance | - | - | - |
| s4 bus crash, ambulance stuck | assigned, reassigned | 189 ms | 101 ms | 290 ms |
| s5 pothole | no incident | - | - | - |

Condense latencies include the broker hops between the four nodes (results above).

## Dashboard node and public demo

The same image runs the control room with `ROLE=dashboard` (FastAPI on `DASHBOARD_PORT`, default 8080; the dashboard packages are in the image, so no extra build). On Condense it is a fifth service, `gh-dashboard`, with Expose HTTP(s) on port 8080 and the same Kafka variables and `TOPIC_PREFIX` as the other four. It consumes every contract topic that exists (the five written on Condense), and its demo buttons and SOS page write packets to `telemetry.raw`, so a button press travels through all four pipeline nodes and comes back on the map.

A public copy that needs no Condense login runs at https://goldenhour-live.onrender.com (Render free plan, Python runtime). It replays recorded topic messages (`dashboard/replay/sample.jsonl`) because the Condense broker is only reachable inside the cluster. Build `pip install -r dashboard/requirements.txt`, start `cd dashboard && python app.py --replay replay/sample.jsonl --port $PORT` with `PYTHONPATH` pointing at `pipeline/` and `GH_DATA_DIR` at `data/`.
