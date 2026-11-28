# Deploying GoldenHour on Condense

One image, four roles. The image is built from the root `Dockerfile` (python:3.12-slim, entry `python -m gh.main`).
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

## Dockerfile expectations

- Context is the repo root; the image copies `pipeline/gh` and `data` only (see `.dockerignore`).
- No build arguments. Runtime config is all ENV. The process runs until SIGTERM, then flushes and exits cleanly.
- Image size is small (slim base plus confluent-kafka wheels). It reconnects with backoff when the broker is away.

## Deploy each role as a custom transform

1. Push the repo, point Condense at the root `Dockerfile`.
2. Create three custom transforms from the same image with `ROLE=normalizer`, `detector`, `dispatcher`. Set the ENV above.
   Wire inputs and outputs to the topics in the table; the health `PORT` is optional.
3. Create the simulator the same way with `ROLE=simulator`, or run it from a laptop: `python -m gh.main --scenario all --sink http --url $CONDENSE_WEBHOOK_URL`.

## Condense workspace status (28 Nov)

The workspace catalog (free plan, v3.0.0) lists only Scania, NATS and Data Simulator connectors and no prebuilt transforms, so
HTTP Input, Geofence, Alerts, Split and KSQL are not available there. The deployed pipeline therefore uses the same image for every stage:
`gh-normalizer`, `gh-detector` and `gh-dispatcher` run (screenshot: `docs/screenshots/condense_pipeline_running.jpg`), the dispatcher is set to
`DISPATCH_INPUT=candidates` (no Split) and confirms stillness itself, and input comes from a fourth node cloned from `gh-normalizer` with
`ROLE=simulator`, `SIM_SCENARIO=<s1..s5|all>`, writing straight to `wake-up-neo_.telemetry.raw`. Needs the image version that includes the `SIM_*` variables.

## Prebuilt connectors and utilities (when available in a workspace)

- **HTTP Input connector**: webhook that writes to `telemetry.raw`. Used by the simulator (`--sink http`), the SOS page and operator actions.
- **Geofence utility**: input `telemetry.clean`, output `geofence.events`; zones are the black spots and hospital areas in `data/places.json`.
- **Alerts utility**: rule `impact_recent == true AND speed_kmph < 3` held 10 s, grouped by `vehicle_id`, input `telemetry.enriched`, output `alerts.stillness`.
- **Split utility**: input `incidents.candidates`; rule 1 `severity == "critical"` to `incidents.critical`, everything else to `incidents.review`.
- **KSQL**: `ksql/hotspots.sql` reads `telemetry.enriched` and writes `hotspots` (5 minute tumbling count of harsh events per geohash-6 cell). Replace `PREFIX` with the team prefix.
- **Outputs**: `dispatch.orders`, `incidents.critical`, `incidents.review`, `hotspots` feed the dashboard.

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

Condense latencies will be higher (network hops through Split and Alerts); record them here after the first deploy.
