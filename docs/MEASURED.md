# Measured results

Every number below comes from README.md, docs/writeup.md, docs/condense-deploy.md, docs/evidence/condense_hops.json, or a fresh run of the script named in the row. Fresh runs were made in-process (no Kafka) with `PYTHONPATH=pipeline` from the repo root. All data is synthetic (see Limits).

## Detection quality

### Scenario scorecard (tuned scenarios, regression check)

Command: `PYTHONPATH=pipeline python scripts/scorecard.py` (source: `scripts/scorecard.py`, asserted in `tests/test_scenarios.py`). 5 seeds, 15 real events, 30-vehicle background fleet, ground truth = simulator.

| Metric | Result |
|---|---|
| Raw packets to incidents | 40,615 to 20 (1 incident per 2,030 packets) |
| Incident precision | 1.000 |
| Incident recall | 1.000 |
| Accidental panics sent to callback, no ambulance | 5 of 5 |
| Pothole incidents | 0 |
| Incidents from background traffic | 0 |
| Pipeline compute per tick, p50 / p95 (in-process, no broker) | 15.0 ms / 18.2 ms |

README gives "about 15-20 ms / 15-35 ms" for the dispatching tick; the fresh p50/p95 above is over all ticks and falls inside that range.

### Held-out check, 10 unseen seeds

Command: `PYTHONPATH=pipeline python scripts/holdout.py` (source: `scripts/holdout.py`, `tests/holdout.py`, asserted in `tests/test_scenarios.py`). 120 events: crashes anywhere on any route at 30-80 km/h and 4.5-9 g, rollovers, three panic patterns, accidental presses, potholes, hard braking; 2% of packets dropped, 2% duplicated, 2% late.

| Held-out (10 seeds) | Result |
|---|---|
| Crashes and rollovers dispatched | 39 of 40 (the miss lost its only impact packet) |
| Genuine panics escalated | 20 of 20 (12 dispatched, 8 to operator review) |
| Accidental presses, no ambulance | 20 of 20 |
| Potholes and hard brakes, no incident | 40 of 40 |
| Incidents from background traffic | 0 |
| Slowest crash impact to dispatch | 2000 ms (simulated time) |

### Naive rule vs GoldenHour (same held-out packets)

Command: `PYTHONPATH=pipeline python scripts/holdout.py`. Naive rule: ambulance for any packet over 4 g or any panic press.

| | Naive g>4 rule | GoldenHour |
|---|---|---|
| Crashes and rollovers caught | 29 of 40 | 39 of 40 |
| Genuine panics caught | 20 of 20 | 20 of 20 |
| False ambulances (potholes, hard brakes, accidental presses, background) | 35 | 0 |

## Latency on the four live Condense nodes

Source: `docs/condense-deploy.md` ("Per-hop latency on Condense"), raw rows in `docs/evidence/condense_hops.json`. Command: `python scripts/hops.py --window 3600` (needs Condense broker access; run 29 Nov 13:10 IST). 16 incidents (12 dispatched, 4 callbacks), four simulator cycles, 147,210 raw packets. The medians were also recomputed from the JSON file; they match the doc (raw to clean 99.5 ms vs 100 ms in the doc, rounding).

| Hop (node) | Median | Max |
|---|---|---|
| device to `telemetry.raw` (gh-simulator) | 1 ms | 2 ms |
| `telemetry.raw` to `telemetry.clean` (gh-normalizer) | 100 ms | 201 ms |
| `telemetry.clean` to `incidents.candidates` (gh-detector) | 123 ms | 226 ms |
| `incidents.candidates` to `dispatch.orders` (gh-dispatcher) | 154 ms | 307 ms |
| Impact packet to first order, all 16 | 389 ms | 541 ms |

Per scenario, one run on image 1.0.6 (`docs/condense-deploy.md`, "Condense end-to-end results"):

| Scenario | Impact to dispatched |
|---|---|
| s1 night truck crash | 527 ms |
| s2 route-deviation panic | 305 ms |
| s3 accidental press | callback only |
| s4 bus crash, ambulance stuck | 547 ms |
| s5 pothole | no incident |

An earlier run on image 1.0.5 gave 271 / 435 / 291 ms (s1 / s2 / s4). Each hop includes one broker round trip between pods.

## Local stack latency

Source: `docs/condense-deploy.md` ("Local run and measured latency"). Commands: `scripts/run_local.sh all`, then `python scripts/check_e2e.py --prefix <TOPIC_PREFIX>` (needs Docker). Local compose at `--speed 1`.

| Scenario | Impact to detected | Detected to dispatched | Impact to dispatched |
|---|---|---|---|
| s1 night truck crash | 234 ms | 33 ms | 267 ms |
| s2 route-deviation panic | 349 ms | 125 ms | 474 ms |
| s4 bus crash, ambulance stuck | 189 ms | 101 ms | 290 ms |

s3 is callback only and s5 raises no incident. Measured on the local Docker stack.

## Throughput

Command: `PYTHONPATH=pipeline python scripts/bench.py` (source: `scripts/bench.py`). Normalizer, detector and dispatcher in one process on one core, no broker. 840 vehicles, 100,800 packets.

| | Docs (README, writeup, condense-deploy) | Fresh run |
|---|---|---|
| Throughput | about 2,800 packets/s | 2,186 packets/s |
| Per packet | 0.35 ms | p50 453 us |
| Worst tick | not stated | 502 ms for 840 packets (budget 1000 ms at 1 Hz) |

Throughput depends on the machine and its load; across runs it ranged from about 2,200 to 2,800 packets/s.

## Restart recovery

Source: README.md ("Limits" row), `tests/test_units.py`. On start the dispatcher reads its own last 15 min of `dispatch.orders` and rebuilds open incidents and busy ambulances. Checked against the live Condense topic: 52 orders read back in 0.7 s. Measured against the Condense broker.

## Minutes saved (model, not a measurement)

Source: `docs/writeup.md` ("Minutes saved"). Model: minutes saved = 30 min phone-call baseline minus (impact to dispatch + ambulance ETA). The 30 min is the midpoint of the 25-35 min highway response quoted in the docs. ETAs are straight-line or precomputed routes without live traffic.

| Scenario (simulated) | Minutes saved |
|---|---|
| S1 night crash | 16 min |
| S2 panic off route | 17 min |
| S4 bus crash (from the replacement ambulance) | 12 min (23 min if the first had not stalled) |

README summary: 12 to 17 min per dispatched incident. Projection in the write-up: about 12,000-17,000 ambulance-minutes removed per 1,000 comparable incidents. No lives-saved figure is claimed.

## Test suite

Command: `PYTHONPATH=pipeline python -m pytest -q tests`

Fresh run: **201 passed** in 68 s (files: `test_dashboard_api.py`, `test_edge_cases.py`, `test_scenarios.py`, `test_seeds.py`, `test_try.py`, `test_units.py`). The same command runs in CI with `scripts/scorecard.py` and `scripts/holdout.py`.

## Try-it page

URL: https://goldenhour-live.onrender.com/try.html (source: `dashboard/static/try.html`, `tests/test_try.py`; described in `docs/writeup.md`). For each request it runs the real pipeline in-process on the chosen event and shows what a naive over-4 g rule would do next to GoldenHour. Server time per request, measured in-process with FastAPI's test client over 63 requests cycling the 7 event types (after 7 warm-up calls): median 64 ms, p95 84 ms, max 96 ms. Network time to the hosted copy is extra. The hosting is free tier, so the first load after idle can take about 50 s (README).

## Limits

| Item | Status |
|---|---|
| Vehicle, ambulance, tracker data | Simulated (`pipeline/gh/simulator.py`), AIS-140 style packets |
| Hospital and police positions | Approximate |
| Minutes saved | Model, not measured |
| Accuracy | Synthetic data, not field accuracy; thresholds tuned on synthetic scenarios, held-out check is also synthetic |
| ETAs | Straight-line or precomputed routes, no live traffic |
| Condense latency | One workspace, 16 incidents over four simulator cycles; run-to-run spread comes from broker round trips (271 to 527 ms for s1 across two image versions) |
| Normalizer and detector state | In memory, a few seconds of history, rebuilt from the next packets |
| Public dashboard | Replays recorded messages; the Condense broker is only reachable inside the cluster |
| Not measured | Field accuracy, real vehicle or ambulance data, live-traffic ETAs, lives saved, throughput across multiple cores or with a broker, dashboard authentication (none) |
