# GoldenHour write-up

## Problem
About 1.72 lakh people died on Indian roads in 2023 (MoRTH). Estimates from AIIMS and the Law Commission put roughly 50,000 deaths a year down to missing timely care. Highway ambulance response runs 25-35 minutes, and in a night crash on a black-spot stretch nobody may call. Commercial fleets already carry AIS-140 trackers with panic buttons and accelerometers, but the data is not used to start a response, and accidental presses teach control rooms to ignore alerts.

## Solution
GoldenHour turns tracker telemetry into a response. It detects crashes and rollovers, scores panic presses, filters false alarms, dispatches the nearest free ambulance and trauma hospital, re-assigns a stuck ambulance, and sends the hospital a pre-alert. When critical incidents outnumber free ambulances, the next free unit goes to the incident with the most people on board, then the oldest. The dispatcher keeps no local database: on restart it reads its own last 15 min of `dispatch.orders` back and rebuilds open incidents and busy ambulances, so a redelivered candidate never sends a second ambulance. A control-room dashboard shows each incident's timeline from impact to dispatch.

## Condense usage
The pipeline runs in the Condense workspace "wake up neo" as four custom Transform nodes built from one image: `gh-simulator` (writes `telemetry.raw`), `gh-normalizer`, `gh-detector` and `gh-dispatcher` (`DISPATCH_INPUT=candidates`, reads `incidents.candidates`). The workspace catalog has no prebuilt HTTP Input, Geofence, Alerts, Split or ksqlDB nodes, so none are used: zone checks run in the detector and stillness confirmation in the dispatcher. Five topics carry the flow from `telemetry.raw` to `dispatch.orders` (10 are defined in the contract, the rest are optional and not written on Condense), and the dashboard reads them with its own consumer group. The dashboard's pipeline strip shows per-topic rate and lag live.

## Results
Scored against the simulator's ground truth (all five scenarios over background traffic, 5 seeds, 15 real events): incident precision 1.00, recall 1.00, 5 of 5 accidental panics filtered, 0 pothole incidents, 0 incidents from background traffic. On the local stack impact to dispatch measures 267 ms (s1), 474 ms (s2) and 290 ms (s4) wall clock. On the four Condense nodes it measures 527 ms (s1), 305 ms (s2) and 547 ms (s4), broker hops included. The pipeline needs about 15-35 ms of compute for the dispatching tick (p95, in-process, excluding broker and network). Reproduce with `python scripts/scorecard.py`; `tests/test_scenarios.py` asserts it. The scenarios are what the thresholds were tuned on, so these are regression checks. A held-out check on events the thresholds never saw (10 unseen seeds, crashes anywhere on any route at 30-80 km/h and 4.5-9 g, rollovers, three panic patterns, accidental presses, potholes and hard braking, with 2% of packets dropped, 2% duplicated and 2% late) dispatches 39 of 40 crashes and rollovers (the miss lost its only impact packet), escalates 20 of 20 genuine panics, sends no ambulance for 20 of 20 accidental presses and raises nothing for 40 of 40 potholes and hard brakes (`python scripts/holdout.py`). On the same held-out packets a naive rule (an ambulance for any packet over 4 g or any panic press) catches 29 of 40 crashes and rollovers (it misses rollovers, which stay under 4 g) and 20 of 20 panics, but sends 35 false ambulances (all 20 accidental presses plus potholes over 4 g); GoldenHour sends 0. Per node on Condense, over 16 incidents in four simulator cycles, the median hop is 100 ms (normalizer), 123 ms (detector) and 154 ms (dispatcher), impact to order median 389 ms, max 541 ms (`python scripts/hops.py`); most of that is the broker round trip, since the three stages take about 0.35 ms per packet in-process, about 2,800 packets/s on one core (`python scripts/bench.py`).

## Minutes saved (estimate)
Model: minutes saved = 30 min phone-call baseline - (impact to dispatch + ambulance ETA). The 30 min is the midpoint of the 25-35 min highway response quoted above. In the simulated scenarios this gives 16 min (S1 night crash), 17 min (S2 panic off route) and 12 min (S4, counted from the replacement ambulance after the first one stalls; 23 min if it had not). Projection, labelled an estimate: for every 1,000 comparable highway incidents dispatched this way, about 12,000-17,000 ambulance-minutes of waiting are removed. We do not claim a number of lives saved; the roughly 50,000 deaths a year linked to missing timely care (AIIMS and Law Commission figures above, against 1.72 lakh road deaths in 2023 per MoRTH) only show the size of the problem. ETAs are straight-line or precomputed routes without live traffic, so real savings will be smaller on congested roads.

## Stack
Python 3.12, confluent-kafka, FastAPI, WebSocket, SQLite, Leaflet and OpenStreetMap, plain HTML/JS, Docker.

## Challenges
- Staying under 10 topics: false alarms share `incidents.review` and operator actions travel through `telemetry.raw`.
- Telling a pothole from a crash: a g-spike alone is ignored; a speed drop or a tilt is required, and stillness afterwards only confirms the impact.
- Prebuilt Geofence, Alerts and Split nodes were not in the workspace catalog, so the dispatcher reads candidates and confirms stillness itself.

## Limitations
Synthetic data only; approximate hospital positions; ETAs not traffic-aware; thresholds tuned on simulated scenarios (checked on held-out synthetic events, not field data); no authentication on the dashboard.

## Next steps
Real tracker integration through iTriangle-style AIS-140 feeds, live traffic routing, ambulance GPS from 108 services, hospital bed availability, operator login and audit log.
