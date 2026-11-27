# GoldenHour write-up

## Problem
About 1.72 lakh people died on Indian roads in 2023 (MoRTH). Estimates from AIIMS and the Law Commission put roughly 50,000 deaths a year down to missing timely care. Highway ambulance response runs 25-35 minutes, and in a night crash on a black-spot stretch nobody may call. Commercial fleets already carry AIS-140 trackers with panic buttons and accelerometers, but the data is not used to start a response, and accidental presses teach control rooms to ignore alerts.

## Solution
GoldenHour turns tracker telemetry into a response. It detects crashes and rollovers, scores panic presses, filters false alarms, dispatches the nearest free ambulance and trauma hospital, re-assigns a stuck ambulance, and sends the hospital a pre-alert. A control-room dashboard shows each incident's timeline from impact to dispatch.

## Condense usage
HTTP Input receives simulator, SOS page and operator posts. The Data Simulator adds telematics traffic. Our normalizer, detector and dispatcher run as custom transforms; Geofence, Alerts (stillness), Split and ksqlDB hotspots are prebuilt. Ten topics carry the flow from `telemetry.raw` to `dispatch.orders`, and the dashboard reads them with its own consumer group. The dashboard's pipeline strip shows per-topic rate and lag live.

## Results
Scored against the simulator's ground truth (all five scenarios over background traffic, 5 seeds, 15 real events): incident precision 1.00, recall 1.00, 5 of 5 accidental panics filtered, 0 pothole incidents, 0 incidents from background traffic. Impact to dispatch is 0 ms in event time (the order is cut on the packet that confirms the incident) and the pipeline needs about 15-35 ms of compute for the dispatching tick (p95, in-process, excluding broker and network). Reproduce with `python scripts/scorecard.py`; `tests/test_scenarios.py` asserts it. The scenarios are what the thresholds were tuned on, so these are regression checks, not field accuracy.

## Minutes saved (estimate)
Model: minutes saved = 30 min phone-call baseline - (impact to dispatch + ambulance ETA). The 30 min is the midpoint of the 25-35 min highway response quoted above. In the simulated scenarios this gives 16 min (S1 night crash), 17 min (S2 panic off route) and 12 min (S4, counted from the replacement ambulance after the first one stalls; 23 min if it had not). Projection, labelled an estimate: for every 1,000 comparable highway incidents dispatched this way, about 12,000-17,000 ambulance-minutes of waiting are removed. We do not claim a number of lives saved; the roughly 50,000 deaths a year linked to missing timely care (AIIMS and Law Commission figures above, against 1.72 lakh road deaths in 2023 per MoRTH) only show the size of the problem. ETAs are straight-line or precomputed routes without live traffic, so real savings will be smaller on congested roads.

## Stack
Python 3.12, confluent-kafka, FastAPI, WebSocket, SQLite, Leaflet and OpenStreetMap, plain HTML/JS, Docker.

## Challenges
- Staying under 10 topics: false alarms share `incidents.review` and operator actions travel through the HTTP input.
- Telling a pothole from a crash: a g-spike alone is ignored; speed drop, tilt and stillness are required.
- Prebuilt stage output formats may differ from expectations, so the dispatcher accepts candidates directly if Split is absent.

## Limitations
Synthetic data only; approximate hospital positions; ETAs not traffic-aware; thresholds tuned on simulated scenarios; no authentication on the dashboard.

## Next steps
Real tracker integration through iTriangle-style AIS-140 feeds, live traffic routing, ambulance GPS from 108 services, hospital bed availability, operator login and audit log.
