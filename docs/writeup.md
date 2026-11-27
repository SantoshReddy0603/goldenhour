# GoldenHour write-up

## Problem
About 1.72 lakh people died on Indian roads in 2023 (MoRTH). Estimates from AIIMS and the Law Commission put roughly 50,000 deaths a year down to missing timely care. Highway ambulance response runs 25-35 minutes, and in a night crash on a black-spot stretch nobody may call. Commercial fleets already carry AIS-140 trackers with panic buttons and accelerometers, but the data is not used to start a response, and accidental presses teach control rooms to ignore alerts.

## Solution
GoldenHour turns tracker telemetry into a response. It detects crashes and rollovers, scores panic presses, filters false alarms, dispatches the nearest free ambulance and trauma hospital, re-assigns a stuck ambulance, and sends the hospital a pre-alert. A control-room dashboard shows each incident's timeline from impact to dispatch.

## Condense usage
HTTP Input receives simulator, SOS page and operator posts. The Data Simulator adds telematics traffic. Our normalizer, detector and dispatcher run as custom transforms; Geofence, Alerts (stillness), Split and ksqlDB hotspots are prebuilt. Ten topics carry the flow from `telemetry.raw` to `dispatch.orders`, and the dashboard reads them with its own consumer group. The dashboard's pipeline strip shows per-topic rate and lag live.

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
