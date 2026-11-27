# GoldenHour event contract

All topics start with the team prefix `${P}` (set in `.env` as `TOPIC_PREFIX`, e.g. `byte-runners`).
HARD LIMIT: organisers allow at most 10 Kafka topics per team. Exactly these 10 exist:
`telemetry.raw`, `telemetry.clean`, `geofence.events`, `telemetry.enriched`, `incidents.candidates`, `alerts.stillness`,
`incidents.critical`, `incidents.review`, `dispatch.orders`, `hotspots` (ksqlDB table). No DLQ topic, no control topic.
All messages are JSON, UTF-8. Times are epoch milliseconds. Message key = `vehicle_id` (or `incident_id` for incident topics).

## Pipeline

| # | Stage | Kind on Condense | Reads | Writes |
|---|---|---|---|---|
| 1 | HTTP Input (Webhook) | prebuilt connector | POSTs from vehicle simulator and SOS page | `${P}.telemetry.raw` |
| 2 | Data Simulator (Telematics) | prebuilt connector | built in | `${P}.telemetry.raw` |
| 3 | `normalizer` | custom transform | `telemetry.raw` | `telemetry.clean` |
| 4 | Geofence | prebuilt transform | `telemetry.clean` | `geofence.events` |
| 5 | `detector` | custom transform | `telemetry.clean`, `geofence.events` | `telemetry.enriched`, `incidents.candidates` |
| 6 | Alerts utility | prebuilt utility | `telemetry.enriched` | `alerts.stillness` |
| 7 | Split utility | prebuilt utility | `incidents.candidates` | `incidents.critical` (severity=critical), `incidents.review` (everything else: review + false_alarm) |
| 8 | `dispatcher` | custom transform | `incidents.critical`, `incidents.review`, `alerts.stillness`, `telemetry.clean` | `dispatch.orders` |
| - | ksqlDB | Condense KSQL | `telemetry.enriched` | `hotspots` table |
| - | Dashboard backend | outside Condense | output topics | operator actions POSTed to the HTTP input -> `telemetry.raw` |

Prebuilt stages (2, 4, 6, 7) add value but the demo must not break if their output format differs from what we expect:
the dispatcher also accepts critical incidents straight from `incidents.candidates` when Split is not deployed (env `DISPATCH_INPUT`).

## 1. Raw packet (`telemetry.raw`), AIS-140 flavoured, from the vehicle simulator

```json
{"imei":"861234050001234","vehicle_reg":"KA01F4521","vehicle_type":"bus","packet_type":"NR",
 "frame_no":1042,"device_ts":1764290000000,"lat":12.9352,"lat_dir":"N","lon":77.6245,"lon_dir":"E",
 "speed":38.5,"heading":112,"ign":1,"main_pwr":1,"emergency_status":0,"tamper":"C",
 "ax":0.02,"ay":-0.11,"az":1.01,"tilt":3.0,"gsm":24,"route_id":"500D","src":"ais140-sim"}
```
`packet_type`: NR normal, EA emergency (panic), HA harsh accel, HB harsh brake, RT rash turn, TA tamper, IN ignition on, IF ignition off.
SOS page posts `{"src":"sos-app","vehicle_reg":...,"lat":...,"lon":...,"device_ts":...,"note":"..."}`.
Condense Data Simulator (telematics profile) packets are also accepted; the normalizer maps their fields (verify real field names on first run).

## 2. Canonical packet (`telemetry.clean`)

```json
{"schema":"gh.telemetry.v1","vehicle_id":"KA01F4521","vehicle_type":"bus","source":"ais140-sim",
 "ts":1764290000000,"ingest_ts":1764290000180,"seq":1042,"lat":12.9352,"lon":77.6245,
 "speed_kmph":38.5,"heading_deg":112,"ignition":true,"main_power":true,"panic":false,
 "accel_g":{"x":0.02,"y":-0.11,"z":1.01},"tilt_deg":3.0,"route_id":"500D","packet_type":"NR"}
```
Normalizer drops malformed packets (logged with a reason and counted; no DLQ topic because of the 10-topic limit), drops duplicates (vehicle_id+seq), and flags
out-of-order packets (`late:true`) instead of dropping them.

## 3. Enriched packet (`telemetry.enriched`)
Canonical packet plus: `impact_recent` (bool, impact within last 60 s), `still` (bool, speed < 3 km/h for 5 s),
`harsh` (null | "brake" | "accel" | "turn" | "impact"), `off_route_m` (number|null), `zone` (null | black-spot/hospital id),
`cell` (geohash-6 string, for ksqlDB windows).

## 4. Incident (`incidents.candidates`, then `incidents.critical` or `incidents.review`)

```json
{"schema":"gh.incident.v1","incident_id":"INC-KA01F4521-1764290003120","vehicle_id":"KA01F4521",
 "vehicle_type":"bus","type":"crash","severity":"critical","confidence":0.93,
 "reasons":["peak 6.8 g","speed 62 -> 0 km/h in 1.4 s","no movement 10 s","night 02:10","black-spot NH44-07"],
 "lat":12.8456,"lon":77.6603,"zone":"NH44-07","occupants_est":38,
 "impact":{"peak_g":6.8,"delta_v_kmph":62,"tilt_deg":4},
 "timeline":{"impact_ts":1764290001900,"detected_ts":1764290002050,"confirmed_ts":1764290012100}}
```
`type`: crash | rollover | panic. `severity`: critical | review | false_alarm.
Crash rule (starting thresholds, tuned by tests): peak |a| >= 4 g AND speed drop >= 25 km/h within 2 s, or tilt >= 60 deg (rollover).
Single g-spike while speed holds = pothole, `harsh:"impact"` only, no incident.
Panic triage score from: stopped vs moving normally, off-route distance, unscheduled stop, night hours, repeated presses
within 60 s, held press, tamper/main-power cut. score >= 0.7 critical, 0.4-0.7 review, < 0.4 false_alarm (operator callback only).

## 5. Stillness alert (`alerts.stillness`), from the Alerts utility
Rule: `impact_recent == true AND speed_kmph < 3` holds 10 s, group by `vehicle_id`. Used by the dispatcher to upgrade
confidence and stamp `timeline.confirmed_ts`. Record the real output format here after first deploy.

## 6. Dispatch order (`dispatch.orders`)

```json
{"schema":"gh.dispatch.v1","incident_id":"INC-KA01F4521-1764290003120","status":"assigned",
 "ambulance_id":"AMB-108-03","hospital":{"id":"H03","name":"Victoria Hospital (approx.)","lat":12.9634,"lon":77.5737,"trauma":true},
 "distance_km":4.2,"eta_s":540,"dispatched_ts":1764290002400,"reason":"nearest free ALS ambulance",
 "police_unit":"PCR-HSR-2","notify":["control_room","hospital","fleet_owner"]}
```
Extra optional fields the dispatcher adds: `vehicle_id`, `type`, `lat`, `lon` (incident), `confirmed_ts` (stillness confirmation,
null until then; a later order with the same status carries it, so `dispatched_ts` is non-decreasing per incident),
`police` inside `notify` when a police unit is sent. Raw/clean packets may carry `sim_hour` (simulation only, drives the night rule).
`status`: assigned | enroute | reassigned | arrived | callback (false alarm: operator calls driver, no ambulance).
The dispatcher reads `incidents.review` only to emit `callback` for false_alarm and to act on operator approve/dismiss.
Re-assign when the assigned ambulance moves < 50 m in 60 s after assignment.
Ambulances are vehicles with `vehicle_type:"ambulance"` in `telemetry.clean`; busy ones carry `"busy":true` in dispatcher state.

## 7. Operator control, from the dashboard (no own topic)
Dashboard POSTs to the HTTP input webhook (or produces to `telemetry.raw` locally). Normalizer passes it unchanged to `telemetry.clean`
(it is not a vehicle packet; detector ignores it). Dispatcher picks it from `telemetry.clean`.

```json
{"kind":"operator","action":"approve|dismiss|ack","incident_id":"...","operator":"op-1","ts":1764290020000}
```
`approve` on a review incident makes the dispatcher treat it as critical.

## 8. Hotspots (ksqlDB)
Tumbling 5 min window over `telemetry.enriched` where `harsh` is not null, grouped by `cell`: count, last lat/lon.

## Demo scenarios (simulator `--scenario`)
- `s1_night_crash`: truck on Hosur Road / NH-44 black-spot at simulated 02:10, crash, nobody calls -> auto dispatch.
- `s2_panic_deviation`: city bus leaves its route, stops in a dark stretch, passenger presses panic -> critical + police.
- `s3_accidental_panic`: bus on route at normal speed, single short press -> false_alarm, callback only.
- `s4_ambulance_stuck`: after dispatch the assigned ambulance does not move for 60 s -> reassigned.
- `s5_pothole`: single 4.5 g spike, speed holds -> harsh event only, no incident.
- `background`: ~30 buses/trucks/cabs + 6 ambulances driving real Bengaluru routes at 1 Hz.
