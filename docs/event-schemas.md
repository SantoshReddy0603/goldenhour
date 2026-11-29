# GoldenHour event contract

All topics start with the team prefix `${P}` (set in `.env` as `TOPIC_PREFIX`, e.g. `wake-up-neo_`, giving `wake-up-neo_.telemetry.raw`).
HARD LIMIT: organisers allow at most 10 Kafka topics per team. The contract defines exactly these 10:
`telemetry.raw`, `telemetry.clean`, `geofence.events`, `telemetry.enriched`, `incidents.candidates`, `alerts.stillness`,
`incidents.critical`, `incidents.review`, `dispatch.orders`, `hotspots`. No DLQ topic, no control topic.
All messages are JSON, UTF-8. Times are epoch milliseconds. Message key = `vehicle_id` (or `incident_id` for incident topics).

## Deployed on Condense

Four custom Transform nodes built from one image (`ROLE` picks the stage). The workspace catalog has no prebuilt HTTP Input, Geofence, Alerts, Split or ksqlDB nodes.

| # | Node | Reads | Writes |
|---|---|---|---|
| 1 | `gh-simulator` (`ROLE=simulator`, input) | `dispatch.orders` | `${P}.telemetry.raw` |
| 2 | `gh-normalizer` | `telemetry.raw` | `telemetry.clean` |
| 3 | `gh-detector` | `telemetry.clean` | `telemetry.enriched`, `incidents.candidates` |
| 4 | `gh-dispatcher` (`DISPATCH_INPUT=candidates`) | `telemetry.clean`, `incidents.candidates` | `dispatch.orders` |
| - | Dashboard backend (outside Condense) | output topics | operator actions and SOS posts go to `telemetry.raw` |

Used on Condense: `telemetry.raw`, `telemetry.clean`, `telemetry.enriched`, `incidents.candidates`, `dispatch.orders`.
Zone matching (black spots, hospital areas from `data/places.json`) is done inside the detector. The dispatcher confirms stillness
itself from `telemetry.clean` (speed < 3 km/h for 10 s after impact).

## Optional stages (not deployed on Condense)

These topics and stages are in the contract for workspaces that have the matching prebuilt nodes. The code accepts their output
(detector reads `geofence.events` when `GEOFENCE_ENABLED=1`; dispatcher reads `alerts.stillness`, `incidents.critical`, `incidents.review`
when `DISPATCH_INPUT=split`), but nothing writes them on Condense.

| Stage | Reads | Writes |
|---|---|---|
| Geofence | `telemetry.clean` | `geofence.events` |
| Alerts (stillness) | `telemetry.enriched` | `alerts.stillness` |
| Split | `incidents.candidates` | `incidents.critical` (severity=critical), `incidents.review` (review and false_alarm) |
| ksqlDB (`ksql/hotspots.sql`) | `telemetry.enriched` | `hotspots` |

## 1. Raw packet (`telemetry.raw`), AIS-140 flavoured, from the vehicle simulator

```json
{"imei":"861234050001234","vehicle_reg":"KA01F4521","vehicle_type":"bus","packet_type":"NR",
 "frame_no":1042,"device_ts":1764290000000,"lat":12.9352,"lat_dir":"N","lon":77.6245,"lon_dir":"E",
 "speed":38.5,"heading":112,"ign":1,"main_pwr":1,"emergency_status":0,"tamper":"C",
 "ax":0.02,"ay":-0.11,"az":1.01,"tilt":3.0,"gsm":24,"route_id":"500D","src":"ais140-sim"}
```
`packet_type`: NR normal, EA emergency (panic), HA harsh accel, HB harsh brake, RT rash turn, TA tamper, IN ignition on, IF ignition off.
SOS page posts `{"src":"sos-app","vehicle_reg":...,"lat":...,"lon":...,"device_ts":...,"note":"..."}`.
Packets in a Condense Data Simulator telematics shape are also accepted; the normalizer maps their fields (best guess, not used in the deployed pipeline).

## 2. Canonical packet (`telemetry.clean`)

```json
{"schema":"gh.telemetry.v1","vehicle_id":"KA01F4521","vehicle_type":"bus","source":"ais140-sim",
 "ts":1764290000000,"ingest_ts":1764290000180,"seq":1042,"lat":12.9352,"lon":77.6245,
 "speed_kmph":38.5,"heading_deg":112,"ignition":true,"main_power":true,"panic":false,
 "accel_g":{"x":0.02,"y":-0.11,"z":1.01},"tilt_deg":3.0,"route_id":"500D","packet_type":"NR"}
```
Normalizer drops malformed packets (logged with a reason and counted; no DLQ topic because of the 10-topic limit), drops duplicates (vehicle_id+seq+ts, since frame counters restart after a reboot), drops timestamps more than 5 min ahead of ingest time (`future_ts`), and flags
out-of-order packets (`late:true`) instead of dropping them; a jump back of more than 60 s is treated as a device clock reset, not a late packet.
Rejected packets are counted by reason (`bad_ts`, `future_ts`, `duplicate`, `bad_coords`, ...); the normalizer health endpoint reports them under `rejected`.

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

## 5. Stillness alert (`alerts.stillness`), optional
Rule: `impact_recent == true AND speed_kmph < 3` holds 10 s, group by `vehicle_id`. Used by the dispatcher to upgrade
confidence and stamp `timeline.confirmed_ts`. Not written on Condense: the dispatcher applies the same rule itself.

## 6. Dispatch order (`dispatch.orders`)

```json
{"schema":"gh.dispatch.v1","incident_id":"INC-KA01F4521-1764290003120","status":"assigned",
 "ambulance_id":"AMB-108-03","hospital":{"id":"H03","name":"Victoria Hospital (approx.)","lat":12.9634,"lon":77.5737,"trauma":true},
 "distance_km":4.2,"eta_s":540,"dispatched_ts":1764290002400,"reason":"nearest free ALS ambulance",
 "police_unit":"PCR-HSR-2","notify":["control_room","hospital","fleet_owner","police"]}
```
Extra optional fields the dispatcher adds: `vehicle_id`, `type`, `lat`, `lon` (incident), `confirmed_ts` (stillness confirmation,
null until then; a later order with the same status carries it, so `dispatched_ts` is non-decreasing per incident),
`severity` and `impact_ts` (copied from the incident, so the topic is a complete changelog: a restarted dispatcher reads its own last 15 min of orders back and rebuilds open incidents and busy ambulances),
`police` inside `notify` on every dispatch order (callback orders notify only the control room). Raw/clean packets may carry `sim_hour` (simulation only, drives the night rule).
`status`: assigned | enroute | reassigned | arrived | callback (false alarm: operator calls driver, no ambulance) | no_unit (critical incident, no free ambulance yet; `ambulance_id`, `distance_km` and `eta_s` are null, sent once and a normal order follows when a unit frees up) | closed (ambulance was enroute for 10 min without reaching the scene; the unit is released and the incident closed).
The dispatcher reads `incidents.review` only to emit `callback` for false_alarm and to act on operator approve/dismiss.
Re-assign when the assigned ambulance moves < 50 m in 60 s after assignment.
Ambulances are vehicles with `vehicle_type:"ambulance"` in `telemetry.clean`; busy ones carry `"busy":true` in dispatcher state.

## 7. Operator control, from the dashboard (no own topic)
Dashboard produces to `telemetry.raw` (or POSTs to a webhook when `CONDENSE_WEBHOOK_URL` is set). Normalizer passes it unchanged to `telemetry.clean`
(it is not a vehicle packet; detector ignores it). Dispatcher picks it from `telemetry.clean`.

```json
{"kind":"operator","action":"approve|dismiss|ack","incident_id":"...","operator":"op-1","ts":1764290020000}
```
`approve` on a review incident makes the dispatcher treat it as critical.

## 8. Hotspots (ksqlDB, optional, not deployed on Condense)
Tumbling 5 min window over `telemetry.enriched` where `harsh` is not null, grouped by `cell`: count, last lat/lon.

## Demo scenarios (simulator `--scenario`)
- `s1_night_crash`: truck on Hosur Road / NH-44 black-spot at simulated 02:10, crash, nobody calls -> auto dispatch.
- `s2_panic_deviation`: city bus leaves its route, stops in a dark stretch, passenger presses panic -> critical + police.
- `s3_accidental_panic`: bus on route at normal speed, single short press -> false_alarm, callback only.
- `s4_ambulance_stuck`: after dispatch the assigned ambulance does not move for 60 s -> reassigned.
- `s5_pothole`: single 4.5 g spike, speed holds -> harsh event only, no incident.
- `background`: ~30 buses/trucks/cabs + 6 ambulances driving real Bengaluru routes at 1 Hz.
