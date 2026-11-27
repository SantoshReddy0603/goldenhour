# Video script (target 4:45, limit 5:00)

| Time | Screen | Say |
|---|---|---|
| 0:00-0:25 | Dark road animation or still, then dashboard | "2:10 at night, Hosur Road. A truck hits the median. Nobody is awake to call. On Indian highways help takes 25 to 35 minutes. About 50,000 deaths a year could be avoided with timely care. GoldenHour starts the response by itself." |
| 0:25-0:50 | Architecture diagram | "Trackers and a passenger SOS page post into a Condense HTTP Input. Everything after that runs on Condense: our normalizer, detector and dispatcher, plus prebuilt Geofence, Alerts, Split and ksqlDB. Ten topics." |
| 0:50-1:20 | Dashboard map, fleet moving | "Simulated buses, trucks and cabs on Bengaluru roads, six ambulances, black spots in red, hospitals in blue. The strip at the bottom is the live pipeline: rate and lag per topic." |
| 1:20-2:10 | Scenario 1 crash | Start `s1_night_crash`. "Raw packet: 6.8 g, speed 62 to 0 in 1.4 seconds, inside a black spot. Detected in 150 ms. The ambulance and Narayana Health are assigned before anyone calls. Ten seconds later stillness confirms it. The card shows impact, detected, confirmed, dispatched with the gaps." Show the hospital pre-alert. |
| 2:10-2:40 | Scenario 2 panic | "A bus leaves its route, stops in the dark, passenger presses panic. Off route, night, stopped: critical, ambulance and police unit." |
| 2:40-3:05 | Scenario 3 false alarm, review card | "A bus at 30 km/h on route, one short press: filtered, callback only. An in-between case goes to the operator, who approves or dismisses." Click Approve. |
| 3:05-3:30 | Scenario 4 stuck ambulance | "The assigned ambulance has not moved for 60 seconds, so the dispatcher re-assigns the next nearest." |
| 3:30-3:50 | Scenario 5 pothole | "A 4.5 g spike with speed unchanged is a pothole. Logged, no incident." |
| 3:50-4:15 | Pipeline strip, then SOS page on a phone | "Every stage is visible here. A passenger can also press SOS from a phone; it goes through the same pipeline." |
| 4:15-4:45 | KPI strip, footer | "Median seconds from impact to dispatch, false alarms filtered, minutes saved against a 30-minute phone-call baseline. Everything shown is simulated: vehicles, incidents and ambulances; hospital locations are approximate. Limits: no live traffic, thresholds tuned on synthetic data. Next: real AIS-140 feeds and 108 ambulance GPS." |
