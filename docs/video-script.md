# Video script (about 4:15, limit 5:00)

Recorded from the replay dashboard with captions burned in; the team records the voice over the captions.
The deployed pipeline is four custom Transform nodes (simulator, normalizer, detector, dispatcher) built from one
image on Condense, connected by Kafka topics that share the team prefix. Condense has no prebuilt HTTP Input, Geofence,
Alerts, Split or ksqlDB nodes in our workspace, so none are claimed. Every number below is what the dashboard shows
from the recorded replay; no Condense latency is claimed.

| Time | Screen | Say |
|---|---|---|
| 0:04-0:20 | Dark highway, then the control room map | "2:10 at night, Hosur Road. A truck hits the median and nobody is awake to call. On Indian highways help can take 25 to 35 minutes. GoldenHour starts the response by itself." |
| 0:20-0:42 | Diagram of the deployed pipeline | "Tracker packets and the passenger SOS page go into one Kafka topic. Four custom nodes run on Condense, all built from one image: simulator, normalizer, detector and dispatcher. They talk through ten topics that share our team prefix, and the dashboard reads those topics." |
| 0:42-1:02 | Map with fleet moving; the strip at the bottom is highlighted | "Simulated buses, trucks and cabs on Bengaluru roads, ambulances with a red cross, black spots in red, hospitals in blue. The strip at the bottom shows the rate and lag of each topic, live." |
| 1:02-1:47 | Start `s1` (S1 night crash); the critical card, then the hospital pre-alert | "Scenario one, a night crash. The card shows a 6.8 g peak and speed dropping from 62 to 22 km/h inside a black spot. The timeline reads detected 113 milliseconds after impact, dispatched 192 milliseconds after that, and confirmed by stillness about eleven seconds later. An ambulance and Narayana Health City are assigned before anyone calls. The pre-alert on the right says what the hospital should prepare." |
| 1:47-2:12 | Start `s2`; the critical panic card | "Scenario two. A bus leaves its route, stops in the dark, and the passenger presses panic. Stopped, off route and night hours add up to a critical alert, with an ambulance and a police unit assigned." |
| 2:12-2:40 | Start `s3`; the filtered card, then a review card; click Approve dispatch | "Scenario three. A short press on a bus that is on its route scores low. It is filtered as a false alarm, and the operator only gets a callback task. A borderline score goes to the operator instead, who approves or dismisses. Here the operator approves." |
| 2:40-3:02 | Start `s4` at 4x replay speed; the reassigned tag | "Scenario four, shown at four times speed. The assigned ambulance stops moving, so the dispatcher reassigns the next nearest one and the card is tagged reassigned." |
| 3:02-3:19 | Start `s5`; the ignored-spike line in the feed | "Scenario five. A 4.5 g spike with speed unchanged is a pothole. It is logged in the feed and no incident is raised." |
| 3:19-3:27 | Pipeline strip highlighted | "Each topic on this strip shows its rate and lag, so you can see where a message is." |
| 3:27-3:41 | SOS page on a phone, press SOS | "A passenger can also press SOS from a phone. The page sends the registration and location to the control room. In this replay it only confirms the press." |
| 3:41-4:06 | KPI strip, hover the tooltips, footer | "Median seconds from impact to dispatch, false alarms filtered, and minutes saved against a 30 minute phone call, which is an estimate. Everything here is simulated, and hospital locations are approximate. Limits: no live traffic, thresholds tuned on synthetic data. Next: real AIS-140 feeds and 108 ambulance GPS." |
