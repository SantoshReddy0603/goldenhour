# Declarations

## Reused code and libraries
| Component | License |
|---|---|
| confluent-kafka (librdkafka) | Apache-2.0 / BSD-2 |
| FastAPI | MIT |
| uvicorn | BSD-3 |
| httpx | BSD-3 |
| Leaflet 1.9.4 | BSD-2 |
| Playwright (screenshots only) | Apache-2.0 |
| Condense prebuilt connectors, transforms and utilities | Used under the hackathon workspace terms |

## Data sources
- All vehicles, packets, incidents and ambulances are synthetic, produced by our generator.
- Map and route geometry from OpenStreetMap contributors (ODbL). Tiles from tile.openstreetmap.org.
- Hospital and black-spot coordinates are approximate public locations entered by hand.
- Statistics: MoRTH road accident report 2023; AIIMS and Law Commission estimates on avoidable deaths; highway response time estimate of 25-35 minutes.

## AI tools declaration (team to confirm before submission)
PLACEHOLDER: We used AI coding assistants for [code drafting / documentation drafts / diagram generation]. All output was reviewed, tested and edited by the team, who take responsibility for the submission. Tools and versions: [fill in]. The optional hospital-brief rewrite calls an LLM only when `LLM_API_KEY` is set; the default is a template.
