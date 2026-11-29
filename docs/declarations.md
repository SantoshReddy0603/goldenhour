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
| Condense platform (custom Transform nodes built from our own image) | Used under the hackathon workspace terms |

## Data sources
- All vehicles, packets, incidents and ambulances are synthetic, produced by our generator.
- Map and route geometry from OpenStreetMap contributors (ODbL). Tiles from tile.openstreetmap.org.
- Hospital and black-spot coordinates are approximate public locations entered by hand.
- Statistics: MoRTH road accident report 2023; AIIMS and Law Commission estimates on avoidable deaths; highway response time estimate of 25-35 minutes.

## AI tools declaration
The team used Claude (Anthropic) through Claude Code as a coding assistant for code, tests, documentation drafts and review. All output was reviewed, run and tested by the team, who take responsibility for the submission. The optional hospital-brief rewrite calls an LLM only when `LLM_API_KEY` is set; the default is a template.

## Rules checklist
| Rule | Where it is met |
|---|---|
| Runs on Condense | Four custom Transform nodes (`gh-simulator`, `gh-normalizer`, `gh-detector`, `gh-dispatcher`) built from this repo, see [condense-deploy.md](condense-deploy.md) |
| At most 10 topics | 10 defined in the contract, 5 written on Condense ([event-schemas.md](event-schemas.md)) |
| Synthetic data only | All vehicles, packets and incidents come from `pipeline/gh/simulator.py` |
| No secrets in the repo | `.env` is gitignored; only `.env.example` with blank values is committed |
| Open-source licence | MIT (`LICENSE`); third-party licences listed above |
| AI use declared | See "AI tools declaration" above |
| Reproducible | `python -m pytest -q tests`, `scripts/scorecard.py`, `scripts/holdout.py` run offline; the same checks run in CI (`.github/workflows/tests.yml`) |
