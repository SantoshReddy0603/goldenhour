"""Run the pipeline roles in-process on all scenarios for several seeds and print the accuracy/latency scorecard.

usage: python scripts/scorecard.py [--json dashboard/static/scorecard.json]"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline"))
sys.path.insert(0, str(ROOT / "tests"))

from harness import scorecard  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--json", help="also write the headline numbers here")
a = ap.parse_args()
m, text = scorecard()
print(text)
if a.json:
    Path(a.json).write_text(json.dumps({k: round(v, 3) if isinstance(v, float) else v for k, v in m.items()}, indent=1))
