"""Held-out check on randomised events the thresholds were not tuned on (see tests/holdout.py).

usage: python scripts/holdout.py [--json out.json]"""
import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline"))
sys.path.insert(0, str(ROOT / "tests"))

from holdout import holdout, render  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--json", help="also write the numbers here")
a = ap.parse_args()
m = holdout()
print(render(m))
if a.json:
    Path(a.json).write_text(json.dumps(m, indent=1) + "\n")
