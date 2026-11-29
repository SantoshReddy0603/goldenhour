"""Held-out check on randomised events the thresholds were not tuned on (see tests/holdout.py).

usage: python scripts/holdout.py [--json out.json] [--dashboard]"""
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
ap.add_argument("--dashboard", action="store_true", help="write dashboard/static/holdout.js for the footer line")
a = ap.parse_args()
m = holdout()
print(render(m))
if a.json:
    Path(a.json).write_text(json.dumps(m, indent=1) + "\n")
if a.dashboard:
    n = {"naive_false": m["naive"]["false"], "naive_crash": m["naive"]["crash"], "naive_panic": m["naive"]["panic"],
         "false": m["false_ambulances"], "crash": m["crash_dispatched"], "crash_total": m["crash_total"],
         "panic": m["panic_escalated"], "panic_total": m["panic_total"], "runs": m["runs"]}
    (ROOT / "dashboard/static/holdout.js").write_text("window.HOLDOUT = " + json.dumps(n) + ";\n")
