"""Record one pass of the replay dashboard's WebSocket stream into static/replay_static.js.

With that file next to index.html the dashboard plays the recording by itself when no backend is
reachable, so static/ can be opened straight from disk or served by any static host.

usage: python tools/make_static.py [--port 8097] [--seconds 205]   (run from dashboard/)"""
import argparse
import ast
import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path

import websockets

HERE = Path(__file__).resolve().parents[1]


def scenarios():
    """SCENARIOS (scenario -> scripted vehicle) from app.py, read without importing it."""
    for node in ast.parse((HERE / "app.py").read_text()).body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "SCENARIOS":
            return ast.literal_eval(node.value)


def seek_points(rows):
    """Like app.replay_start: a few seconds before each scenario's first incident (or its ignored pothole)."""
    out = {}
    for name, vid in scenarios().items():
        for at, m in rows:
            if m["t"] == "inc" and m["inc"].get("vehicle_id") == vid:
                out[name] = max(0, at - 8000)
                break
            if m["t"] == "filt" and m["ev"].get("vehicle_id") == vid:
                out[name] = max(0, at - 14000)  # the pothole note is written 6 s after the spike
                break
    return out


async def record(port, seconds):
    for _ in range(60):
        try:
            ws = await websockets.connect(f"ws://127.0.0.1:{port}/ws", max_size=None)
            break
        except OSError:
            await asyncio.sleep(0.5)
    else:
        raise SystemExit("dashboard did not start")
    t0, rows = time.time(), []
    async with ws:
        while time.time() - t0 < seconds:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=1)
            except asyncio.TimeoutError:
                continue
            rows.append([int((time.time() - t0) * 1000), json.loads(raw)])
    return int(t0 * 1000), rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8097)
    ap.add_argument("--seconds", type=int, default=205, help="one replay pass is 199 s")
    a = ap.parse_args()
    srv = subprocess.Popen([sys.executable, "app.py", "--replay", "replay/sample.jsonl", "--port", str(a.port)],
                           cwd=HERE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        t0, rows = asyncio.run(record(a.port, a.seconds))
    finally:
        srv.terminate()
        srv.wait(10)
    data = {
        "recorded_ms": t0,
        "msgs": rows,
        "seek": seek_points(rows),
        "places": json.loads((HERE / "static" / "places.json").read_text()),
        "scorecard": json.loads((HERE / "static" / "scorecard.json").read_text()),
    }
    out = HERE / "static" / "replay_static.js"
    out.write_text("window.GH_STATIC = " + json.dumps(data, separators=(",", ":")) + ";\n")
    kinds = {}
    for _, m in rows:
        kinds[m["t"]] = kinds.get(m["t"], 0) + 1
    print(f"wrote {out} ({out.stat().st_size // 1024} KB), {len(rows)} messages {kinds}, seek {data['seek']}")


if __name__ == "__main__":
    main()
