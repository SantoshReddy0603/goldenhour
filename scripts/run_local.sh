#!/usr/bin/env bash
# Start the local stack and run a scenario (default: all five) over the background fleet.
# usage: scripts/run_local.sh [s1|s2|s3|s4|s5|all|background] [extra simulator args]
set -euo pipefail
cd "$(dirname "$0")/.."
scenario="${1:-all}"
shift || true
docker compose up -d --build redpanda topics normalizer detector dispatcher
docker compose --profile sim run --rm simulator python -m gh.main --scenario "$scenario" "$@"
