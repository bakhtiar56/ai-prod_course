#!/usr/bin/env bash
# Part 2 experiment E5 ('e5_race'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e5_race_*.csv.
# Usage: RUNS=50 bash scripts/part2/e5_race.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e5 ${RUNS:+--runs "$RUNS"}
