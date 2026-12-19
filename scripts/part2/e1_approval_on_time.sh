#!/usr/bin/env bash
# Part 2 experiment E1 ('e1_approval_on_time'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e1_approval_on_time_*.csv.
# Usage: RUNS=20 bash scripts/part2/e1_approval_on_time.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e1 ${RUNS:+--runs "$RUNS"}
