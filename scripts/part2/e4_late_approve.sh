#!/usr/bin/env bash
# Part 2 experiment E4 ('e4_late_approve'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e4_late_approve_*.csv.
# Usage: RUNS=10 bash scripts/part2/e4_late_approve.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e4 ${RUNS:+--runs "$RUNS"}
