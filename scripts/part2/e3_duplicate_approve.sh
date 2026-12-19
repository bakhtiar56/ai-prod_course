#!/usr/bin/env bash
# Part 2 experiment E3 ('e3_duplicate_approve'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e3_duplicate_approve_*.csv.
# Usage: RUNS=10 bash scripts/part2/e3_duplicate_approve.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e3 ${RUNS:+--runs "$RUNS"}
