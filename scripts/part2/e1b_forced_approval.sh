#!/usr/bin/env bash
# Part 2 experiment E1B ('e1b_forced_approval'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e1b_forced_approval_*.csv.
# Usage: RUNS=6 bash scripts/part2/e1b_forced_approval.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e1b ${RUNS:+--runs "$RUNS"}
