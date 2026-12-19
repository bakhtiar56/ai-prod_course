#!/usr/bin/env bash
# Part 2 experiment E5B ('e5b_same_task_precedence'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e5b_same_task_precedence_*.csv.
# Usage: RUNS=10 bash scripts/part2/e5b_same_task_precedence.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e5b ${RUNS:+--runs "$RUNS"}
