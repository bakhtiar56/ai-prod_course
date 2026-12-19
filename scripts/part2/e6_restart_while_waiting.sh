#!/usr/bin/env bash
# Part 2 experiment E6 ('e6_restart_while_waiting'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e6_restart_while_waiting_*.csv.
# Usage: RUNS=5 bash scripts/part2/e6_restart_while_waiting.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e6 ${RUNS:+--runs "$RUNS"}
