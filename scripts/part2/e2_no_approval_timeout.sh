#!/usr/bin/env bash
# Part 2 experiment E2 ('e2_no_approval_timeout'): see scripts/part2/runner.py for what it does and verifies.
# Starts its own API (:8200) + worker, writes results/part2/e2_no_approval_timeout_*.csv.
# Usage: RUNS=5 bash scripts/part2/e2_no_approval_timeout.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part2/runner.py e2 ${RUNS:+--runs "$RUNS"}
