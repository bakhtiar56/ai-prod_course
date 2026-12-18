#!/usr/bin/env bash
# Part 1 scenario 's3': see scripts/part1/runner.py (SCENARIOS) for what it injects and verifies.
# Starts its own API + worker, kills/restarts the worker as needed, writes results/part1/*.csv.
# Usage: RUNS=10 bash scripts/part1/lost_ack.sh      (needs `make up`)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/part1/runner.py s3 --runs "${RUNS:-10}"
