#!/usr/bin/env bash
# Regression for Part 3: rerun the Part 1 and Part 2 experiments with the slot scheduler running and
# every step going through a slot (caps 1000: never the limit). Writes results/regression/part1 and
# results/regression/part2 (the committed results/part1, results/part2 are not touched), then refreshes
# the regression section of results/part3_final/cap/summary.md. Needs `make up`. About 30 min.
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
export GLOBAL_MAX_ACTIVE_STEPS=1000 TENANT_MAX_ACTIVE_STEPS=1000
PART1_RESULTS_DIR=results/regression/part1 bash scripts/part1/run_all.sh || status=1
PART2_RESULTS_DIR=results/regression/part2 bash scripts/part2/run_all.sh || status=1
if [ -f results/part3_final/cap/runs.json ]; then uv run --frozen python scripts/part3/metrics.py || status=1; fi
echo "results: results/regression/part1/summary.md, results/regression/part2/summary.md, results/part3_final/cap/summary.md"
exit $status
