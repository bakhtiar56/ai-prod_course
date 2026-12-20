#!/usr/bin/env bash
# Part 3 pilot: calibrate capacity, run 3 seeds x 2 policies (fifo, fair) of the short 3-phase load
# (steady 75 s, recovery cut when drained), build results/part3_pilot/summary.md + charts.
# Needs `make up`. About 35 min. The final results come from `make part3-final` (results/part3/).
set -uo pipefail
cd "$(dirname "$0")/../.."
export PART3_RESULTS_DIR=results/part3_pilot PART3_PROFILE=pilot
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
echo "results: results/part3_pilot/summary.md"
exit $status
