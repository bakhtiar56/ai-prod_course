#!/usr/bin/env bash
# Part 3: calibrate capacity, run 3 seeds x 2 policies (fifo, fair) of the 3-phase load, build
# results/part3/summary.md + charts. Needs `make up`. About 35 min (each run < 5 min).
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
echo "results: results/part3/summary.md"
exit $status
