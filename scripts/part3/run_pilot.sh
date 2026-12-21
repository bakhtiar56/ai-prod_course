#!/usr/bin/env bash
# Part 3 pilot (make part3-pilot): calibrate capacity, run 3 seeds x 2 policies (fifo, fair) with
# TENANT_MAX_ACTIVE_STEPS=2 and the short pilot phases (steady 75 s, burst 60 s, recovery cut when the
# queue drained) -> results/part3_pilot/. Its calibration.json is the capacity the final run reuses.
# Refuses to run if results/part3_pilot already holds results (FORCE=1 starts over). About 35 min.
set -uo pipefail
cd "$(dirname "$0")/../.."
source scripts/part3/guard.sh
OUT=results/part3_pilot
[ "${RESUME:-0}" = 1 ] && { echo "RESUME is not supported for the pilot (one 'loadgen all' run); use FORCE=1"; exit 2; }
guard_target "$OUT" noresume
export PART3_RESULTS_DIR=$OUT PART3_PROFILE=pilot
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
if [ $status = 0 ]; then mkdir -p "$OUT/done" && date '+%Y-%m-%d %H:%M:%S' > "$OUT/done/all"; fi
echo "results: $OUT/summary.md"
exit $status
