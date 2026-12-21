#!/usr/bin/env bash
# Part 3 pilot ablation (make part3-nocap-pilot): the pilot again with TENANT_MAX_ACTIVE_STEPS=4 (no
# per-tenant cap; global cap still 4), same seeds, phases and calibrated capacity (from
# results/part3_pilot/calibration.json) -> results/part3_nocap_pilot/. Pilot streams are not hashed, so
# scripts/part3/ablation.py builds its table only for the final run. Refuses to run if the folder
# already holds results (FORCE=1 starts over). Needs the pilot calibration. About 32 min.
set -uo pipefail
cd "$(dirname "$0")/../.."
source scripts/part3/guard.sh
OUT=results/part3_nocap_pilot
if [ ! -f results/part3_pilot/calibration.json ]; then echo "run make part3-pilot first (needs results/part3_pilot/calibration.json)"; exit 1; fi
[ "${RESUME:-0}" = 1 ] && { echo "RESUME is not supported for the pilot (one 'loadgen all' run); use FORCE=1"; exit 2; }
guard_target "$OUT" noresume
export PART3_RESULTS_DIR=$OUT PART3_TENANT_MAX_ACTIVE_STEPS=4 PART3_PROFILE=pilot \
       PART3_CALIBRATION_FROM=results/part3_pilot/calibration.json
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
if [ $status = 0 ]; then mkdir -p "$OUT/done" && date '+%Y-%m-%d %H:%M:%S' > "$OUT/done/all"; fi
echo "results: $OUT/summary.md"
exit $status
