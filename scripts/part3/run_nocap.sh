#!/usr/bin/env bash
# Part 3 pilot ablation: the same 3 seeds x 2 policies, load, phases and calibrated capacity as the
# pilot (make part3), but TENANT_MAX_ACTIVE_STEPS=4 (no per-tenant cap; global cap still 4). Writes
# results/part3_nocap_pilot/. Needs `make up` and the pilot calibration. About 32 min.
# The final ablation is part of `make part3-final` (results/part3_nocap/, ablation.md there).
set -uo pipefail
cd "$(dirname "$0")/../.."
if [ ! -f results/part3_pilot/calibration.json ]; then echo "run make part3 first (needs results/part3_pilot/calibration.json)"; exit 1; fi
export PART3_RESULTS_DIR=results/part3_nocap_pilot PART3_TENANT_MAX_ACTIVE_STEPS=4 PART3_PROFILE=pilot \
       PART3_CALIBRATION_FROM=results/part3_pilot/calibration.json
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
echo "results: results/part3_nocap_pilot/summary.md (the pilot's ablation table needs no rerun: pilot streams"
echo "were not hashed, so scripts/part3/ablation.py only builds the table for the final run)"
exit $status
