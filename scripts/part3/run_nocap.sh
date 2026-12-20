#!/usr/bin/env bash
# Part 3 ablation: the same 3 seeds x 2 policies, load, phases and calibrated capacity as make part3,
# but TENANT_MAX_ACTIVE_STEPS=4 (no per-tenant cap; global cap still 4). Writes results/part3_nocap/
# (results/part3/ is only read) and the policy x cap table results/part3_nocap/ablation.md.
# Needs `make up` and a finished `make part3` (its calibration.json). About 32 min.
set -uo pipefail
cd "$(dirname "$0")/../.."
if [ ! -f results/part3/calibration.json ]; then echo "run make part3 first (needs results/part3/calibration.json)"; exit 1; fi
export PART3_RESULTS_DIR=results/part3_nocap PART3_TENANT_MAX_ACTIVE_STEPS=4 \
       PART3_CALIBRATION_FROM=results/part3/calibration.json
status=0
uv run --frozen python scripts/part3/loadgen.py all || status=1
uv run --frozen python scripts/part3/metrics.py || status=1
uv run --frozen python scripts/part3/ablation.py || status=1
echo "results: results/part3_nocap/summary.md, results/part3_nocap/ablation.md"
exit $status
