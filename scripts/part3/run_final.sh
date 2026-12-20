#!/usr/bin/env bash
# Final Part 3 run: 4 cells (policy fifo|fair x per-tenant cap 2|none) x 3 seeds = 12 runs, SEQUENTIAL.
# PART3_PROFILE=final: steady 800 s, burst 60 s, recovery fixed 270 s; capacity reused from the pilot
# calibration, so every run of a seed gets the byte-identical arrival list (hash in runs.json).
#   cap 2  -> results/part3/        no cap (TENANT_MAX_ACTIVE_STEPS=4) -> results/part3_nocap/
# Resumable: a cell whose checks pass writes results/part3_final/done/<cell>; a rerun skips those.
# Log: results/part3_final/run.log (timestamp per cell). Needs `make up`. About 4 h.
set -uo pipefail
cd "$(dirname "$0")/../.."
FINAL=results/part3_final
LOG=$FINAL/run.log
mkdir -p "$FINAL/done"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }
export PART3_PROFILE=final PART3_CALIBRATION_FROM=results/part3_pilot/calibration.json
status=0
log "== part3-final start (pid $$)"
for seed in 11 22 33; do
  for variant in cap nocap; do
    for policy in fifo fair; do
      cell="${variant}_${policy}_s${seed}"
      if [ -f "$FINAL/done/$cell" ]; then log "skip  $cell (DONE $(cat "$FINAL/done/$cell"))"; continue; fi
      if [ "$variant" = cap ]; then dir=results/part3; tcap=2; else dir=results/part3_nocap; tcap=4; fi
      log "start $cell -> $dir (TENANT_MAX_ACTIVE_STEPS=$tcap)"
      if PART3_RESULTS_DIR=$dir PART3_TENANT_MAX_ACTIVE_STEPS=$tcap \
         uv run --frozen python scripts/part3/loadgen.py run --policy "$policy" --seed "$seed" >>"$LOG" 2>&1; then
        date '+%Y-%m-%d %H:%M:%S' > "$FINAL/done/$cell"
        log "done  $cell"
      else
        status=1
        log "FAILED $cell (rerun make part3-final to retry it; finished cells are skipped)"
      fi
    done
  done
done
n_done=$(ls "$FINAL/done" | wc -l)
log "== cells done: $n_done/12"
if [ "$n_done" -eq 12 ]; then
  for dir in results/part3 results/part3_nocap; do
    PART3_RESULTS_DIR=$dir uv run --frozen python scripts/part3/metrics.py >>"$LOG" 2>&1 || status=1
  done
  uv run --frozen python scripts/part3/ablation.py >>"$LOG" 2>&1 || status=1
  log "== summaries + ablation table written (status $status)"
fi
log "== part3-final end, status $status"
exit $status
