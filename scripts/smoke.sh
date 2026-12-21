#!/usr/bin/env bash
# make smoke: one short run of each part, to check the setup quickly (make smoke runs the test suite first).
# Two lanes run side by side; each experiment has its own API port and task queue, so they don't interact:
#   lane 1: Part 1, S2 (worker crash during the LLM call) and S3 (lost acknowledgement), 1 run each;
#           then Part 2, E3 (duplicate approval, 2 runs) and E5 (approve/cancel/completion race, 6 runs)
#   lane 2: Part 3, one fair-policy load run with ~75 s of phases (mostly waiting, little CPU)
# Only one lane starts many processes: two such lanes at once slow worker start-up a lot on 4 CPUs.
# SMOKE_SEQUENTIAL=1 runs the lanes one after the other (slower, for a busy or small machine).
# Writes only to results/smoke/ (gitignored, replaced on every run); the reported results are never touched.
# The run counts are far too small for statistics: only the PASS/FAIL checks matter. Needs `make up`.
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=results/smoke
rm -rf "$OUT"
mkdir -p "$OUT"
start=$SECONDS

part1() {
  local status=0 s
  export PART1_RESULTS_DIR=$OUT/part1
  for s in s2 s3; do
    uv run --frozen python scripts/part1/runner.py "$s" --runs 1 || status=1
  done
  uv run --frozen python scripts/part1/metrics.py || status=1
  return $status
}

part2() {
  local status=0 spec
  export PART2_RESULTS_DIR=$OUT/part2
  # E3 alternates between sequential and concurrent duplicates, E5 between six orders of the race.
  for spec in e3:2 e5:6; do
    uv run --frozen python scripts/part2/runner.py "${spec%%:*}" --runs "${spec##*:}" || status=1
  done
  uv run --frozen python scripts/part2/metrics.py || status=1
  return $status
}

part3() {
  export PART3_RESULTS_DIR=$OUT/part3 PART3_PROFILE=smoke PART3_CALIBRATION_FROM=results/part3_pilot/calibration.json
  uv run --frozen python scripts/part3/loadgen.py run --policy fair --seed 11 \
    && uv run --frozen python scripts/part3/metrics.py
}

lane() {          # lane <part>...: run each part, log to <part>.log, record its exit status
  local p t
  for p in "$@"; do
    t=$SECONDS
    echo "   $p started (log: $OUT/$p.log)"
    ( "$p" ) >"$OUT/$p.log" 2>&1
    echo $? >"$OUT/$p.status"
    echo "   $p finished after $((SECONDS - t)) s"
  done
}

echo "== smoke: one short run of each part"
if [ "${SMOKE_SEQUENTIAL:-0}" = 1 ]; then
  lane part1 part2 part3
else
  lane part1 part2 &
  lane part3 &
  wait
fi

failed=0
echo
for p in part1 part2 part3; do
  grep -hE '^== .*(verified|ok$|ok;)|^== (all runs ok|FAILED)|caps max' "$OUT/$p.log" | sed 's/^/   /'
  if [ "$(cat "$OUT/$p.status" 2>/dev/null)" = 0 ]; then echo "PASS  $p"; else failed=1; echo "FAIL  $p (see $OUT/$p.log)"; fi
done
echo "== smoke took $((SECONDS - start)) s; summaries in $OUT/part{1,2,3}/summary.md"
exit $failed
