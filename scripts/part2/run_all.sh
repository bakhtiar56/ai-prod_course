#!/usr/bin/env bash
# Run every Part 2 experiment (E1, E1b, E2-E5, E5b, E6; default run counts) and build results/part2/summary.md.
# All experiments run even if one fails verification; the exit code reports any failure.
# RUNS overrides the run count of every experiment (e.g. RUNS=3 for a quick pass).
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
for s in e1_approval_on_time e1b_forced_approval e2_no_approval_timeout e3_duplicate_approve e4_late_approve e5_race \
         e5b_same_task_precedence e6_restart_while_waiting; do
  bash "scripts/part2/$s.sh" || status=1
done
uv run --frozen python scripts/part2/metrics.py || status=1
echo "results: results/part2/summary.md"
exit $status
