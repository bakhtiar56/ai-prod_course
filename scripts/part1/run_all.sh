#!/usr/bin/env bash
# Run every Part 1 scenario (RUNS each, default 10) plus the baseline, then build summary.md.
# All scenarios run even if one fails verification; the exit code reports any failure.
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
for s in baseline crash_between_steps crash_during_call lost_ack transient_exhausted; do
  bash "scripts/part1/$s.sh" || status=1
done
uv run --frozen python scripts/part1/metrics.py || status=1
echo "results: results/part1/summary.md"
exit $status
