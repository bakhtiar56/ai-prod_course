#!/usr/bin/env bash
# S1 and S2 again with WORKER_STICKY_TIMEOUT_S=2 (results suffixed __sticky2), then rebuild summary.md,
# which compares them with the default-timeout (10 s) runs. Needs `make up`.
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
for s in s1 s2; do
  WORKER_STICKY_TIMEOUT_S=2 PART1_VARIANT=sticky2 uv run --frozen python scripts/part1/runner.py "$s" --runs "${RUNS:-10}" || status=1
done
uv run --frozen python scripts/part1/metrics.py || status=1
exit $status
