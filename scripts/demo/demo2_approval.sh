#!/usr/bin/env bash
# Live demo step: see scripts/demo/demo.py (approval). Pauses for Enter between steps; DEMO_NO_PAUSE=1 runs straight through.
set -euo pipefail
cd "$(dirname "$0")/../.."
exec uv run --frozen python scripts/demo/demo.py approval
