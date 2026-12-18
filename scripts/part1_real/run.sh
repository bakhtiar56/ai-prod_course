#!/usr/bin/env bash
# Part 1 with a real LLM (LLM_MODE=real, SDS_MODE=real; settings and API key from .env):
#   R1 3 normal jobs, R2 crash during draft_report, R3 scope probe -> results/part1_real/
# Needs `make up`. Model: LLM_MODEL (default openai/gpt-oss-20b on Groq).
set -uo pipefail
cd "$(dirname "$0")/../.."
status=0
uv run --frozen python scripts/part1_real/runner.py || status=1
uv run --frozen python scripts/part1_real/summarize.py || status=1
exit $status
