# Local dev entry points. Run `make worker` and `make api` in separate terminals.
-include .env
export

UV ?= uv
COMPOSE ?= docker compose

.PHONY: help up down nuke ps logs install worker api demo test list-chemicals part1 part1-sticky part1-real part2 part3 part3-nocap part3-final regression scheduler psql

help:
	@echo "make up      - start Postgres, Temporal, Temporal UI, mock registry (waits until healthy)"
	@echo "make install - create .venv with pinned deps (uv sync)"
	@echo "make worker  - run the Temporal worker (foreground)"
	@echo "make api     - run the HTTP API on :8000 (foreground)"
	@echo "make scheduler - run the slot scheduler (foreground; needed whenever steps queue for slots)"
	@echo "make demo    - run one job end to end and verify it"
	@echo "make test    - run the test suite (needs make up)"
	@echo "make list-chemicals - chemicals available in the real SDS store"
	@echo "make part1   - Part 1 failure experiments (RUNS=10 per scenario) -> results/part1/summary.md"
	@echo "make part2   - Part 2 lifecycle/event experiments E1-E6 -> results/part2/summary.md"
	@echo "make part3   - Part 3 pilot (calibration + 3 seeds x fifo/fair, short phases) -> results/part3_pilot/"
	@echo "make part3-nocap - pilot ablation without the per-tenant cap -> results/part3_nocap_pilot/"
	@echo "make part3-final - final Part 3 run, 4 cells x 3 seeds, resumable (~4 h)"
	@echo "make regression - Parts 1-2 experiments again with the scheduler -> results/regression/"
	@echo "make psql    - open psql on the application DB"
	@echo "make down    - stop containers (keeps data); make nuke also deletes volumes"

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down

nuke:
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

install:
	$(UV) sync --frozen

worker: install
	$(UV) run --frozen python -m sds_agent.worker

api: install
	$(UV) run --frozen python -m sds_agent.api

scheduler: install
	$(UV) run --frozen python -m sds_agent.scheduler

test: install
	$(UV) run --frozen pytest -q

list-chemicals: install
	$(UV) run --frozen python -m sds_agent.tools.sds_store --mode real

part1: install
	bash scripts/part1/run_all.sh

part1-sticky: install   ## S1 + S2 again with WORKER_STICKY_TIMEOUT_S=2 (results suffixed __sticky2), then rebuild summary.md
	bash scripts/part1/sticky_compare.sh

part1-real: install   ## R1-R3 with the real LLM and real SDS data -> results/part1_real/ (uses the API key in .env)
	bash scripts/part1_real/run.sh

part2: install   ## E1-E6 (approval, timeout, duplicates, late events, races, restart while waiting)
	bash scripts/part2/run_all.sh

part3: install   ## pilot: calibration + 3 seeds x (fifo, fair), short phases -> results/part3_pilot/
	bash scripts/part3/run_all.sh

part3-nocap: install   ## pilot ablation: part3 with TENANT_MAX_ACTIVE_STEPS=4 -> results/part3_nocap_pilot/
	bash scripts/part3/run_nocap.sh

part3-final: install   ## final Part 3: 4 cells x 3 seeds, sequential, resumable (~4 h) -> results/part3{,_nocap}/
	bash scripts/part3/run_final.sh

regression: install   ## Part 1 + Part 2 experiments with the scheduler -> results/regression/
	bash scripts/part3/regression.sh

demo:
	$(UV) run --frozen python scripts/demo.py

psql:
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER:-harness} -d harness
