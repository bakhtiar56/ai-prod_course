# Local dev entry points. Run `make worker` and `make api` in separate terminals.
-include .env
export

UV ?= uv
COMPOSE ?= docker compose
# Shell for recipes and scripts. On Windows, make started from PowerShell or cmd would run `bash` as WSL's
# C:\Windows\System32\bash.exe, so recipes run in Git's sh with Git's tools first on PATH.
# Git installed elsewhere: make GIT_USR_BIN="D:/Git/usr/bin" ...
ifeq ($(OS),Windows_NT)
GIT_USR_BIN ?= C:/Program Files/Git/usr/bin
SHELL := $(GIT_USR_BIN)/sh.exe
export PATH := $(GIT_USR_BIN);$(PATH)
endif

.PHONY: help up down nuke ps logs install worker api demo demo-live demo-stop test smoke list-chemicals part1 part1-sticky part1-real part2 part3 part3-pilot part3-nocap-pilot regression scheduler psql

help:
	@echo "make up      - start Postgres, Temporal, Temporal UI, mock registry (waits until healthy)"
	@echo "make install - create .venv with pinned deps (uv sync)"
	@echo "make worker  - run the Temporal worker (foreground)"
	@echo "make api     - run the HTTP API on :8000 (foreground)"
	@echo "make scheduler - run the slot scheduler (foreground; needed whenever steps queue for slots)"
	@echo "make demo    - run one job end to end and verify it"
	@echo "make demo-live - live demo (~5 min, pauses for Enter): setup, crash, forced approval + duplicate, late event"
	@echo "make demo-stop - stop the processes started by the live demo"
	@echo "make test    - run the test suite (needs make up)"
	@echo "make smoke   - quick check (~5 min): make test + one short run of each part -> results/smoke/"
	@echo "make list-chemicals - chemicals available in the real SDS store"
	@echo "make part1   - Part 1 failure experiments (RUNS=10 per scenario) -> results/part1/summary.md"
	@echo "make part2   - Part 2 lifecycle/event experiments E1-E6 -> results/part2/summary.md"
	@echo "make part3   - Part 3 results: 4 cells (fifo/fair x cap 2/none) x 3 seeds, ~4 h -> results/part3_final/"
	@echo "               refuses if results exist: FORCE=1 start over, RESUME=1 continue an interrupted run"
	@echo "make part3-pilot       - the pilot (calibration + short phases, cap 2) -> results/part3_pilot/"
	@echo "make part3-nocap-pilot - the pilot without the per-tenant cap -> results/part3_nocap_pilot/"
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

smoke: test   ## the test suite, then one short run of each part -> results/smoke/ (gitignored)
	bash scripts/smoke.sh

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

part3: install   ## the reported Part 3 results: 4 cells x 3 seeds, sequential (~4 h) -> results/part3_final/ (FORCE=1 / RESUME=1)
	FORCE=$(FORCE) RESUME=$(RESUME) bash scripts/part3/run_final.sh

part3-pilot: install   ## the pilot: calibration + 3 seeds x (fifo, fair), short phases -> results/part3_pilot/ (FORCE=1)
	FORCE=$(FORCE) RESUME=$(RESUME) bash scripts/part3/run_pilot.sh

part3-nocap-pilot: install   ## the pilot with TENANT_MAX_ACTIVE_STEPS=4 -> results/part3_nocap_pilot/ (FORCE=1)
	FORCE=$(FORCE) RESUME=$(RESUME) bash scripts/part3/run_nocap_pilot.sh

regression: install   ## Part 1 + Part 2 experiments with the scheduler -> results/regression/
	bash scripts/part3/regression.sh

demo-live: install   ## scripts/demo/: setup, then demos 1-3 in order (the demo's processes keep running: make demo-stop)
	bash scripts/demo/demo_setup.sh
	bash scripts/demo/demo1_crash.sh
	bash scripts/demo/demo2_approval.sh
	bash scripts/demo/demo3_late.sh

demo-stop:
	bash scripts/demo/demo_stop.sh

demo:
	$(UV) run --frozen python scripts/demo.py

psql:
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER:-harness} -d harness
