# SDS safety-report agent: long-running agent harness

An agent that writes a chemical safety report from Safety Data Sheets (SDS). It runs as a
durable Temporal workflow with PostgreSQL state and a FastAPI control plane.

**Final report:** [REPORT.md](REPORT.md) (results, charts, guarantees, answers to the required questions).
**Quick check:** `make up`, then `make smoke` (test suite plus one short run of each part).

> **Status: Parts 1–3 done.** Part 1: restart-safe agent (persisted steps, bounded retries, idempotent
> publication, fault and crash injection, call accounting). Part 2: event-driven lifecycle (explicit state
> machine with a transitions log, workflow-enforced approval, deduplicated events, absolute deadlines,
> cancellation with a commit point, race rule). Part 3: backpressure and fair scheduling (Postgres-backed
> slot scheduler with global and per-tenant caps, fifo|fair policies, leases, admission control, load
> experiment). Results: `results/part1/`, `results/part2/`, `results/part3_final/cap/summary.md`; the answers to the
> report questions are in [Report](#report-answers).

## Stack

| Component | Version | Role |
|---|---|---|
| Temporal Server (`temporalio/auto-setup`) | 1.29.1 | Durable execution: event history, timers, retries, signals |
| Temporal UI (`temporalio/ui`) | 2.61.0 | Inspect workflow histories at http://localhost:8080 |
| PostgreSQL (`postgres:16.6-alpine`) | 16.6 | Temporal persistence + `harness` DB (jobs, steps, calls) + `registry` DB |
| Mock safety registry (FastAPI, in Docker) | n/a | External publication service, deduplicates by `Idempotency-Key` |
| `temporalio` Python SDK | 1.38.0 | Workflow + activities |
| FastAPI / uvicorn / asyncpg / httpx / pydantic / pytest | pinned in `pyproject.toml`; every transitive dep in `uv.lock` | |

## Run

Prerequisites: Docker with Compose v2, [uv](https://docs.astral.sh/uv/), GNU make.

```bash
make up        # infra; waits until healthy
make worker    # terminal 2
make api       # terminal 3   (OpenAPI: http://localhost:8000/docs)
make scheduler # terminal 4   (slot scheduler; without it, steps only start when no other step is queued)
make demo      # terminal 5: one job end to end, PASS/FAIL checks
make test      # test suite (needs `make up`; uses a Temporal time-skipping test server)
make smoke     # make test + one short run of each part -> results/smoke/, PASS/FAIL per part
make demo-live # live demo, pauses for Enter: crash + restart, forced approval + duplicate, late event (make demo-stop)
```
Settings come from environment variables; copy `.env.example` to `.env` (gitignored). The Makefile exports it.

## Layout

```
sds_agent/
  workflow.py      SdsReportWorkflow: agent loop, scope and budget guard, failure reasons, events,
                   deadline, cancellation, slot acquisition before every LLM/tool step
  slots.py         execution slots: fifo/fair policies, inline grant, leases, reclaim (Part 3)
  scheduler.py     slot scheduler process: grants under both caps, signals workflows (Part 3)
  activities.py    step activities + accounting/heartbeat wrapper + idempotent bookkeeping
  llm/             simulated.py (deterministic) | real.py (OpenAI-compatible) | prompts.py
  tools/           sds_store.py (SDS data layer: real | sim), sds_extract.py (section parser),
                   names.py (chemical-name normalization shared by store, API, scope rule)
  chaos.py         crash injection (once per job)
  errors.py        TransientError, PermanentError, ScopeViolation, BudgetExceeded
  config.py        retry policy, timeouts, budget defaults (code) + Settings (env)
  schemas.py       API models, workflow/activity dataclasses, states
  schema.sql       jobs, idempotency_keys, events, transitions, invalid_transitions, step_results, calls,
                   crash_markers, step_releases, slot_requests, admissions
  api.py, worker.py, log.py, db.py
registry/          mock safety registry
tests/             pytest suite
scripts/           part1/, part1_real/, part2/, part3/ experiment runners + metrics
data/sds_real/     chunks.jsonl: real Fisher SDS chunks (15 chemicals) for SDS_MODE=real
```

## Job state model

The workflow is the source of truth for the state; `jobs.status` is its mirror, written only by the
workflow's `set_status` activity. Every change is also a row in `transitions`.

```mermaid
stateDiagram-v2
    [*] --> QUEUED: POST /jobs (new Idempotency-Key)
    QUEUED --> RUNNING: started (first slot granted)
    QUEUED --> CANCELLED: cancel
    QUEUED --> TIMED_OUT: deadline
    RUNNING --> WAITING_EVENT: approval_forced (policy) / approval_requested (agent)
    WAITING_EVENT --> RUNNING: approved (approve event)
    WAITING_EVENT --> FAILED: rejected_by_reviewer (reject event)
    WAITING_EVENT --> CANCELLED: cancel
    WAITING_EVENT --> TIMED_OUT: deadline
    RUNNING --> SUCCEEDED: published
    RUNNING --> FAILED: step_failed / scope_violation / budget_exceeded
    RUNNING --> CANCELLED: cancel (before publish started)
    RUNNING --> TIMED_OUT: deadline (before publish started)
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
    TIMED_OUT --> [*]
```

Terminal states are `SUCCEEDED`, `FAILED`, `CANCELLED` and `TIMED_OUT`, and they are final at three levels:
1. The workflow never transitions out of a terminal state (`_transition` returns early).
2. Every status write is `UPDATE jobs ... WHERE status <> ALL(<terminal>)`.
3. A Postgres `BEFORE UPDATE` trigger (`jobs_terminal_guard`) drops any other update of a terminal job
   row and logs it to `invalid_transitions`. That count must stay 0, and it is 0 in every experiment.

`transitions (job_id, seq, from_status, to_status, cause, event_id, at, recorded_at)`: `seq` comes
from the workflow (deterministic, so a replayed write is `ON CONFLICT DO NOTHING`), `at` is
`workflow.now()` of the task that made the transition, `recorded_at` the DB commit time, `cause`
the reason (`created`, `started`, `approval_forced`, `approval_requested`, `approved`, `cancel`, `deadline`,
`published`, `rejected_by_reviewer`, `step_failed`, ...), and `event_id` the external event that caused it.
`jobs.failure_reason` holds the code (`step_failed`, `scope_violation`, `budget_exceeded`,
`rejected_by_reviewer`) and `jobs.error` the readable reason, e.g. `draft_report: TransientError after 4 attempts: simulated LLM 503 Service Unavailable`.

## Steps and the agent loop

```mermaid
flowchart TD
    S([workflow started]) --> F0["fetch_sds (first requested chemical)"] --> E0[extract]
    E0 --> B{"decision_steps < max_decision_steps?"}
    B -- no --> BX[["FAILED: budget_exceeded"]]
    B -- yes --> D["agent_decide (LLM)"]
    D --> T{"tokens_used <= max_tokens?"}
    T -- no --> BX
    T -- yes --> A{action}
    A -- request_approval --> AP["remember: approval requested"] --> B
    A -- fetch_more --> SC{"chemical listed in the job request?"}
    SC -- "no: blocked, never executed" --> V["scope_violations += 1"] --> V2{"violations >= 2?"}
    V2 -- yes --> VX[["FAILED: scope_violation"]]
    V2 -- no --> B
    SC -- "yes, already extracted" --> B
    SC -- "yes, new" --> F["fetch_sds"] --> E[extract] --> B
    A -- finish --> DR["draft_report (LLM)"]
    DR --> T2{"tokens_used <= max_tokens?"}
    T2 -- no --> BX
    T2 -- yes --> G{"approval required by policy, or requested by the agent?"}
    G -- no --> P
    G -- yes --> W[["WAITING_EVENT (approval_id = job_id:approval:n)"]]
    W -- approve --> P["publish (Idempotency-Key = job_id:report:v1): COMMIT POINT"] --> OK[["SUCCEEDED"]]
    W -- reject --> RX[["FAILED: rejected_by_reviewer"]]
```

Every rectangle is a Temporal Activity with the retry policy below. If an activity fails
permanently or exhausts its retries, the workflow catches the error, sets `FAILED: step_failed`
with a readable reason, and the Temporal execution fails non-retryably.

| Step | Kind | Input → persisted result | start_to_close |
|---|---|---|---|
| `fetch_sds` | tool | chemical → SDS sections 2/7/8/10 from the SDS store | 15 s |
| `extract` | tool | sections → hazards (signal word, hazard classes and statements, PPE, incompatibilities, storage) | 15 s |
| `agent_decide` | LLM | state → `{"action": "fetch_more"\|"request_approval"\|"finish", "chemical": str\|null}` | 30 s |
| `draft_report` | LLM | hazards → Markdown report + sha256 | 30 s |
| `publish` | side effect | report + idempotency key → `publication_id` | 15 s |

**Where results are persisted.** Every activity result is stored in the Temporal event history
when the activity completes; that is what makes a step "done". On replay the workflow takes the
result from history and does not call the activity again. After completion the workflow also
writes the result to `step_results (job_id, seq, step, attempt, result_json, finished_at)`. That
table is a mirror for status queries and is keyed `(job_id, seq)`, so the write is idempotent.

**Agent guard.** The guard runs in deterministic workflow code, not in the LLM activity. The
LLM may propose anything; the workflow decides what runs.
* `fetch_more` runs only for chemicals in the job request. Anything else is blocked: no activity
  runs, a warning with `job_id`/`step`/`attempt` is logged, and `jobs.scope_violations` is
  incremented. The 2nd violation → `FAILED: scope_violation`.
* Hard budgets per job (request fields, documented defaults): `max_decision_steps=5` and
  `max_tokens=20000` (tokens_in + tokens_out over all LLM calls). Exceeding either →
  `FAILED: budget_exceeded`, checked before each decision and after each LLM result, so a job
  over budget never publishes.
* `request_approval` is recorded and the loop continues; the wait happens after the draft (the reviewer
  approves the report). See [Approval](#approval-enforced-by-the-workflow).
* A malformed decision or an unknown action from the LLM is a `TransientError`, so the step is retried.

## SDS data layer

[sds_agent/tools/sds_store.py](sds_agent/tools/sds_store.py) exposes one call that `fetch_sds` uses:
`get_sds(chemical) -> {"chemical", "name", "source", "sections": {"2", "7", "8", "10"}}`.
`SDS_MODE` selects the backend (default `sim`):

| Backend | Data | Chemicals |
|---|---|---|
| `real` | `data/sds_real/chunks.jsonl` (real Fisher SDS chunks), loaded once at worker startup and grouped by chemical; only sections 2, 7, 8 and 10; multi-chunk sections joined in page order. No embeddings or vector search | 15, see `make list-chemicals` |
| `sim` | deterministic synthetic SDS from (name, `SIM_SEED`) in the same layout: random hazard classes, PPE, incompatibilities | `CHEM-001` .. `CHEM-500` |

* **Unknown chemical** → `PermanentError("sds_not_found: ...")`: one attempt, job `FAILED: step_failed`.
* **Names**: one normalization ([tools/names.py](sds_agent/tools/names.py): NFKC, casefold, every
  non-alphanumeric run → `-`) is used by the store, the API (the job stores normalized names) and the
  workflow scope rule. In the real store each chemical has a canonical id from its PDF name
  (`isopropanol`) and aliases from the product name (`2-propanol`, `acetone-hplc-grade-99-5`,
  `methylene-chloride`). An alias claimed by two chemicals is dropped.
* **Scope rule**: `fetch_more` is allowed only if `normalize(chemical)` is in the normalized request list.
  This is a pure string comparison, because workflow code cannot query the store. Store aliases do
  **not** widen scope: requesting `methylene chloride` and proposing `dichloromethane` is a violation.
  The agent is shown the normalized request list and asked to use exactly those names.
* **Data quality**: the loader skips malformed lines and logs their line numbers (the current file loads
  cleanly: 353 chunks, 15 chemicals).
* `extract` ([tools/sds_extract.py](sds_agent/tools/sds_extract.py)) parses the OSHA/Fisher layout
  (text hazard statements, no H-codes) and also collects H-codes when they are present.

## Retries, errors, timeouts

Defined in [sds_agent/config.py](sds_agent/config.py). They are code constants, not env
variables, because workflow code must replay with the same values on every worker.

| Setting | Value |
|---|---|
| `initial_interval` / `backoff_coefficient` / `maximum_interval` | 1 s / 2.0 / 10 s (delays 1 s, 2 s, 4 s) |
| `maximum_attempts` | 4 (total, including the first) |
| `non_retryable_error_types` | `PermanentError`, `ScopeViolation`, `BudgetExceeded` |
| `start_to_close_timeout` | LLM steps 30 s (`LLM_MODE=real`: `LLM_TIMEOUT_S`, default 120 s, fixed per job in its input), tool steps 15 s, bookkeeping 10 s |
| heartbeat | every activity heartbeats every 1 s; `heartbeat_timeout` = 5 s, so a dead worker is detected in ≤ 5 s |
| sticky queue | `WORKER_STICKY_TIMEOUT_S` (default 10 s, SDK default): after a worker dies, its jobs' next workflow task waits this long before any worker gets it |

| Error | Retried | Typical cause |
|---|---|---|
| `TransientError` | yes | LLM 429/5xx/timeout, malformed simulator output, registry 5xx, lost acknowledgement |
| `PermanentError` | no | `sds_not_found`, `invalid_agent_output` (real LLM: invalid JSON twice), LLM 400/401, registry 4xx |
| `ScopeViolation` | no | raised by the workflow guard |
| `BudgetExceeded` | no | raised by the workflow guard |

Each failed attempt is re-raised with `details=[{"attempt": n}]`, which is where the
"after N attempts" in the reason comes from.

## LLM

`LLM_MODE=sim` (default) uses [llm/simulated.py](sds_agent/llm/simulated.py). It is deterministic
for a given `(SIM_SEED, job_id, step, seq, attempt)`, and has configurable delay, transient and
permanent error rates, "fail the first N attempts", target steps (`SIM_FAIL_STEPS`) and scripted
decisions (`SIM_DECIDE_SCRIPT`, e.g. `fetch_more:mercury`). Token counts are estimated (len/4).

`LLM_MODE=real` uses [llm/real.py](sds_agent/llm/real.py), an OpenAI-compatible
`/chat/completions` client (plain httpx, no vendor SDK). `LLM_PROVIDER` selects a preset:

| Provider | Base URL | Key variable | Default model |
|---|---|---|---|
| `groq` (default) | `https://api.groq.com/openai/v1` | `GROQ_API_KEY` | `openai/gpt-oss-120b` |
| `cerebras` | `https://api.cerebras.ai/v1` | `CEREBRAS_API_KEY` | `qwen-3.8-27b` |
| `custom` | `LLM_BASE_URL` | `LLM_API_KEY` | `LLM_MODEL` |

`LLM_MODEL`, `LLM_BASE_URL` and `LLM_API_KEY` override a preset. Keys live only in `.env` (gitignored).

```bash
LLM_MODE=real make worker            # Groq gpt-oss-120b
LLM_MODE=real LLM_MODEL=openai/gpt-oss-20b make worker   # smaller model, separate quota
```

**Model choice.** `openai/gpt-oss-120b` on Groq with `reasoning_effort=low`. In a probe with
the real decision prompt, it and `gpt-oss-20b` both returned clean JSON in under 1 s, with
reasoning kept out of `content`. `qwen/qwen3.8-27b` was rejected outright on the free tier
(1,000 output tokens/min cap). Measured on one real job (3 chemicals): 4 LLM calls, 2,253 tokens,
0.4–1.0 s per call, about 8 s end to end.

**Free-tier limits** (from Groq response headers): about 100 requests/day per model and 8,000
tokens/min. One job ≈ 4–5 LLM calls, so about 20 real jobs per model per day. Use real mode for
the real-model runs and the simulator for load and failure experiments; the report keeps the two
sets of results separate (`calls.model` = `sim-llm-v1` for the simulator).

**Rate limiting.** A 429 is a `TransientError` whose next retry waits for the provider's
`Retry-After` (capped at 60 s) instead of the 1/2/4 s backoff; it still counts as an attempt.
A 429 "request too large" is permanent. Reasoning tokens count toward `max_completion_tokens`
(`LLM_DECIDE_MAX_TOKENS=1024`, `LLM_DRAFT_MAX_TOKENS=3000`). An empty answer cut off by that cap
is a `PermanentError`, because retrying with the same cap cannot succeed. `<think>` blocks are stripped.

**Robustness for real models.** Requests use temperature 0. If agent_decide's reply is not a valid
decision JSON, the client asks once more within the same attempt (conversation + "return only
JSON" reminder); a second invalid reply raises `PermanentError("invalid_agent_output")`. Parse
failures are logged (`agent output parse failure`) and counted in `Decision.parse_failures`.
Real LLM steps get `start_to_close = LLM_TIMEOUT_S` (120 s), and the step wrapper heartbeats every
1 s from a background task while the request is in flight, so a dead worker is still detected
after 5 s. Tokens come from the API's `usage`; if it is missing they are estimated and
`calls.tokens_estimated` is set. Every response is logged (`llm response`: model, latency, tokens).

### Part 1 with a real LLM

```bash
make up
make part1-real        # scripts/part1_real/run.sh: LLM_MODE=real, SDS_MODE=real, key from .env
```

Runs `openai/gpt-oss-20b` on Groq (override with `LLM_MODEL`): R1 three normal jobs (ethanol;
formaldehyde; acetone + isopropanol + ethyl acetate), R2 one job crashed during `draft_report`,
and R3 a scope probe (chloroform, whose SDS lists acetone). Results are in
[results/part1_real/summary.md](results/part1_real/summary.md), kept separate from the simulated ones. Each job also has
`jobs/<job>/report.md` and `trace.json`. About 13 LLM requests in total. Formaldehyde and chloroform now always
need approval (Part 2 rule), so the runner approves them as soon as they wait; the committed results predate that rule.

## Idempotent publication

* The workflow computes `idempotency_key = f"{job_id}:report:v{REPORT_VERSION}"`. It depends on
  neither the attempt nor the worker, so every retry, replay and post-crash re-execution sends the same key.
* The registry has `UNIQUE(idempotency_key)`. The first request → 201. A repeat → 200 with the same
  `publication_id` and the header `Idempotent-Replay: true`. Same key with a different body → 422.
  `publication_requests` logs every physical request (`created` / `replayed`).
* **Lost acknowledgement**: `FAULT_DROP_ACK=1` (with `FAULT_DROP_ACK_TIMES=N`, default 1) makes the
  publish activity store the publication and then raise `TransientError` as if the response
  were lost. The retry receives `Idempotent-Replay: true` and the original id. Result: 2 physical
  requests, 1 publication (covered by a test).

### Guarantees (and their limits)

| Operation | Guarantee | Mechanism |
|---|---|---|
| Completed step (result in history) | not executed again after a crash | Temporal event history + replay |
| Step in flight when the worker dies | executed again (at-least-once) after heartbeat timeout | Temporal retry; repeat visible in `calls` |
| LLM call | may run more than once; repeated tokens are counted, not prevented | `calls` rows with outcome `crashed` / `transient` |
| Publication | exactly one logical publication per job **within the registry** | deterministic key + `UNIQUE` constraint |
| `step_results`, job status writes | idempotent | `ON CONFLICT DO NOTHING`; `WHERE status NOT IN terminal` |
| Job creation | one job per `(tenant, Idempotency-Key)` | PK on `idempotency_keys`, same transaction as the job row |

Exactly-once is claimed only for the logical publication inside the registry boundary.
Everything else is at-least-once with idempotent effects.

## Part 2: events, approval, deadline, cancellation

### Approval (enforced by the workflow)

Approval is a workflow rule, not an agent choice. After `draft_report` the workflow computes
`approval_policy(chemicals, require_approval)`:
* **required** if any requested chemical, or the canonical SDS id of any extracted chemical (so an alias like
  `Methylene chloride` cannot skip it), is in `HIGH_HAZARD_CHEMICALS` (`sds_agent/config.py`):
  formaldehyde (Carc. 1A), acrylamide (Carc. 1B), dichloromethane (Carc. 1B) and chloroform (Carc. 2), all from
  the real SDS store; or if the job was created with `require_approval=true`;
* **optional**: the agent can also ask for it (`request_approval`) on any other job.

If approval is required and the agent said `finish` without asking, the workflow overrides it: it logs a
warning `approval_forced`, sets `jobs.approval_forced=true` and enters `WAITING_EVENT` with
cause `approval_forced`. The agent can add an approval but can never skip a required one.

On entering `WAITING_EVENT` the workflow sets the deterministic `approval_id = f"{job_id}:approval:{n}"`
(n = 1, 2, ... per wait) and shows it, with `approval_reason`, in `GET /jobs/{id}`. While waiting, the workflow
is parked on `workflow.wait_condition`: no activity runs and no worker slot is held.

### Events

`POST /jobs/{id}/events` with `{event_id, type: approve|reject|note, payload: {approval_id}}`, and
`POST /jobs/{id}/cancel` with `{event_id, reason?}`. Every event, cancel included, must carry a unique
`event_id` chosen by the sender (the dedup key). A missing `event_id`, or a cancel with no body, is
answered **400** and nothing is stored.

| Event | Delivered as | Accepted → | HTTP |
|---|---|---|---|
| approve | Temporal **Update** `approval` (update id = event_id) with a validator | WAITING_EVENT → RUNNING (`approved`) → publish | 200 `accepted` |
| reject | same Update | WAITING_EVENT → FAILED `rejected_by_reviewer` | 200 `accepted` |
| cancel | Temporal **Signal** `cancel` | → CANCELLED (see cancellation) | 202 `accepted` |
| note | Signal `external_event` | logged only | 202 |

The validator rejects without writing anything to history; the API answers **409** with the
outcome, the reason and the current state:
* `stale_approval_id`: the approval_id is not the one currently pending;
* `wrong_state`: the job is not in WAITING_EVENT, or the wait is already decided;
* `late`: the job is terminal, publish has started, or a cancel or deadline is already being applied.

A rejected or late event is counted (`events.outcome`, the `late_events` counter of the workflow
query) and logged as a warning with `job_id` and `event_id`.

**Two dedup layers.**
1. **API**: `events.event_id` is UNIQUE. Every POST runs `INSERT ... ON CONFLICT DO UPDATE SET
   delivery_count = delivery_count + 1`. If the event was already delivered, the API returns **200**
   `{"duplicate": true, ...}` with the *original* outcome and state. If the row exists but was never
   delivered (the API crashed in between), it is delivered again.
2. **Workflow**: a set of processed event_ids (in workflow state, so it survives replay). A redelivered
   approve gets the first result back (`duplicate: true`) and no second transition. Temporal's
   update-id dedup also covers concurrent duplicates.

**Late events.** An event for a closed workflow (DB terminal, update/signal refused because the
execution is closed, or the validator's `late`) is stored with `outcome='late'` and answered
**409** with the terminal state. It changes nothing (experiment E4).

### Deadline

`deadline = created_at + ttl` (`deadline_s` in `POST /jobs`, default **3600 s** =
`DEFAULT_TTL_S`). It is absolute: time in QUEUED and WAITING_EVENT counts. The workflow starts one
deadline timer at its first task, and every wait (approval) and every activity races it. On expiry:
the running activity gets a cancel request, the workflow waits up to `CANCEL_DRAIN_TIMEOUT` (10 s) for
it to stop, then → `TIMED_OUT` (cause `deadline`). A job created after its deadline times out
before running any step. As a backstop, the Temporal workflow execution timeout is set to
`deadline - now + 60 s` when the job is started.

### Cancellation and the commit point

| State when the cancel signal is processed | Effect |
|---|---|
| QUEUED | → CANCELLED immediately, no step runs |
| WAITING_EVENT | → CANCELLED immediately; any pending approve is `superseded` |
| RUNNING, before publish | no new step starts; the in-flight activity gets a cancel request (delivered on its next heartbeat; heartbeat throttle 1 s) and the workflow waits for it to stop (≤ 10 s). A result that arrives anyway is **discarded** and logged (`late step result discarded`) → CANCELLED |
| RUNNING, publish started | **late**: publish is the commit point. The cancel is recorded as `late` (409 on a repeat), the job finishes SUCCEEDED |
| terminal | late, 409 with the terminal state |

`publish` is the only externally visible side effect, and it is idempotent (`job_id:report:v1`). Every
step before it only reads (SDS store) or writes job-private state (`step_results`, `calls`). So stopping
anywhere before publish leaves nothing to undo, and after publish has started the job always completes.
**No compensation is needed.** The draft of a cancelled job stays in `step_results` as an audit record
and is never published.

### Race rule

Events are applied in **workflow-history order**. The first transition the workflow commits wins,
and terminal states are final. When several things are in the **same workflow task** (signals and
updates are delivered before activity results and timers inside a task, and the workflow resolves
them only after all handlers have run), the precedence is:

**cancel > deadline > reject > approve > step completion**

Consequences:
* cancel and approve in the same task → CANCELLED, approve `superseded` (or rejected as `late` if the
  cancel was already pending when its validator ran);
* cancel and the result of an in-flight step in the same task → the result is discarded;
* deadline and approve together → TIMED_OUT;
* once `publish` is scheduled (`_committed`), cancel and deadline are late → SUCCEEDED.

E5 checks this rule from each run's Temporal history (50 runs, all outcomes match). E5b forces the
same-task case on purpose: approve and cancel are both pending while no worker runs, so the restarted worker
gets them in one workflow task. Cancel wins in 10/10 runs.

## Part 3: backpressure and fair scheduling

### Components

```mermaid
flowchart LR
    C[client] -- "POST /jobs" --> API
    API -- "admission control: 429 + Retry-After" --> C
    API -- "jobs, admissions" --> PG[(Postgres harness DB)]
    API -- "start workflow" --> T[Temporal]
    T --> W["worker: SdsReportWorkflow + activities"]
    W -- "request_slot / release_slot (activities)" --> PG
    S["scheduler process (per pool)"] -- "grant under both caps, reclaim expired leases" --> PG
    S -- "signal slot_granted(request_id)" --> T
    W -- "step heartbeat extends the slot lease" --> PG
```

A **pool** is a task queue: one worker fleet, one scheduler, one set of caps and admission limits.

### Execution slots

Every LLM/tool step (`fetch_sds`, `extract`, `agent_decide`, `draft_report`) needs a slot; `publish` (the commit
point, a quick idempotent call) does not, so a committed job is never delayed past its deadline by a queue.

1. The workflow calls the quick activity `request_slot`, which inserts a row in `slot_requests`
   (`request_id = <job_id>:<seq>:<n>`, deterministic). If no other request of the pool is queued and both caps
   have room, the activity grants it inline (no queue jumping is possible: something queued → no inline
   grant). Otherwise the request stays `pending`.
2. The workflow then waits for the `slot_granted` signal in workflow code (`wait_condition`). No activity
   runs and no worker slot is used while waiting. Cancel and deadline apply during this wait like everywhere
   else: the request is withdrawn (`cancelled`) and the job ends CANCELLED / TIMED_OUT. A job stays **QUEUED**
   until its first slot is granted.
3. The scheduler (`make scheduler`, one active instance per pool via a session advisory lock) runs every
   `SCHED_INTERVAL_S` (50 ms): reclaims expired leases, picks pending requests by policy under
   `GLOBAL_MAX_ACTIVE_STEPS` (default 4) and `TENANT_MAX_ACTIVE_STEPS` (default 2), marks them granted and
   signals the workflows. A failed signal is retried on the next pass; a granted slot of a workflow that no
   longer exists is released.
4. The step activity claims the slot when it starts (`started_at`) and extends `lease_expires_at` while it
   heartbeats (`SLOT_LEASE_TTL_S` = 30 s, extended every 10 s). When the step's work is done the activity
   releases the slot itself; the workflow's `release_slot` activity afterwards is an idempotent backstop
   (also used on cancel, deadline and failure paths).

Both grant paths count and grant inside one transaction holding the pool's advisory lock, so the caps are
exact. The worker runs `max_concurrent_activities = max(WORKER_MAX_CONCURRENT_ACTIVITIES, 2 × cap + 8)`
activities, so the scheduler, not the worker, is the limit. A job in WAITING_EVENT holds no slot: slots are
released after every step and the approval wait is between steps (tested, and checked in every load run).

**Leases.** If a worker dies, nobody extends its step's lease; after at most `SLOT_LEASE_TTL_S` the next grant
pass marks the slot `expired` and gives it to someone else, so a slot is never lost. If Temporal then retries the
step and the slot is gone, the step fails with `SlotLost` (non-retryable) and the workflow requests a new slot
(`n + 1`). If the new worker is up before the lease expires (the usual case: restart ~5 s < 30 s), the retried
attempt simply claims and extends the same slot. The TTL (30 s) is longer than the longest retry backoff
(10 s) plus the heartbeat timeout (5 s), so a slot is not taken away between two attempts of a live step.

### Policies (`SCHED_POLICY`)

* **fifo**: one queue ordered by request time. A request whose tenant is at its cap is skipped (the next one
  is considered), so the per-tenant cap does not block the queue head.
* **fair**: round-robin across tenants with queued requests (stride scheduling: a grant advances the tenant's
  pass by `1/weight`; the lowest pass goes next; `TENANT_WEIGHTS="A=2,B=1"`, default equal). A tenant that
  becomes backlogged starts at the current virtual time, so idle time earns no credit. Within a tenant:
  highest `effective_priority = priority + age / SCHED_AGING_S` first (aging, default 30 s, prevents
  starvation of low-priority jobs), then oldest.

Scheduling happens at **step boundaries**: a running step is never preempted. A short job's step that becomes
ready just after a long step (~10 s) took the last slot waits until some slot frees. With 4 slots the expected
wait is the time to the next release among the 4 running steps, but in the worst case (all slots held by long
steps that just started) it is a full long step, ~10 s, for **every** step of the short job, and the per-tenant
cap can make it the tenant's own long steps. The fair policy limits whose step goes next, not how long a
granted step keeps the slot. This bound applies to a tenant's first queued request. When a light tenant has
several jobs queued, its later requests also wait behind its own earlier ones and its round-robin share. In
the final run, the longest single-step waits under fair were 16–28 s for B and C (`results/part3_final/analysis.md`).
Splitting long steps (or reserving slots per class) would bound this; neither is implemented.

### Admission control

`POST /jobs` counts the pool's non-terminal jobs (QUEUED, RUNNING, WAITING_EVENT) under an advisory lock.
At `MAX_ACCEPTED_JOBS` (default 200) or when the tenant has `TENANT_MAX_ACCEPTED` (default 100) the request
is answered **429** with `Retry-After: ADMISSION_RETRY_AFTER_S` and `{reason, active_total, active_tenant}`;
nothing is created. Every decision (accepted or rejected) is a row in `admissions`. A replay of an
`Idempotency-Key` that was already accepted is never refused.

### Part 3 experiment

`make part3` (needs `make up`; about 4 h, unattended) reproduces the reported Part 3 results. It runs 4 cells
(policy FIFO or fair × `TENANT_MAX_ACTIVE_STEPS` 2 or 4, where 4 means no per-tenant cap) × 3 seeds, one run
after another. The 3-phase load is: steady 0.6 C for 800 s, burst 2 C for 60 s, recovery 0.3 C for a fixed
270 s, where C is the capacity in jobs/s at full slots.

* **Workload:** 3 tenants (A submits 4× as many jobs as B and C) and 2 classes: short steps about 1 s, long
  steps about 10 s, 25% long; 10% need approval, approved 15 s later.
* **Limits:** `GLOBAL_MAX_ACTIVE_STEPS=4`, `MAX_ACCEPTED_JOBS=30`, `TENANT_MAX_ACCEPTED=20`.
* **Identical streams:** every cell gets the byte-identical arrival list per seed. The SHA-256 is in
  `runs.json`, and `scripts/part3/ablation.py` refuses to build the policy × cap table otherwise.
* **Sample size:** every tenant × class group has at least 20 completed jobs.
* **No accidental overwrite:** a cell writes `results/part3_final/done/<cell>` once its checks pass. If
  `results/part3_final/` already holds results (DONE markers or a `runs.json`), `make part3` refuses to run.
  `make part3 FORCE=1` deletes the folder and starts over (committed results stay in git history), and
  `make part3 RESUME=1` continues an interrupted run, skipping finished cells. The log is
  `results/part3_final/run.log`, with a timestamp per cell.

Results go to `results/part3_final/cap/` (cap 2) and `results/part3_final/nocap/` (no per-tenant cap); each has
`runs.json`, raw rows in `runs/`, `summary.md` and charts. The policy × cap table is in
`results/part3_final/ablation.md`, and the interpretation is in `results/part3_final/analysis.md`, which
the main report `results/part3_final/cap/summary.md` includes. It also lists which pilot conclusions held and which flipped.

In short: the per-tenant cap buys isolation for light tenants, which matters under FIFO, at the cost of idle
slots (68–73% vs 4–5% of queued time), longer waits and missed deadlines for the heavy tenant, and more 429s.
The fair policy cuts the light tenants' waits under both cap settings, with the heavy tenant paying the cost.

`make part3-pilot` and `make part3-nocap-pilot` reproduce the **pilot**: 3 seeds, a 75 s steady phase and a
recovery cut when the queue drained. Their output goes to `results/part3_pilot/` and
`results/part3_nocap_pilot/`, and `make part3-pilot` also does the capacity calibration that `make part3`
reuses. The same guard applies (`FORCE=1`; no resume, since each pilot is a single run).

The final run's environment note (in the Setup section of the summary) is read from `run.log`. Each cell
took 19.1–19.2 min. The overnight run paused 35 min between two cells, around 01:00 (after cap·FIFO·seed 33
and before cap·fair·seed 33), most likely because the laptop slept. No run was in progress, so no measurement
was affected.

`make regression` reruns the Part 1 and Part 2 experiments with the scheduler running (caps 1000, so it never
limits them) into `results/regression/`; `results/part3_final/cap/summary.md` compares them with the committed
results, and `results/regression/notes.md` explains the shifts.

## Fault and crash injection

Worker environment variables. Each crash fires **once per job** (a `crash_markers` row is
written before `os._exit(1)`), so the restarted worker lets the job finish.

| Variable | Effect |
|---|---|
| `CRASH_AFTER_STEP=<step>` | exit right after `<step>` completed and Temporal recorded its result (fires in `record_step`) |
| `CRASH_DURING_STEP=<step>` | exit halfway through `<step>`'s simulated delay (`fetch_sds`, `agent_decide`, `draft_report`). With `LLM_MODE=real` the LLM steps exit after the response arrives and before it is returned |
| `FAULT_DROP_ACK=1`, `FAULT_DROP_ACK_TIMES=N` | the publish request succeeds; the first N attempts then raise `TransientError` |

### Manual run: crash during `draft_report` and resume

```bash
make up
make api                                                  # terminal A
CRASH_DURING_STEP=draft_report SIM_LLM_DELAY_S=4 make worker   # terminal B (SDS_MODE=sim)

# terminal C
curl -s -X POST localhost:8000/jobs -H 'Idempotency-Key: crash-1' -H 'Content-Type: application/json' \
     -d '{"tenant_id":"acme-labs","chemicals":["CHEM-001","CHEM-002","CHEM-003"]}'
# -> note job_id. About 15 s later terminal B logs "CRASH INJECTION: worker exits now" (step=draft_report, attempt=1)

curl -s localhost:8000/jobs/<job_id>          # status RUNNING, 9 entries in "steps", calls: 1 llm "crashed"

# terminal B: restart. The same command is fine: the crash marker stops it from firing again.
CRASH_DURING_STEP=draft_report SIM_LLM_DELAY_S=4 make worker
curl -s localhost:8000/jobs/<job_id>          # SUCCEEDED within ~5 s of worker_ready
```

What to check (`make psql`):
```sql
SELECT seq, step, attempt, outcome, started_at, ended_at, worker
  FROM calls WHERE job_id = '<job_id>' ORDER BY call_id;
-- seq 1..9 appear once (no re-execution); seq 10 draft_report: attempt 1 'crashed' (old pid),
-- attempt 2 'ok' (new pid); publish attempt 1 'ok'.
SELECT seq, step, attempt FROM step_results WHERE job_id = '<job_id>' ORDER BY seq;
```
```bash
curl -s "localhost:8001/publications?job_id=<job_id>"     # count 1
```
Resume latency = the `worker_ready.ready_at` log line → the `ts` of "attempt started" for
`draft_report` attempt 2 (~0.1 s in our run, because the 5 s heartbeat timeout had already expired
during the restart). If you restart within 5 s, the retry waits until the heartbeat timeout expires.

## Part 1 experiments

`make part1` (needs `make up`; about 20 min) runs every scenario 10 times (`RUNS=n` to change),
then writes `results/part1/summary.md`. Each script starts its own API and worker on a private task
queue and API port 8100, submits jobs one at a time through the HTTP API, and kills/restarts the
worker itself. No job state is ever edited by hand.

| Script (`scripts/part1/`) | Injection | Verified per run |
|---|---|---|
| `baseline.sh` | none | SUCCEEDED; every attempt 1/ok; 1 publication |
| `crash_between_steps.sh` (S1) | `CRASH_AFTER_STEP=extract`, then kill + restart | no `fetch_sds`/`extract` re-executed (`calls`); steps before the crash ran only on the first worker |
| `crash_during_call.sh` (S2) | `CRASH_DURING_STEP=draft_report`, then kill + restart | draft attempts `[crashed, ok]`, the retry on the new worker |
| `lost_ack.sh` (S3) | `FAULT_DROP_ACK=1 FAULT_DROP_ACK_TIMES=2` | 3 publish attempts, registry 1 created + 2 replayed, 1 publication |
| `transient_exhausted.sh` (S4) | `SIM_LLM_TRANSIENT_RATE=1.0` on `draft_report` | FAILED after exactly 4 attempts, gaps ≈ 1/2/4 s, nothing published |

`scripts/part1/metrics.py` (`PRICE_PER_1K_TOKENS=…` adds cost) reports p50/p95 with n for recovery
latency (`worker_ready` → first activity started, from worker logs) and job completion time (Temporal
start → close), plus repeated LLM/tool/publish calls, duplicate logical publications (must be 0) and
extra tokens due to recovery. Raw data: `results/part1/<scenario>_runs.csv`, `_calls.csv`,
`_meta.json`, `logs/`. The worker logs `activity started` for every activity attempt (an
interceptor), so the first thing a restarted worker does is visible even for bookkeeping activities.

**Experiment settings.** The simulated LLM (1 s ×U[0.8, 1.2]) and simulated SDS store are used, seed 42
(`PART1_SEED`), 3 chemicals per job. On Windows the runner kills the worker's real PID (a uv venv's
`python.exe` is a launcher with the interpreter as a child).

**Finding: sticky-queue stall.** After a crash, the job's next workflow task is still routed to the dead
worker's sticky queue until `sticky_queue_schedule_to_start_timeout` expires (SDK default 10 s, now
`WORKER_STICKY_TIMEOUT_S`). Every crashed job pays it once, on top of the ~5 s heartbeat-timeout
detection. See the "largest idle gap" row in `summary.md`. `make part1-sticky` reruns S1 and S2 with
`WORKER_STICKY_TIMEOUT_S=2`: the stall drops from ~10 s to ~2 s and p50 completion by ~7 s, with the
same single full-history replay per crashed job. The default stays 10 s because, under load, a short timeout
also moves tasks away from slow but live workers, and each move costs a full replay (see `summary.md`).

The runner restarts the worker immediately after the crash (`PART1_RESTART_DELAY_S=0`), so measured
downtime is only process start-up (~4–6 s here); `summary.md` reports it per scenario.

## Part 2 experiments

`make part2` (needs `make up`; about 8 min) runs E1, E1b, E2–E5, E5b and E6 and writes `results/part2/summary.md`. Each
script starts its own API (port 8200) and worker on a private task queue and drives jobs only
through the HTTP API (plus kill -9 in E6). Simulated LLM (0.3 s) and SDS store; `require_approval=true`.

| Script (`scripts/part2/`) | What | Verified per run |
|---|---|---|
| `e1_approval_on_time.sh` (20) | approve with the published approval_id | SUCCEEDED, 1 publication |
| `e1b_forced_approval.sh` (6) | high-hazard job (formaldehyde / chloroform / `Methylene chloride`), `require_approval=false`, agent scripted to `finish` | waits anyway (`approval_forced`), nothing published before the approve, then SUCCEEDED |
| `e2_no_approval_timeout.sh` (5) | ttl 20 s, never approve | TIMED_OUT from WAITING_EVENT within 2 s of the deadline, no activity while waiting, 0 publications |
| `e3_duplicate_approve.sh` (10) | same event_id ×3, sequential / concurrent | one WAITING→RUNNING transition, one publication, 2 responses flagged duplicate with the original outcome |
| `e4_late_approve.sh` (10) | approve and reject after cancel / after timeout | 409 late, state and transitions unchanged |
| `e5_race.sh` (50) | step completion + approve + cancel via `asyncio.gather`, 6 orders × 4 gaps | final state matches the race rule from history, one terminal transition, publications match, discarded result when cancel came first |
| `e5b_same_task_precedence.sh` (10) | kill the worker in WAITING_EVENT, post approve (Update, in the background) then cancel (Signal), start the worker | both handled in one workflow task (equal history length logged by validator and cancel handler); cancel wins: CANCELLED, approve 409 late, 0 publications |
| `e6_restart_while_waiting.sh` (5) | kill -9 the worker in WAITING_EVENT, restart, approve | same approval_id accepted, deadline unchanged, SUCCEEDED |

`scripts/part2/metrics.py` reports event receipt → committed transition latency (p50/p95, n, per
event type, from DB timestamps), duplicate and late counts, invalid transitions (must be 0),
terminal-state changes (must be 0), and cancel → processing stopped (p50/p95). E5 makes the race
controllable with `SIM_HOLD_STEP=draft_report`: the step does its work and then waits for a
`step_releases` row, so the runner decides when it completes.

## Data model

* **jobs**: `job_id` (= workflow id), `tenant_id`, `created_at`, `deadline`, `priority` (0–9, default 5),
  `status`, `current_step` (last completed step), budgets (`max_decision_steps`, `max_tokens`),
  counters (`decision_steps`, `tokens_used`, `scope_violations`), `failure_reason`, `error`, `result`.
* **idempotency_keys**: PK `(tenant_id, idempotency_key)` + request hash; same key with a different body → 422.
  Part 2 adds `require_approval`, `approval_id`, `approval_reason`, `approval_forced`.
* **events**: external events; UNIQUE `event_id`, `type`, `payload`, `received_at`, `delivery_count`,
  `delivered_at`, `outcome` (received/delivered/accepted/rejected/late/superseded), `reason`, `state`
  (job state in the answer), `applied_at` (set with the transition it caused), `http_status`.
* **transitions**: the state log (see the job state model). **invalid_transitions**: rows the terminal guard trigger blocked.
* **step_releases**: test/experiment hook for `SIM_HOLD_STEP`.
* **step_results**: completed step results, see above.
* **slot_requests** (Part 3): one row per slot request: `request_id, task_queue, job_id, tenant_id, step, seq,
  job_class, priority, state (pending/granted/released/expired/cancelled), requested_at, granted_at,
  grant_path (inline/scheduler), policy, lease_expires_at, signaled_at, started_at, released_at, end_reason`.
* **admissions** (Part 3): every admission decision with the counts and limits it was based on.
* **calls**: one row per physical attempt: `job_id, step, seq, attempt, kind (llm/tool/publish),
  tokens_in, tokens_out, started_at, ended_at, outcome (ok/transient/permanent/crashed/cancelled;
  'started' = the worker died without reporting), worker`.
* **crash_markers**: once-per-job crash injection.

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/jobs` | header `Idempotency-Key`; body `{tenant_id, chemicals[], priority?, deadline_s?, require_approval?, max_decision_steps?, max_tokens?}`; 201 new / 200 replay / 422 key reuse |
| POST | `/jobs` (overload) | **429** + `Retry-After` when the pool or the tenant is at its admission limit (Part 3); body `job_class?: short\|long` selects the simulated step duration |
| GET | `/jobs/{id}` | job record (incl. `approval_id`, `approval_reason`, `approval_forced`) + `steps` + `calls` summary + `transitions` + `events` + Temporal status and workflow query |
| POST | `/jobs/{id}/events` | body `{event_id, type: approve\|reject\|note, payload: {approval_id}}`; 400 without event_id / 200 accepted / 202 note / 200 `duplicate: true` / 409 rejected, late or superseded (with state) |
| POST | `/jobs/{id}/cancel` | body `{event_id, reason?}`; 400 without event_id; 202 accepted / 200 duplicate / 409 late (terminal or past the commit point) |

Chemicals: `CHEM-001`..`CHEM-500` with `SDS_MODE=sim`; with `SDS_MODE=real`, the 15 from `make list-chemicals`
(any alias works, e.g. `Methylene chloride`). Anything else fails with `sds_not_found`. `make demo` uses
`CHEM-001..003`; for the real store run `DEMO_CHEMICALS="acetone,Methylene chloride,2-Propanol" make demo`.

## Logs

One JSON object per line from every process. Each line always has `job_id, tenant_id, step,
attempt, event_id` (null when not applicable); inside activities they are filled from Temporal's
activity info. The worker logs `worker_ready` with `ready_at` on startup.
```bash
make worker | jq -c 'select(.job_id=="<id>") | {ts, step, attempt, msg}'
```

## Tests

`make test` runs 86 tests (about 2 min). Part 1: happy path; transient errors retried then succeed; always-transient →
FAILED after exactly 4 attempts with a readable reason; permanent error → no retry; unknown SDS
is permanent; one scope violation blocked and counted; two → FAILED; decision and token budgets;
agent-requested approval; dropped publish ack → one registry row; API idempotency (sequential,
5 concurrent duplicates, per-tenant keys); OpenAI-compatible client against a mocked endpoint (error mapping,
Retry-After, truncation, `<think>` stripping, provider presets); simulator determinism; SDS store (both backends, aliases, malformed lines, `sds_not_found`, extractor on all 15 real documents) and workflow runs on each backend, `sds_not_found` → FAILED with one attempt, normalized scope rule.
Part 2 (`tests/test_lifecycle.py`, `tests/test_api_events.py`): approval happy path; high-hazard job where the
agent says `finish` → still waits (approval_forced); approval policy list; stale approval_id; approve in the wrong
state; reject → FAILED `rejected_by_reviewer`; duplicate event (workflow and API layer, original outcome returned);
undelivered event re-delivered; missing event_id → 400 (events and cancel); late events after terminal → 409, transitions unchanged; cancel in QUEUED, RUNNING
(in-flight activity stopped) and WAITING_EVENT; cancel after publish started → late, SUCCEEDED; deadline while
waiting; deadline counts queue time; race precedence (unit and cancel + approve in the same workflow task); the
trigger blocks updates of terminal jobs.
Part 3 (`tests/test_scheduling.py`): policy units (FIFO caps and cap skipping; fair serves a light tenant behind a
20-request backlog; weights 2:1 over 30 rounds; aging lifts an old low-priority request); global and per-tenant
cap never exceeded under both policies (max concurrency computed from the slot table); a job WAITING_EVENT holds
no slot while another job uses the only one; lease reclaimed after the worker dies, the job gets a new slot
(SlotLost) and nothing is left behind; cancel and deadline while QUEUED for a slot; fair serves a light tenant at
the next grant end to end; admission 429 with Retry-After and `admissions` rows.

## Known limitations

* Real-model output quality is not checked automatically.
* The time-skipping test server does not skip activity retry backoff, so retry tests take ~7 s each.
* The approval wait has no reminder or escalation; it waits until approve, reject, cancel or the deadline.
* Only one approval per job is ever needed (n = 1); the `:approval:{n}` counter exists for a later re-approval rule.
* Scheduling is at step boundaries (no preemption): see the short-job waiting bound in Part 3.
* `TENANT_MAX_ACTIVE_STEPS` is not work-conserving: when only one tenant has queued work, slots above its cap
  stay idle (by design: it bounds what one tenant can take; see `results/part3_final/cap/summary.md`).
* The fair policy's stride counters live in the scheduler process; a restart forgets past usage (slots and
  queue are in Postgres and survive).
* One scheduler instance per pool is active (advisory lock); a standby takes over only when the active one's
  DB session ends.
* Admission control rejects; it does not queue or defer. A rejected client must retry after `Retry-After`.

## Report answers

**Where is job state stored?** The authoritative execution state (which steps completed, their results,
timers, signals, updates) is the Temporal event history of the job's workflow (workflow id = job id), stored in
Temporal's Postgres databases. The workflow is the source of truth for the job's lifecycle state; Postgres
`harness` holds the queryable record it writes through idempotent activities: `jobs` (current state, counters,
result), `transitions` (every state change), `step_results`, `calls`, `events` (external events and their
outcomes), `slot_requests` and `admissions`. API-level dedup state (`idempotency_keys`, `events.event_id`)
lives only in Postgres.

**What happens if a failure occurs between a state update and publication of the next event?** Temporal
records an activity's result and the workflow's next commands atomically per workflow task, so "step done" and
"schedule the next step" cannot be separated: after a crash the workflow replays from history and continues
(Part 1 S1/S2). The DB writes are idempotent mirrors (`ON CONFLICT DO NOTHING` keyed by `(job_id, seq)`);
if a worker dies after writing a row but before Temporal recorded the activity, the retry writes the same
key. In the API: a job row committed but its workflow not started is repaired by the client's retry with the
same `Idempotency-Key` (`_start_workflow` is idempotent); an event row stored but not delivered is delivered by
the next delivery of the same `event_id`. For slots: a slot granted in the DB but whose signal was lost is
re-signalled on the next scheduler pass; a slot released in the DB by an activity whose completion was then lost
turns the retry into `SlotLost` → a new slot request.

**Which operations may be repeated, and how are the consequences limited?** Activities are at-least-once:
step activities (retried up to 4 attempts with backoff; LLM tokens of repeated attempts are counted in
`calls`), bookkeeping writes (idempotent keys), `publish` (same `Idempotency-Key = job_id:report:v1` on every
attempt; the registry deduplicates → one logical publication, Part 1 S3), slot request/release (keyed by
`request_id`, state-guarded updates). Events may be delivered repeatedly: the API dedups by `event_id`
(`events` UNIQUE), the workflow keeps processed event_ids and uses the event_id as Temporal Update id. Retries
are bounded (attempts, budgets on decisions and tokens, deadlines).

**How are races between cancellation, deadline expiry and completion resolved?** In workflow-history order:
the first committed transition wins and terminal states are final (three levels: workflow, `WHERE status NOT IN
terminal`, DB trigger). Within one workflow task: cancel > deadline > reject > approve > step completion.
`publish` is the commit point: once scheduled, cancel and deadline are late and the job completes; nothing
before it has external side effects, so no compensation is needed. Verified by E5 (50 runs) and E5b (forced
same-task, 10 runs). The same rule covers a slot grant that arrives together with a cancel or deadline: the
stop wins and the request is withdrawn.

**What ensures fairness, and what happens during sustained overload?** Fairness: the fair policy's weighted
round-robin across tenants with queued work (FIFO within a tenant, with aging for priorities), plus the hard
`TENANT_MAX_ACTIVE_STEPS` cap that bounds any tenant's share of the slots under either policy. Under sustained
overload, the slot queue grows until admission control caps accepted work (`MAX_ACCEPTED_JOBS`,
`TENANT_MAX_ACCEPTED`): new jobs get 429 + Retry-After instead of an unbounded queue; accepted jobs whose deadline
passes while they wait end TIMED_OUT (their queued request is withdrawn). Throughput stays at the slot capacity.
The measured trade-offs (waiting time per tenant and class, rejections, expirations, share of slot time) are in
`results/part3_final/cap/summary.md`.

**Which guarantees come from the infrastructure, and which are implemented in application code?**
Temporal: durable workflow state and replay after crashes, at-least-once activities with retry policies and
heartbeat timeouts, durable timers (deadline), signals/updates with update-id dedup and validators, workflow-id
uniqueness (one workflow per job), execution timeout as a backstop. Postgres: transactions, UNIQUE constraints,
advisory locks, the terminal-state trigger. Application code: the state machine and transition log, approval
policy, the race rule and commit point, cancellation boundaries, API idempotency keys and event dedup, the
registry's publication dedup, budgets and the scope guard, the slot scheduler (caps, policies, leases, reclaim)
and admission control.
