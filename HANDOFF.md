# Handoff: durable SDS report agent (Parts 1–3)

A chemical-safety report agent (SDS documents → report) on Temporal (Python SDK 1.38), PostgreSQL and FastAPI.

* **Start:** `make up` (Temporal and Postgres in Docker), then `make test` (86 tests, about 75 s). `make help`
  lists every command.
* **Read:** `README.md` has the design, the state machine and the report answers.
* **Git tags:** `part1-done`, `part1-real-done`, `part2-done`, `part3-done`, `part3-ablation`, `part3-final`.
* **Secrets:** API keys live only in `.env` (gitignored). Only `make part1-real` needs one (Groq).

## Part 1: durable execution and crash recovery

**Results:** `results/part1/summary.md` (simulated LLM) and `results/part1_real/summary.md` (real model).

**Numbers:**

* **Scenarios:** 50/50 runs verified across baseline, crash between steps, crash during an LLM call, lost
  publish acks and exhausted retries.
* **Publications:** exactly one per job; with lost acks, the registry saw 1 created + 2 replayed requests.
* **Crash recovery:** the first activity on the new worker comes p50 6.0 s after the crash. A further ~10 s
  stall follows on the dead worker's sticky queue; `WORKER_STICKY_TIMEOUT_S=2` cuts that to ~2 s.
* **Real model** (Groq `gpt-oss-20b`, real SDS data): 5/5 jobs succeeded, with 0 scope violations and 0 JSON
  parse failures, including one job whose worker crashed mid-call.

**Decisions:**

* **Temporal history is the durable state.** Postgres is a queryable mirror with idempotent writes keyed by
  `(job_id, seq)`.
* **Publish repeats the same idempotency key on every attempt.** Activities are at-least-once, and only the
  registry can deduplicate.
* **Retries are bounded:** 4 attempts with 1/2/4 s backoff, plus token and decision budgets.
* **Sticky timeout kept at 10 s.** A shorter one causes extra replays under load.

**Limitations:**

* The model's free-text quality is not checked automatically; one wrong remark was found by hand.
* Retry tests take about 7 s, because the test server doesn't skip backoff.

## Part 2: event-driven lifecycle (approval, deadline, cancellation)

**Results:** `results/part2/summary.md`.

**Numbers:** 116/116 runs verified across E1–E6: approvals, timeouts, duplicate and late events, races, and
kill -9 while waiting.

* **Races:** out of 50 three-way races, 45 ended CANCELLED and 5 SUCCEEDED. Cancel loses only once `publish`
  is scheduled. When approve and cancel are forced into the same workflow task (E5b), cancel won 10/10.
* **Latency, event → transition:** approve p50 0.29 s (p95 1.73 s); cancel p50 0.52 s (p95 1.44 s).
* **Approve after a kill -9:** about 10.4 s, which is the sticky-queue stall.

**Decisions:**

* **`publish` is the commit point.** Nothing before it has external effects, so cancel and deadline need no
  compensation.
* **Precedence:** cancel > deadline > reject > approve > step completion. A terminal state is final; this is
  enforced in the workflow, by a SQL guard and by a DB trigger.
* **`event_id` is required** (HTTP 400 without it). It is the dedup key in the API and the Temporal update id.
* **High-hazard jobs always need approval** (`approval_forced`), even when the agent says `finish`.

**Limitations:** no approval reminders or escalation, and only one approval per job.

## Part 3: slot scheduler, fair policy, admission control

**Results:**

* main report: `results/part3_final/cap/summary.md`. It includes `results/part3_final/analysis.md` (with the
  pilot conclusions that held or flipped) and the regression section.
* policy × cap table: `results/part3_final/ablation.md`;
* Parts 1–2 rerun with the scheduler: `results/regression/`;
* pilot: `results/part3_pilot/` and `results/part3_nocap_pilot/`.

**Commands:**

* `make part3`: about 4 h. It refuses to run if results already exist; `FORCE=1` starts over, `RESUME=1`
  continues an interrupted run.
* `make part3-pilot`, `make part3-nocap-pilot`: the pilot.

**Numbers** (4 cells × 3 seeds; identical job streams per seed; every tenant × class group has ≥ 20 completed
jobs):

* **Invariants:** caps never exceeded, no slot held while waiting for approval, and no slot leaked, in all 12
  runs.
* **The per-tenant cap:** isolation paid for with idle slots. Slots sat idle 68–73% of queued time with the
  cap and 4–5% without.
  * Light tenants are protected under FIFO: B·long p95 68 s with the cap, 110 s without.
  * The heavy tenant pays: A·short p95 117–125 s vs 71–76 s.
  * More 429s: 39–43 vs 17.
* **The fair policy:** cuts the light tenants' waits under both cap settings, mostly C's (C·long p95 74 → 35 s
  with the cap, 109 → 26 s without).
  * A misses more deadlines: 9 → 15 with the cap, 1 → 8 without.
  * Throughput and work shares are unchanged.
* **Worker not the bottleneck:** dispatch p50 0.18 s, and slots sat free with eligible work waiting only 3–5%
  of the time.
* **Regression:** every Part 1–2 check passes. Jobs take ~3 s longer (per-step slot overhead), and crash
  recovery is unchanged.

**Decisions:**

* **Slot waits happen in the workflow:** it requests a slot, then waits for a signal. Deadline and cancel apply
  while QUEUED, and waiting for approval holds no slot.
* **Leases ride on step heartbeats** and are reclaimed after a worker dies (`SlotLost` → re-request).
* **Publish needs no slot.** Release is idempotent.
* **Fair is stride scheduling**, with aging within a tenant.
* **Caps, admission and the scheduler are per task queue,** which isolates runs and tests.
* **Final run design:** fixed phases (identical streams, checked by hash); runs strictly one after another; an
  800 s steady phase and 3 seeds as the cheapest way to reach n ≥ 20. Step durations were not shortened.
* **Recommendation:** fair without a hard per-tenant cap is the best trade for this workload. Keep a cap only
  to bound one tenant's slot use. Under FIFO the cap is essential.

**Limitations:**

* **No preemption:** light tenants' single-step waits reached 16–28 s.
* **Not work-conserving:** the per-tenant cap leaves slots idle when only the heavy tenant has queued work.
* **Fair counters are in memory,** so a scheduler restart forgets past usage.
* **Admission rejects;** it doesn't queue.
* **Unstable counts:** missed deadlines and rejections are small counts, and several flipped between pilot and
  final.
* **Hardware:** a 4-CPU laptop. A 35 min pause during the overnight run fell between cells, so no measurement
  was affected.

## Open items

* **Not measured:** a per-tenant cap of 3, priorities under load, and reserved slots for short jobs.
* **Not built:** approval escalation, and automatic checks of the model's output.
* **`TASK.md`** (the assignment text) is deliberately not tracked in git.
