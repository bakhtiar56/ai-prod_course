# Part 1 results: recovery and idempotency

Generated 2026-12-18T13:55:33+00:00 by `scripts/part1/metrics.py` from the raw CSVs in `results/part1/`.

## Setup

* Runs per scenario: baseline n=10, S1 crash between steps n=10, S2 crash during LLM call n=10, S3 lost ack ×2 n=10, S4 transient exhausted n=10; jobs run one at a time.
* Job: 3 chemicals ['CHEM-001', 'CHEM-002', 'CHEM-003'], agent loop (3 decisions) → draft_report → publish.
* **Simulated** LLM and SDS store (`LLM_MODE=sim`, `SDS_MODE=sim`), seed 42, LLM latency 1.0 s ×U[0.8, 1.2], tool latency 0.2 s. Real-model runs are reported separately (README, LLM section).
* Retry policy: 1 s initial, ×2 backoff, 10 s cap, 4 attempts; heartbeat every 1 s, heartbeat timeout 5 s.
* Worker crash = injected `os._exit(1)`; the runner then kills the process (SIGKILL / TerminateProcess) and starts a new worker after `PART1_RESTART_DELAY_S` = 0 s (i.e. immediately; see *Worker downtime*). No job state is edited.
* Host: Windows-10-10.0.19045-SP0, 4 CPUs, Python 3.11.0. Infra: Temporal 1.29.1 + PostgreSQL 16.6 in Docker.
* Percentiles: linear interpolation; with n = 10, p95 is close to the maximum.

## Verification

| scenario | runs | verified | what is checked |
|---|---|---|---|
| baseline | 10 | 10 | SUCCEEDED, every call attempt 1 / ok, 1 publication |
| S1 crash between steps | 10 | 10 | worker crashed after extract; no fetch_sds/extract attempt > 1; steps before the crash ran only on the first worker |
| S2 crash during LLM call | 10 | 10 | worker crashed in draft_report; draft attempts = [crashed, ok], retry on the new worker |
| S3 lost ack ×2 | 10 | 10 | publish attempts = [transient, transient, ok]; registry: 1 created + 2 replayed; 1 publication |
| S4 transient exhausted | 10 | 10 | FAILED after exactly 4 draft attempts with a readable reason; gaps ≈ 1/2/4 s; nothing published |

## Recovery latency (seconds)

| scenario | interval | n | p50 | p95 | max |
|---|---|---|---|---|---|
| S1 crash between steps | worker_ready → first activity started | 10 | 0.99 | 2.01 | 2.01 |
| S1 crash between steps | worker_ready → first step attempt | 10 | 11.74 | 12.33 | 12.47 |
| S1 crash between steps | crash → old worker exit observed | 10 | 0.05 | 0.21 | 0.31 |
| S1 crash between steps | new worker spawn → worker_ready | 10 | 4.94 | 7.95 | 9.29 |
| S1 crash between steps | crash → new worker_ready | 10 | 5.01 | 8.19 | 9.69 |
| S1 crash between steps | crash → first activity on new worker | 10 | 6.01 | 8.32 | 9.84 |
| S1 crash between steps | largest idle gap on new worker (sticky stall) | 10 | 10.14 | 10.80 | 11.17 |
| S2 crash during LLM call | worker_ready → first activity started | 10 | 1.91 | 2.62 | 2.89 |
| S2 crash during LLM call | worker_ready → first step attempt | 10 | 1.92 | 2.63 | 2.90 |
| S2 crash during LLM call | crash → old worker exit observed | 10 | 0.07 | 0.10 | 0.10 |
| S2 crash during LLM call | new worker spawn → worker_ready | 10 | 4.07 | 4.78 | 4.89 |
| S2 crash during LLM call | crash → new worker_ready | 10 | 4.18 | 4.86 | 4.96 |
| S2 crash during LLM call | crash → first activity on new worker | 10 | 6.15 | 6.29 | 6.30 |
| S2 crash during LLM call | largest idle gap on new worker (sticky stall) | 10 | 10.25 | 10.39 | 10.39 |

First activity executed by the restarted worker: S1 crash between steps: `record_step#2` ×10; S2 crash during LLM call: `draft_report#2` ×10.

*Interpretation.* The new worker becomes ready ~4.3 s after the crash (process start + Temporal connect). The interrupted activity cannot be retried until Temporal declares the dead attempt lost (heartbeat timeout 5 s from its last heartbeat) and, for the step retry, the 1 s retry interval has passed. So `worker_ready → first activity` mostly measures the remaining failure-detection time, not worker speed.

*Sticky-queue stall.* After a crash, the job's next workflow task is still routed to the dead worker's sticky queue; the server reroutes it to the normal queue only after `sticky_queue_schedule_to_start_timeout` (10 s here, the SDK default). That is the 'largest idle gap' row, and it is paid once per crashed job on top of failure detection. `WORKER_STICKY_TIMEOUT_S` lowers it; see *Sticky timeout: 10 s vs 2 s*.

## Worker downtime in the crash scenarios (seconds)

| scenario | n | restart delay in script | crash → old worker exit observed (p50) | new worker spawn → worker_ready (p50) | downtime = crash → new worker_ready p50 | p95 | max |
|---|---|---|---|---|---|---|---|
| S1 crash between steps | 10 | 0 | 0.05 | 4.94 | 5.01 | 8.19 | 9.69 |
| S2 crash during LLM call | 10 | 0 | 0.07 | 4.07 | 4.18 | 4.86 | 4.96 |
| S1 crash between steps (sticky2) | 10 | 0 | 0.07 | 5.21 | 5.28 | 8.73 | 8.88 |
| S2 crash during LLM call (sticky2) | 10 | 0 | 0.07 | 5.51 | 5.60 | 8.80 | 9.50 |

The scripts restart the worker **immediately** (`PART1_RESTART_DELAY_S=0`), so the worker is down only for the old process's exit plus the new process's start-up (`uv run` launcher, Python imports, connecting to Temporal; ~4–6 s on this Windows host). All recovery numbers above are conditional on that downtime. With a longer outage, recovery is delayed by the extra downtime, but the server-side timers (heartbeat timeout, retry interval, sticky timeout) keep running while no worker is up, so they overlap with the downtime instead of adding to it: roughly, recovery ≈ max(downtime, failure detection + sticky stall) + start of the first activity. Set `PART1_RESTART_DELAY_S` to measure that.

## Sticky timeout: 10 s (default) vs 2 s (S1 and S2 only)

| scenario | sticky timeout | n | completion p50 | completion p95 | largest idle gap p50 | largest idle gap max | full history replays |
|---|---|---|---|---|---|---|---|
| S1 crash between steps | 10 s (default) | 10 | 27.02 | 36.05 | 10.14 | 11.17 | 10 inferred (1/job) |
| S1 crash between steps | 2 s | 10 | 19.67 | 23.16 | 2.09 | 2.29 | 10 logged / 10 inferred (1/job) |
| S2 crash during LLM call | 10 s (default) | 10 | 26.53 | 27.27 | 10.25 | 10.39 | 10 inferred (1/job) |
| S2 crash during LLM call | 2 s | 10 | 20.67 | 24.77 | 2.11 | 2.28 | 10 logged / 10 inferred (1/job) |

`WORKER_STICKY_TIMEOUT_S=2`, everything else identical (same seed, same immediate restart). *Largest idle gap* = longest pause between consecutive log events of the job on the restarted worker. *Full history replays* are counted from the worker logs: *logged* = the workflow's "full history replay" line (added for this comparison, so the 10 s runs do not have it); *inferred* = the restarted worker ran workflow code for the job, which a fresh process with an empty cache can only do after replaying the history from the start. On the 2 s runs both methods agree. In both settings each crashed job is replayed exactly once (by the new worker), and the old worker never replays.

*Trade-off.* Lowering the sticky timeout to 2 s cut the post-crash stall from ~10 s to ~2 s (about 7 s off the p50 completion of a crashed job) without adding replays here, because a restarted worker has an empty cache and must replay the full history once in either setting. We keep the 10 s default in `config.py` because the timeout also applies to live workers: under load, a busy worker that does not poll its sticky queue within 2 s loses the task to another worker, which must replay the whole history, a cost that grows with history length and is paid on every slow poll, whereas the 10 s stall is paid only once per crash.

## Job completion time (seconds, Temporal start → close)

| scenario | n | status | p50 | p95 | max | Δ p50 vs baseline |
|---|---|---|---|---|---|---|
| baseline | 10 | SUCCEEDED 10 | 10.44 | 12.01 | 12.27 | – |
| S1 crash between steps | 10 | SUCCEEDED 10 | 27.02 | 36.05 | 38.59 | +16.58 |
| S2 crash during LLM call | 10 | SUCCEEDED 10 | 26.53 | 27.27 | 27.54 | +16.09 |
| S3 lost ack ×2 | 10 | SUCCEEDED 10 | 12.98 | 13.10 | 13.12 | +2.54 |
| S4 transient exhausted | 10 | FAILED 10 | 19.77 | 20.13 | 20.14 | +9.33 |

S4 is time to FAILED (no report is produced).

## Calls per job and repeated calls

| scenario | n | LLM calls/job | tool calls/job | publish calls/job | repeated LLM (total) | repeated tool (total) | repeated publish (total) |
|---|---|---|---|---|---|---|---|
| baseline | 10 | 4.0 | 6.0 | 1.0 | 0 | 0 | 0 |
| S1 crash between steps | 10 | 4.0 | 6.0 | 1.0 | 0 | 0 | 0 |
| S2 crash during LLM call | 10 | 5.0 | 6.0 | 1.0 | 10 | 0 | 0 |
| S3 lost ack ×2 | 10 | 4.0 | 6.0 | 3.0 | 0 | 0 | 20 |
| S4 transient exhausted | 10 | 7.0 | 6.0 | 0.0 | 30 | 0 | 0 |

A repeated call = an extra attempt of the same step (same `seq`): physical re-execution, visible in the `calls` table. Repeated *computation* is expected in S2/S4; repeated *side effects* are not (next table).

*S2: the outcome of the interrupted call is uncertain, and that is harmless here.* When the worker dies inside `draft_report`, nobody knows whether the LLM call finished. Temporal only sees that the attempt stopped heartbeating and runs `draft_report` again on the new worker (the 10 repeated LLM calls above). The simulated LLM has no external side effect, so the re-run is repeated computation only: it costs time and tokens (next tables) and changes nothing outside the job. The only step with an external side effect is `publish`, and it is protected by the idempotency key `<job_id>:report:v1`, so even a repeated publish creates at most one publication.

## Logical publications (side effects)

| scenario | jobs | publish requests | registry: created | registry: replayed | logical publications | duplicate logical publications |
|---|---|---|---|---|---|---|
| baseline | 10 | 10 | 10 | 0 | 10 | **0** |
| S1 crash between steps | 10 | 10 | 10 | 0 | 10 | **0** |
| S2 crash during LLM call | 10 | 10 | 10 | 0 | 10 | **0** |
| S3 lost ack ×2 | 10 | 30 | 10 | 20 | 10 | **0** |
| S4 transient exhausted | 10 | 0 | 0 | 0 | 0 | **0** |

Duplicates must be 0: every publish attempt of a job carries the same `Idempotency-Key` (`<job_id>:report:v1`) and the registry stores it under a UNIQUE constraint.

## Extra tokens caused by recovery (estimate)

| scenario | n | extra tokens/job | extra tokens total | vs baseline job tokens |
|---|---|---|---|---|
| baseline | 10 | 0 | 0 | 0% |
| S1 crash between steps | 10 | 0 | 0 | 0% |
| S2 crash during LLM call | 10 | 616 | 6160 | 42% |
| S3 lost ack ×2 | 10 | 0 | 0 | 0% |
| S4 transient exhausted | 10 | 1848 | 18480 | 127% |

Baseline LLM tokens per job (p50): 1451 (simulator token counts: len/4). Estimate: each repeated LLM attempt is charged as a full call, i.e. like the successful attempt of the same step (or the baseline median for that step: agent_decide 283, draft_report 616). This is an upper bound: a crashed call may stop early, and providers usually do not bill 429/5xx responses. Set `PRICE_PER_1K_TOKENS` for a cost column.

## S4 retry delays (seconds, end of attempt → start of next, from `calls`)

| gap | policy delay | n | p50 | min | max |
|---|---|---|---|---|---|
| attempt 1 → 2 | 1 | 10 | 1.10 | 1.08 | 1.11 |
| attempt 2 → 3 | 2 | 10 | 2.09 | 2.08 | 2.12 |
| attempt 3 → 4 | 4 | 10 | 4.09 | 4.08 | 4.11 |

The extra ~0.1–0.3 s over the policy delay is task dispatch latency (server → worker poll).

## Raw data

`<scenario>_runs.csv` (one row per job), `<scenario>_calls.csv` (every activity attempt), `<scenario>_meta.json` (parameters), `logs/<scenario>/` (JSON logs of every process). Files and log folders ending in `__sticky2` are the S1/S2 runs with `WORKER_STICKY_TIMEOUT_S=2` (`scripts/part1/sticky_compare.sh`).
