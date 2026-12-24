# Report: a durable, event-driven harness for a long-running agent

This is the final report for the assignment "Long-Running Agent Tasks and an Event-Driven Harness". Measured
results come from `results/`, and each table names its source file. Design details and the full API are in
[README.md](README.md). To check the setup quickly, run `make up`, then `make smoke` (section 10).

## 1. Summary

* **Scenario:** an agent writes a chemical safety report from Safety Data Sheets (SDS). It fetches and extracts
  documents, decides its next action, drafts the report, waits for approval when needed, and publishes.
* **Stack:** Temporal (durable workflow), PostgreSQL (job record, events, execution slots) and FastAPI (control
  plane).
* **Recovery:** a job resumes by itself after its worker dies, and completed steps are not run again. 50 of 50
  failure-experiment runs behaved as expected.
* **Side effects:** each job has at most one logical publication *inside the registry*, even when
  acknowledgements are lost. Everything else is at-least-once with idempotent effects.
* **Lifecycle:** approvals, deadlines and cancellation survive restarts, and terminal states never change. 116 of
  116 lifecycle runs passed, including 50 three-way races.
* **Load:** the caps on concurrent steps were never exceeded in 12 load runs, and a job waiting for approval holds
  no slot. Accepted work is bounded, and excess jobs get HTTP 429.
* **Fairness:** compared with FIFO, the fair policy cut the light tenants' p95 waits by 18–76%, depending on the
  group. The heavy tenant paid with more missed deadlines, and throughput did not change.

## 2. Environment

| Item | Value |
|---|---|
| Host | Dell Vostro 3558 laptop, Intel Core i5-5200U (4 logical CPUs, 2.2 GHz), 11.9 GiB RAM |
| OS | Windows 10 Home, build 19045 |
| Docker | Docker Desktop, engine 29.4.0 (WSL2 backend, 4 CPUs, 5.7 GiB), Compose 5.1.2 |
| Temporal | Server 1.29.1 (`temporalio/auto-setup`), UI 2.61.0 (2.40.1 during the experiments), Python SDK 1.38.0 |
| PostgreSQL | 16.6 (`postgres:16.6-alpine`), used for Temporal's own persistence, the application and the registry |
| Python | 3.11.0 on the host, 3.11.11 in the registry container |
| Direct dependencies | fastapi 0.166.0, uvicorn 0.56.0, asyncpg 0.32.0, httpx 0.29.0, pydantic 2.14.4, matplotlib 3.11.2, pytest 9.2.0, pytest-asyncio 1.5.0 |
| Real LLM | `openai/gpt-oss-20b` on Groq (hosted API; the model runs on the provider's hardware) |
| Simulated LLM and tools | deterministic for a given seed, job, step and attempt; delays and errors are configurable |

Sources: `results/part1_real/meta.json` and `results/part3_final/cap/runs.json` (platform, CPU count, Python),
`docker-compose.yml`, `pyproject.toml` and `registry/`. The laptop model, RAM and Docker versions were read from the
same machine when this report was written. Every transitive Python dependency is pinned in `uv.lock` and
`registry/requirements.txt`, and every Docker image tag is pinned.

**Why Temporal.** Most of the assignment is durable state, timers, retries and resumption after a crash. Temporal
provides these as one event history per job. With a message broker, we would have had to write timers, recovery and
the consistency between state updates and events ourselves. The price is that workflow code must be deterministic,
activities must be idempotent, and recovery time depends on Temporal's timeouts (section 4).

## 3. Architecture

### Components

```mermaid
flowchart LR
    C["client / reviewer"] -- "create, approve, reject, cancel, status" --> API["FastAPI control plane"]
    API -- "jobs, idempotency keys, events, admissions" --> PG[("Postgres: harness DB")]
    API -- "start workflow, signals, updates" --> T["Temporal Server"]
    T --- TDB[("Postgres: Temporal event histories")]
    T -- "workflow and activity tasks" --> W["worker: workflow + activities"]
    W -- "agent_decide, draft_report" --> LLM["LLM: simulator or Groq"]
    W -- "fetch_sds, extract" --> SDS["SDS store: synthetic or real"]
    W -- "state mirror, step results, calls, slot requests" --> PG
    W -- "publish + Idempotency-Key" --> R["mock safety registry"]
    R --- RDB[("Postgres: registry DB, UNIQUE key")]
    S["slot scheduler"] -- "grant slots under both caps, reclaim leases" --> PG
    S -- "signal slot_granted" --> T
```

A job runs `fetch_sds → extract → agent_decide`. The agent then chooses `fetch_more`, `request_approval` or
`finish`. After `finish`, the workflow runs `draft_report`, waits for approval if it is needed, and runs `publish`.
The loop is bounded by 5 decisions and 20,000 tokens per job by default, and the agent can fetch only the chemicals
named in the request.

### State machine

```mermaid
stateDiagram-v2
    [*] --> QUEUED: POST /jobs
    QUEUED --> RUNNING: first slot granted
    QUEUED --> CANCELLED: cancel
    QUEUED --> TIMED_OUT: deadline
    RUNNING --> WAITING_EVENT: approval needed
    WAITING_EVENT --> RUNNING: approve
    WAITING_EVENT --> FAILED: reject
    WAITING_EVENT --> CANCELLED: cancel
    WAITING_EVENT --> TIMED_OUT: deadline
    RUNNING --> SUCCEEDED: published
    RUNNING --> FAILED: step failed, scope or budget exceeded
    RUNNING --> CANCELLED: cancel before publish
    RUNNING --> TIMED_OUT: deadline before publish
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
    TIMED_OUT --> [*]
```

`SUCCEEDED`, `FAILED`, `CANCELLED` and `TIMED_OUT` are terminal. Three layers protect them: the workflow never leaves
a terminal state, every status write in SQL excludes terminal rows, and a database trigger blocks and logs any other
attempt. Every change is a row in `transitions`, with its cause and the event that caused it.

### Event format and processing rules

An event is `POST /jobs/{job_id}/events` with this body:

```json
{"event_id": "<uuid chosen by the sender>", "type": "approve | reject | note", "payload": {"approval_id": "<job_id>:approval:1"}}
```

Cancellation is `POST /jobs/{job_id}/cancel` with `{"event_id": "<uuid>", "reason": "<optional>"}`.

| Rule | Behaviour |
|---|---|
| `event_id` is required | without it, HTTP 400 and nothing is stored |
| Correlation | approve and reject must carry the pending `approval_id`; a stale one gets 409 `stale_approval_id` |
| Duplicate `event_id` | HTTP 200 with `duplicate: true` and the original outcome; no second transition |
| Event in the wrong state | 409 `wrong_state`; the state does not change |
| Event after a terminal state, or after publishing has started | stored as `late`, answered with 409; the state does not change |
| Event stored but not delivered (API crash) | delivered by the next request with the same `event_id` |

Deduplication happens twice: `events.event_id` is UNIQUE in Postgres, and the workflow keeps the set of processed
ids, which survives replay. Approve and reject are Temporal Updates with a validator, so the sender gets the result
immediately. Cancel is a Temporal Signal.

**Delivery settings.** Activities are delivered at least once. Each has at most 4 attempts, with delays of 1, 2 and
4 s, a heartbeat every 1 s and a heartbeat timeout of 5 s. Simulated LLM steps time out after 30 s, real ones after
120 s, and tools and publishing after 15 s. Errors classed as permanent, such as an unknown chemical or a 4xx
answer from the registry, are not retried.

## 4. Part 1: surviving a restart

### 4.1 Simulated LLM

Each scenario ran 10 times with 3 chemicals per job, seed 42, an LLM delay of about 1 s and a tool delay of 0.2 s.
In the crash scenarios, the worker process exits abruptly and the script starts a new one at once. Nobody edits job
state. These results predate the Part 3 scheduler; section 6.7 reports the rerun with it.

| Scenario | Observed behaviour | Verified |
|---|---|---|
| Baseline | succeeded, every call at attempt 1 | 10/10 |
| S1: worker killed between two steps | resumed; no completed step ran again | 10/10 |
| S2: worker killed during the LLM call | the draft attempt was lost, and the retry succeeded on the new worker | 10/10 |
| S3: publication done, acknowledgement lost twice | 3 requests per job: 1 created, 2 replayed; 1 publication | 10/10 |
| S4: transient error on every attempt | `FAILED` after exactly 4 attempts, with a readable reason; nothing published | 10/10 |

Source: `results/part1/summary.md` (Verification).

**Recovery latency (s)**

| Interval | S1 p50 | S1 p95 | S2 p50 | S2 p95 |
|---|---|---|---|---|
| New worker ready → first activity | 0.99 | 2.01 | 1.91 | 2.62 |
| New worker ready → first LLM or tool step | 11.74 | 12.33 | 1.92 | 2.63 |
| Crash → new worker ready (downtime) | 5.01 | 8.19 | 4.18 | 4.86 |
| Crash → first activity on the new worker | 6.01 | 8.32 | 6.15 | 6.29 |
| Longest idle gap after the restart | 10.14 | 10.80 | 10.25 | 10.39 |

Source: `results/part1/summary.md` (Recovery latency), n = 10 per scenario. With n = 10, p95 is close to the maximum.

Two Temporal timers dominate recovery. A dead worker is detected when its heartbeat has been missing for 5 s. In
addition, the job's next workflow task is still offered to the dead worker's private ("sticky") queue for 10 s, which
explains the idle gap of about 10 s.

**Completion time, repeated work and side effects**

| Scenario | Completion p50 (s) | p95 (s) | Δ p50 (s) | Repeated LLM calls | Repeated tool calls | Repeated publish calls | Extra tokens per job | Duplicate publications |
|---|---|---|---|---|---|---|---|---|
| Baseline | 10.44 | 12.01 | – | 0 | 0 | 0 | 0 | **0** |
| S1 | 27.02 | 36.05 | +16.58 | 0 | 0 | 0 | 0 | **0** |
| S2 | 26.53 | 27.27 | +16.09 | 10 | 0 | 0 | 616 (42%) | **0** |
| S3 | 12.98 | 13.10 | +2.54 | 0 | 0 | 20 | 0 | **0** |
| S4 (time to `FAILED`) | 19.77 | 20.13 | +9.33 | 30 | 0 | 0 | 1848 (127%) | **0** |

Source: `results/part1/summary.md` (Job completion time, Calls per job, Logical publications, Extra tokens). Repeated
calls are totals over 10 jobs. Extra tokens are an upper-bound estimate, relative to the 1,451 tokens of a baseline
job. We report tokens rather than money because no price was configured.

In S4, the measured p50 delays between attempts were 1.10, 2.09 and 4.09 s, against a policy of 1, 2 and 4 s.

### 4.2 Sticky timeout: 10 s or 2 s

| Scenario | Sticky timeout | Completion p50 (s) | p95 (s) | Longest idle gap p50 (s) | History replays per job |
|---|---|---|---|---|---|
| S1 | 10 s (default) | 27.02 | 36.05 | 10.14 | 1 |
| S1 | 2 s | 19.67 | 23.16 | 2.09 | 1 |
| S2 | 10 s (default) | 26.53 | 27.27 | 10.25 | 1 |
| S2 | 2 s | 20.67 | 24.77 | 2.11 | 1 |

Source: `results/part1/summary.md` (Sticky timeout), n = 10 per row.

A 2 s timeout saves about 6–7 s per crashed job. We kept 10 s as the default because the timeout also applies to
live workers: a busy worker that misses it hands the task to another worker, which must replay the whole history. We
did not measure that cost under load.

### 4.3 Real LLM

These runs are separate from the simulated ones: 5 jobs, one run each, with `openai/gpt-oss-20b` on Groq and real SDS
data. They show that the harness works with a real model. They are too few for statistics.

| Job | Chemicals | Status | Completion (s) | LLM calls | Tokens | Agent decisions | Publications |
|---|---|---|---|---|---|---|---|
| r1a | ethanol | SUCCEEDED | 4.89 | 2 | 1,041 | finish | 1 |
| r1b | formaldehyde | SUCCEEDED | 6.74 | 2 | 1,265 | finish | 1 |
| r1c | acetone, isopropanol, ethyl acetate | SUCCEEDED | 9.12 | 4 | 3,270 | fetch_more ×2, finish | 1 |
| r2 | ethanol; worker crashed during the draft | SUCCEEDED | 24.19 | 3 | 1,643 | finish | 1 |
| r3 | chloroform (scope probe) | SUCCEEDED | 6.08 | 2 | 1,176 | finish | 1 |

Source: `results/part1_real/summary.md` (Jobs). Reports and traces are in `results/part1_real/jobs/`.

* **Recovery (r2):** the crash cost 1 extra LLM call, 610 extra tokens and 19.30 s compared with r1a. The provider had
  already done the work, but Temporal never received the result, so the model was called again. The second draft had
  a different length (301 output tokens instead of 309). Only the second one was recorded and published.
* **Agent output:** there were no invalid JSON replies in 13 requests and no scope violations. The probe r3 did not
  provoke an out-of-scope fetch, so only the simulator tests exercise the scope rule.
* **Quality:** the harness does not check the report text automatically.
* **Approval:** the committed `results/part1_real/` predate the Part 2 approval gate, so formaldehyde and chloroform were
  published without approval. The runner was later updated to approve automatically, and we checked that with one real
  formaldehyde job.

### 4.4 What is guaranteed

* **Completed steps are not run again**, because their results are in the Temporal history.
* **A step interrupted by a crash runs again.** The outcome of the interrupted LLM or tool call is unknown. This is
  safe because those steps have no external side effect. The cost is time and tokens.
* **Publication is logically exactly-once only within the registry.** Every attempt sends the same key,
  `<job_id>:report:v1`, and the registry stores it under a UNIQUE constraint. The physical request may be sent
  several times, as S3 shows.

## 5. Part 2: event-driven lifecycle

### 5.1 Experiments

The runs use a simulated LLM and drive jobs only through the HTTP API.

| Experiment | What happens | Result | Verified |
|---|---|---|---|
| E1 | approval arrives on time | 20 SUCCEEDED, one publication each | 20/20 |
| E1b | high-hazard chemical, and the agent says `finish` without asking | the workflow forces the approval; nothing is published before it | 6/6 |
| E2 | no approval, deadline after 20 s | 5 TIMED_OUT, no activity while waiting, no publication | 5/5 |
| E3 | the same approval sent 3 times, in sequence or at once | one transition and one publication per job; 20 duplicates answered with the original outcome | 10/10 |
| E4 | approve and reject after cancel or timeout | 409 `late`; states and transitions unchanged | 10/10 |
| E5 | step completion, approval and cancel fired together (6 orders × 4 gaps) | 45 CANCELLED, 5 SUCCEEDED; every outcome follows the rule | 50/50 |
| E5b | approval and cancel forced into the same workflow task | cancel wins every time | 10/10 |
| E6 | worker killed with `kill -9` while waiting, then restarted | same approval id and deadline; approval accepted | 5/5 |

Source: `results/part2/summary.md` (Overview, Experiments).

### 5.2 Metrics

**Event received → transition committed, with a worker running (s)**

| Experiments | Event | p50 | p95 | Max | n |
|---|---|---|---|---|---|
| E1, E1b, E2–E5 | approve | 0.292 | 1.725 | 3.684 | 41 |
| E1, E1b, E2–E5 | cancel | 0.516 | 1.436 | 2.611 | 50 |

**The same latency when the worker was killed first (s).** These measure restart and recovery, not event handling.

| Experiment | Event | p50 | p95 | Max | n | Dominated by |
|---|---|---|---|---|---|---|
| E5b | cancel | 6.442 | 14.472 | 16.715 | 10 | worker restart |
| E6 | approve | 10.428 | 10.479 | 10.480 | 5 | the 10 s sticky-queue stall |

Source for both: `results/part2/summary.md` (Event receipt → committed transition).

| Other metrics | Value |
|---|---|
| Cancel → running step actually stopped (n = 12) | p50 0.821 s, p95 0.890 s, max 0.910 s |
| Duplicate deliveries handled | 20, on 10 distinct events |
| Late events handled | 62 (47 approve, 5 cancel, 10 reject) |
| Events rejected for the wrong state | 18 |
| Invalid transitions blocked by the database trigger | 0 |
| Changes to a terminal state | 0 |

Source: `results/part2/summary.md` (Counters, Cancel → processing stopped).

### 5.3 Race rule

Events apply in the order of the workflow history. The first committed transition wins, and terminal states are final.
If several things arrive in the same workflow task, the precedence is:

**cancel > deadline > reject > approve > step completion**

Once `publish` has been scheduled, a cancel or an expired deadline is late and the job completes.

E5 checks each outcome against that run's Temporal history. The 45/5 split follows from the rule: every run sends a
cancel, and a job succeeds only if `publish` was scheduled first. In E5, approve and cancel never landed in the same
workflow task, so E5b forces that case. There the validator saw the pending cancel and rejected the approval as `late`.

### 5.4 Cancellation boundaries and the commit point

| Job state when cancelled | Effect |
|---|---|
| QUEUED or WAITING_EVENT | becomes CANCELLED at once; no further step starts |
| RUNNING, before `publish` | no new step starts; the running step is told to stop at its next heartbeat, and the workflow waits up to 10 s for it |
| RUNNING, after `publish` is scheduled | the cancel is late; the job finishes as SUCCEEDED |
| Terminal | 409 `late`; nothing changes |

A result that arrives after a cancel is discarded and logged. `publish` is the commit point because it is the only
step with an external effect. Everything before it only reads documents or writes private job data, so nothing needs
compensation. A provider may still finish and bill an LLM request that we stopped waiting for.

## 6. Part 3: backpressure and fair scheduling

### 6.1 Design

* **Slots:** every LLM or tool step needs an execution slot. There are 4 in total, and a separate cap limits how many
  one tenant can hold. Slots are rows in Postgres, granted under a lock and freed after each step.
* **Waiting holds no slot:** a job waiting for a slot or for approval is parked in the workflow, with no activity
  running. Cancel and deadline still apply.
* **Dead workers:** a slot has a 30 s lease, extended by the step's heartbeat, so a slot is never lost for good.
* **Admission control:** at most 30 unfinished jobs in total and 20 per tenant in these runs. Beyond that,
  `POST /jobs` returns 429 with `Retry-After`, and the decision is recorded.
* **FIFO:** one shared queue in request order, skipping tenants that are at their cap.
* **Fair:** the next slot goes to the queued tenant with the least weighted use so far (stride scheduling). Within a
  tenant, priority rises with waiting time, so nothing starves.

### 6.2 Load experiment

| Parameter | Value |
|---|---|
| Cells | FIFO or fair × per-tenant cap of 2 or none (a cap of 4, equal to the global cap) |
| Runs | 3 seeds (11, 22, 33) per cell, 12 runs, one after another |
| Tenants | A submits 4× as many jobs as B and as C; equal weights |
| Job classes | 75% short (steps of about 1 s), 25% long (about 10 s); 4 slot steps per job, 5 with approval |
| Approval | 10% of jobs, approved after 15 s |
| Deadlines | short 150 s, long 300 s, including queue time |
| Capacity C | 0.262 jobs/s, from a calibration run |
| Phases | steady 0.6 C for 800 s, burst 2 C for 60 s, recovery 0.3 C for 270 s |

Source: `results/part3_final/cap/summary.md` (Setup).

All four cells received the byte-identical job stream for each seed, checked by SHA-256. Each cell got 572 jobs over
the 3 seeds: 394 from A, 96 from B and 82 from C. In every run, the caps held, no job waiting for approval held a slot,
and no slot was left over.

### 6.3 Results: policy × per-tenant cap

A job's wait is the sum of its waits for slots. The table pools succeeded jobs over 3 seeds; n is in parentheses.

| Metric | FIFO · cap 2 | fair · cap 2 | FIFO · no cap | fair · no cap |
|---|---|---|---|---|
| p95 wait A·short (s) | 116.9 (258) | 124.9 (253) | 75.9 (284) | 71.3 (275) |
| p95 wait A·long (s) | 177.7 (95) | 157.8 (90) | 93.0 (98) | 129.1 (98) |
| p95 wait B·short (s) | 70.8 (66) | 33.2 (65) | 77.3 (67) | 56.3 (68) |
| p95 wait B·long (s) | 68.4 (28) | 56.3 (28) | 109.8 (27) | 60.7 (28) |
| p95 wait C·short (s) | 49.7 (53) | 28.7 (55) | 60.0 (54) | 18.3 (54) |
| p95 wait C·long (s) | 74.4 (24) | 34.6 (23) | 109.3 (24) | 25.8 (24) |
| Longest job wait A / B / C (s) | 191.3 / 83.8 / 85.4 | 172.4 / 64.9 / 63.2 | 127.2 / 124.7 / 123.3 | 140.5 / 85.0 / 31.0 |
| Longest single-step wait A / B / C (s) | 62.4 / 31.6 / 25.2 | 83.8 / 27.3 / 22.8 | 38.2 / 38.0 / 36.5 | 67.6 / 27.7 / 16.1 |
| Throughput steady / burst / recovery (jobs/s) | 0.149 / 0.205 / 0.158 | 0.147 / 0.200 / 0.152 | 0.162 / 0.172 / 0.164 | 0.162 / 0.183 / 0.153 |
| Succeeded jobs (of 572) | 524 | 514 | 554 | 547 |
| Idle slots while work was queued | 68% | 73% | 4% | 5% |
| Rejected with 429, total (A / B / C) | 39 (32 / 2 / 5) | 43 (36 / 3 / 4) | 17 (12 / 1 / 4) | 17 (13 / 0 / 4) |
| Missed deadlines (A / B / C) | 9 (9 / 0 / 0) | 15 (15 / 0 / 0) | 1 (0 / 1 / 0) | 8 (8 / 0 / 0) |
| Share of slot time under contention (A / B / C) | 60 / 21 / 19% | 57 / 22 / 20% | 60 / 20 / 21% | 59 / 21 / 20% |
| Burst backlog cleared after (s, per seed) | 211, 85, 98 | 171, 101, 132 | 116, 50, 132 | 124, 46, 135 |

Source: `results/part3_final/ablation.md`.

**p50 wait per job (s).** Most jobs of the light tenants hardly wait, so their medians are far below their p95.

| Group | FIFO · cap 2 | fair · cap 2 | FIFO · no cap | fair · no cap |
|---|---|---|---|---|
| A·short | 33.7 | 38.6 | 0.8 | 0.6 |
| A·long | 45.5 | 46.7 | 3.3 | 2.9 |
| B·short | 0.2 | 0.2 | 2.2 | 1.6 |
| B·long | 0.2 | 0.2 | 8.6 | 2.1 |
| C·short | 0.2 | 0.1 | 0.1 | 0.0 |
| C·long | 6.5 | 0.9 | 5.0 | 2.6 |

Source: `results/part3_final/cap/summary.md` and `results/part3_final/nocap/summary.md` (Waiting time by tenant and
class).

**p95 wait by the phase in which the job arrived (s).** † marks groups with fewer than 20 completed jobs. Their p95 is
close to the maximum and only indicative.

| arrived in | group | FIFO · cap 2 | fair · cap 2 | FIFO · no cap | fair · no cap |
|---|---|---|---|---|---|
| steady | A·short | 118.0 (206) | 125.6 (199) | 27.2 (210) | 33.4 (210) |
| steady | A·long | 109.4 (76) | 122.0 (77) | 22.1 (77) | 24.8 (77) |
| steady | B·short | 25.8 (44) | 20.9 (44) | 28.1 (44) | 18.2 (44) |
| steady | B·long | 12.0 (21) | 11.6 (21) | 25.4 (21) | 10.7 (21) |
| steady | C·short | 27.0 (36) | 18.9 (36) | 14.7 (36) | 11.9 (36) |
| steady | C·long | 12.8 (16)† | 6.1 (16)† | 15.2 (16)† | 6.3 (16)† |
| burst | A·short | 107.5 (24) | 121.2 (23) | 125.4 (45) | 123.0 (36) |
| burst | A·long | 189.8 (14)† | 170.6 (9)† | 111.1 (16)† | 134.6 (16)† |
| burst | B·short | 78.7 (17)† | 52.5 (16)† | 110.3 (18)† | 83.3 (19)† |
| burst | B·long | 80.9 (5)† | 57.8 (5)† | 113.3 (5)† | 66.0 (5)† |
| burst | C·short | 70.9 (9)† | 57.7 (11)† | 104.1 (10)† | 30.0 (10)† |
| burst | C·long | 83.5 (6)† | 45.0 (5)† | 109.9 (6)† | 27.0 (6)† |
| recovery | A·short | 70.9 (28) | 117.7 (31) | 46.1 (29) | 92.9 (29) |
| recovery | A·long | 59.0 (5)† | 60.8 (4)† | 62.1 (5)† | 72.4 (5)† |
| recovery | B·short | 0.2 (5)† | 1.9 (5)† | 0.1 (5)† | 0.0 (5)† |
| recovery | B·long | 48.5 (2)† | 16.5 (2)† | 12.8 (1)† | 22.2 (2)† |
| recovery | C·short | 23.7 (8)† | 10.1 (8)† | 35.9 (8)† | 7.1 (8)† |
| recovery | C·long | 34.7 (2)† | 1.7 (2)† | 59.4 (2)† | 10.0 (2)† |

Source: the per-arrival-phase tables in `results/part3_final/cap/summary.md` and
`results/part3_final/nocap/summary.md`.

The pooled p95 values mix calm and overloaded periods, and this table separates them. For A·short, the cap already
costs a lot in the steady phase: 118.0 s with it and 27.2 s without it under FIFO. For B and C, the longest waits
come from the burst, where the groups are small.

**p95 wait per job: with the cap of 2 (first), without a per-tenant cap (second)**

![p95 wait per job by tenant and class, per-tenant cap 2](results/part3_final/cap/wait_p95.png)
![p95 wait per job by tenant and class, no per-tenant cap](results/part3_final/nocap/wait_p95.png)

**Queue length, active steps and age of the oldest request, with the cap of 2: FIFO (first), fair (second)**

![FIFO with the per-tenant cap of 2](results/part3_final/cap/timeline_fifo.png)
![Fair with the per-tenant cap of 2](results/part3_final/cap/timeline_fair.png)

**The same without a per-tenant cap: FIFO (first), fair (second)**

![FIFO without a per-tenant cap](results/part3_final/nocap/timeline_fifo.png)
![Fair without a per-tenant cap](results/part3_final/nocap/timeline_fair.png)

**Share of slot time during burst and recovery, with the cap of 2**

![Share of slot time by tenant](results/part3_final/cap/share.png)

### 6.4 Trade-offs

**What the cap does.** It isolates the light tenants by leaving slots idle.

* Under FIFO, removing the cap raised B·long p95 from 68 to 110 s and C·long from 74 to 109 s. Short jobs changed
  less (71 to 77 s and 50 to 60 s).
* With the cap, slots stood idle for 68–73% of the time in which work was queued, against 4–5% without it. The heavy
  tenant waited longer, and rejections rose from 17 to 39–43.

**What the fair policy does.** It decides who waits, not how much work gets done.

* B and C had lower p95 waits in every group and under both cap settings. The largest change was C·long without the
  cap, from 109 to 26 s.
* A paid for it with more missed deadlines: 9 → 15 with the cap and 1 → 8 without (8 of A's, against 1 of B's under
  FIFO). A·long also waited longer without the cap (93 → 129 s).
* Throughput was the same within the spread between seeds. The shares of slot time barely moved, because B and C
  never asked for the full third that their weights allow.

**Recommendation.** For this workload, we would run the fair policy without a hard per-tenant cap. It protects the
light tenants without idle slots. The cost is a longer p95 wait for B·short than with the cap (56 s instead of 33 s).
A cap makes sense when one tenant must never occupy the whole pool. Under FIFO, the cap is the only protection the
light tenants have.

**How far to trust this.** Every pooled group has at least 23 jobs, but there are only 3 seeds. Missed deadlines and
rejections are small counts, so their ranking between cells is the least stable result. The worker was not the
bottleneck: a granted slot was used after 0.17–0.18 s (p50), and free slots coincided with eligible work in only 3–5%
of the queued time (`results/part3_final/cap/summary.md`, `results/part3_final/nocap/summary.md`).

### 6.5 Short jobs and step boundaries

A running step is never interrupted, so a short job can wait behind long steps. The bound depends on the tenant's own
queue:

* **The first queued request** of a light tenant below its share waits at most about one step, until the next slot is
  freed. That is up to about 10.3 s for a long step, plus scheduling delay.
* **Its later requests** also wait behind the tenant's own earlier ones and for its turn in the rotation. In the final
  runs, the longest single-step waits under fair were 16–28 s for B and C.
* **A job waits at up to four or five boundaries,** once per step, so these waits add up. That is why waits per job are
  longer than waits per step.

Reserving a slot for short jobs, or splitting long steps, would shorten these waits. Interrupting a running LLM call
would mean paying for it twice.

Source: `results/part3_final/analysis.md` (The limit of step-boundary scheduling for short jobs).

### 6.6 Overload

Overload is bounded in three places. Admission control limits accepted jobs and answers the rest with 429. Deadlines
end jobs that wait too long and withdraw their slot requests. The caps limit how many steps run at once.

We measured a 60 s burst at twice the capacity, not a permanent overload. The backlog cleared 46–211 s after the burst
in every run. In a sustained overload, by design, the number of accepted jobs would stay at its limit, throughput
would stay at about the slot capacity, and the excess would be rejected or miss its deadline. The pool-wide limit does
not distinguish between tenants: once it is reached, light tenants are rejected too (4–7 jobs from B and C per cell).

Source: `results/part3_final/ablation.md` and `results/part3_final/analysis.md` (Sustained overload).

### 6.7 Pilot and regression

**Pilot vs final.** A shorter pilot (a 75 s steady phase) had only 3–12 jobs in its smallest groups, so we repeated the
experiment with a longer steady phase and identical streams. The structural conclusions held: the caps are respected,
the cap leaves slots idle, fair helps the light tenants, and throughput does not depend on the policy. Several others
flipped. In the pilot, FIFO without the cap had the most missed deadlines; in the final run, it had the fewest. The
pilot also suggested that light tenants wait at most about 10 s per step, and the final run showed up to 28 s. We use
only the final numbers. All 15 conclusions, with a verdict for each, are in the table "Pilot conclusions: which held
and which flipped" in [results/part3_final/analysis.md](results/part3_final/analysis.md).

**Regression.** With the scheduler in front of every step, all Part 1 and Part 2 checks still pass: 50/50 and 116/116,
with no duplicate publications. Jobs take about 3 s longer (baseline p50 10.4 → 13.7 s) because every step now requests
and releases a slot. Recovery did not change (S1 crash → first activity p50 6.01 → 5.99 s). Source:
`results/part3_final/cap/summary.md` (Regression) and `results/regression/notes.md`.

## 7. Guarantees

| Guarantee | Provided by infrastructure | Provided by our code | Evidence |
|---|---|---|---|
| Job state survives a worker crash | Temporal event history and replay | deterministic workflow code | S1, S2, E6 |
| A completed step is not run again | Temporal stores its result | step boundaries; idempotent copies in Postgres | S1: 0 repeated calls |
| An interrupted step resumes | Temporal heartbeat timeout and retries | heartbeats; steps without external effects | S2: 10/10 |
| Retries are bounded | Temporal retry policy | error classes, limits, readable failure reason | S4; `test_always_transient_fails_after_exactly_max_attempts` |
| **Exactly one logical publication per successful job, only within the registry** | Postgres UNIQUE constraint in the registry | the same idempotency key on every attempt; the registry returns the original result | S3: 30 requests, 10 publications; `test_dropped_publish_ack_creates_exactly_one_publication` |
| One job per tenant and idempotency key | Postgres primary key and transaction; unique workflow id in Temporal | request hash; the client's retry starts a job left unstarted | `test_concurrent_duplicate_creates_one_job` |
| A repeated event has no second effect | Postgres UNIQUE; Temporal update id | processed ids in the workflow; original outcome returned | E3; `test_duplicate_event_one_transition_one_publication` |
| Terminal states never change | Postgres trigger mechanism | state machine, guarded writes, the trigger itself | E4, E5: 0 changes; `test_trigger_rejects_updates_of_terminal_jobs` |
| Deadlines include queueing and waiting, and survive restarts | Temporal durable timers | absolute deadline raced against every wait and step | E2, E6; `test_deadline_counts_queue_time` |
| Races have a defined outcome | Temporal orders the history | precedence rule and commit point | E5 50/50, E5b 10/10 |
| Nothing is published after an accepted cancel | Temporal delivers the cancellation | commit point; late results discarded | E5; `test_cancel_while_running_stops_the_inflight_step` |
| High-hazard reports need approval | – | rule in the workflow that the agent cannot skip | E1b 6/6 |
| Concurrent steps never exceed the caps | Postgres transactions and advisory locks | slot scheduler | 12 load runs; `test_global_and_tenant_caps_are_never_exceeded` |
| Waiting for approval holds no slot | Temporal parks the workflow | slot released after each step | 12 load runs; `test_waiting_for_approval_holds_no_slot` |
| A dead worker's slot is recovered | – | leases and reclaim | `test_lease_reclaimed_after_worker_dies_and_no_slot_is_lost` (did not occur in the load runs) |
| Accepted work is bounded | Postgres advisory lock | admission control with 429 | 17–43 rejections per cell; `test_admission_control_returns_429_with_retry_after` |
| No tenant starves under the fair policy | – | stride scheduling and aging | `test_fair_does_not_starve_a_light_tenant_behind_a_heavy_one`, `test_aging_lifts_an_old_low_priority_request` |

Not guaranteed: a single physical LLM call, a single physical publish request, or a correct report text.

## 8. Answers to the required questions

### Where is job state stored?

The authoritative state is the Temporal event history of the job's workflow, whose id is the job id. It holds the
completed steps and their results, timers and received events, and Temporal stores it in its own Postgres databases.

The `harness` database holds a copy for queries: `jobs`, `transitions`, `step_results` and `calls`. The workflow writes
it through idempotent activities. Some state exists only there: idempotency keys, the event log, slot requests and
admission decisions. In E6, the approval id and deadline survived a `kill -9` in 5 of 5 runs
(`results/part2/summary.md`).

### What happens if a failure occurs between a state update and publication of the next event?

Inside a job there is no such gap. Temporal records a step's result durably and only then runs the workflow code that
schedules the next step. If the worker dies in between, a new worker replays the history and continues from there (S1,
10 of 10 runs, `results/part1/summary.md`). If it dies after writing to our database but before Temporal has recorded
the activity, the activity runs again and writes the same row under the same key.

The gaps between our database and Temporal are closed by repeating the action. If the API crashes after storing a job
but before starting its workflow, the client's retry with the same key starts it. A stored but undelivered event is
delivered by the next request with the same `event_id` (`test_recorded_but_undelivered_event_is_redelivered`). A slot
grant whose signal failed is signalled again on the scheduler's next pass. The first two repairs need the client to
retry, because no background process looks for such jobs or events.

### Which operations may be repeated, and how do you limit the consequences of retries?

Any activity may run more than once, and any event may be delivered more than once. A repeated LLM or tool call costs
time and tokens but changes nothing outside the job: an estimated 616 tokens per job in S2, and 610 measured with the
real model. A repeated publication request returns the original publication (S3: 20 repeated requests, 0 duplicates).
Repeated database writes hit the same key, and repeated events return the original answer (E3).

Retries are bounded by 4 attempts with growing delays, by the decision and token budgets, and by the deadline.
Permanent errors are not retried. Sources: `results/part1/summary.md`, `results/part1_real/summary.md` and
`results/part2/summary.md`.

### How do you resolve races between cancellation, deadline expiry, and completion?

The first transition committed in the workflow history wins, and terminal states are final. When several arrive in the
same workflow task, the order is cancel > deadline > reject > approve > step completion. `publish` is the commit point:
once it is scheduled, a cancel or deadline is late and the job completes.

All 50 races in E5 and all 10 forced same-task cases in E5b followed the rule, with no terminal state changed
(`results/part2/summary.md`). E5 and E5b do not include the deadline. Its precedence is covered by the unit test
`test_race_precedence_rule`, and deadline expiry itself by E2.

### What ensures fairness, and what happens during sustained overload?

The fair policy gives each free slot to the queued tenant with the least weighted use so far, so a large backlog from
one tenant cannot push the others back indefinitely. Aging does the same for low-priority jobs within a tenant. The
optional per-tenant cap adds a hard limit. With the fair policy, p95 waits for C·long jobs fell from 74 to 35 s with
the cap and from 109 to 26 s without it (`results/part3_final/ablation.md`).

Under overload, admission control rejects new jobs with 429 once the limits are reached, and accepted jobs that wait
too long end as TIMED_OUT. The queue therefore stays bounded while the slots stay in use. We tested this with a 60 s
burst at twice the capacity, not with a permanent overload (section 6.6).

### Which guarantees come from your chosen infrastructure, and which do you implement in application code?

Temporal provides durable state, replay, at-least-once activities with retries and timeouts, durable timers, ordered
event delivery and unique workflow ids. Postgres provides transactions, unique constraints, locks and triggers.

Our code provides everything specific to the agent and to the workload: the state machine, the approval rule, the race
rule and commit point, event and request deduplication, the registry's use of its unique key, the budgets and scope
rule, the scheduler with its caps and leases, and admission control. Section 7 lists each guarantee with its evidence.

## 9. Limitations and future work

**Limitations**

* **Scale:** everything ran on one 4-CPU laptop with one worker and one scheduler. We did not test several workers,
  or failures of Postgres or Temporal.
* **Recovery time:** a crashed job waits about 10 s for the sticky queue unless the timeout is lowered.
* **Real model:** 5 jobs with one model. Report quality is not checked automatically.
* **Approval:** no reminders or escalation, and one approval per job.
* **Scheduling:** no preemption, and the per-tenant cap leaves slots idle. The fair policy's usage counters are in
  memory, so a scheduler restart forgets them.
* **Admission control** rejects jobs instead of deferring them, and its pool-wide limit is not fair between tenants.
* **Not measured:** sustained overload, a per-tenant cap of 3, and priorities under load.

**Future work on the harness**

* Reserve slots for short jobs, or split long steps, to shorten their waits.
* Make the pool-wide admission limit fair between tenants, and store the fairness counters in Postgres.
* Add approval reminders and escalation.
* Add a background process that starts jobs and delivers events left behind by an API crash.

**ML improvements deferred from the previous course project**

The previous project (ML in Industry) was a question-answering assistant over the same kind of documents. Its reviewers
suggested these improvements at the defense:

* **Multi-citation gold labels,** because some answers are supported by several SDS sections.
* **More SDS vendors,** because all current documents come from one vendor.
* **A learned classifier instead of regexes** for detecting prompt injection and harmful intent.
* **Hybrid retrieval inside a section,** combining keyword and semantic search.
* **A stricter scope rule for the agent.** This is partly implemented here: since Part 1, the workflow checks every
  proposed `fetch_more` call with a deterministic rule and blocks chemicals that are not in the request.
* **A bigger attack set, labelled by two annotators.**

The other items were out of scope, because this assignment grades the harness and not the quality of the LLM output.

## 10. Reproduction

Prerequisites: Docker with Compose v2, [uv](https://docs.astral.sh/uv/), GNU make and bash (Git Bash on Windows). Only
`make part1-real` needs an API key: copy `.env.example` to `.env` and set `GROQ_API_KEY`.

```bash
make up       # start the infrastructure and wait until it is healthy
make smoke    # the test suite plus one short run of each part
```

| Command | Runtime | Regenerates |
|---|---|---|
| `make up` | about 1 min once the images are downloaded | – |
| `make test` | 1.5–2 min | – (86 automated checks) |
| `make smoke` | about 5 min, including `make test` | `results/smoke/` (not in git); only PASS or FAIL matters |
| `make part1` | about 20 min | `results/part1/` (section 4.1) |
| `make part1-sticky` | about 10 min | the 2 s rows in `results/part1/` (section 4.2) |
| `make part1-real` | about 3 min | `results/part1_real/` (section 4.3); about 15 LLM requests |
| `make part2` | about 10 min | `results/part2/` (section 5) |
| `make part3 FORCE=1` | about 4 h | `results/part3_final/` (sections 6.2–6.6) |
| `make part3-pilot FORCE=1` | about 35 min | `results/part3_pilot/`, including the capacity calibration |
| `make part3-nocap-pilot FORCE=1` | about 35 min | `results/part3_nocap_pilot/` |
| `make regression` | about 31 min | `results/regression/` (section 6.7) |

* **What `make smoke` runs:** the test suite, S2 and S3 from Part 1, E3 and E5 from Part 2, and one short load run with
  the fair policy. Its run counts are too small for statistics.
* **Overwriting:** the Part 1, Part 2 and regression commands replace the committed files. The Part 3 commands refuse
  to run when results exist, unless you pass `FORCE=1`. `make part3 RESUME=1` continues an interrupted run.
* **Interpretation text:** `results/part3_final/analysis.md` is written by hand, and `FORCE=1` deletes it with the old
  results. `git checkout -- results/part3_final/analysis.md` restores it.
* **Single scenarios:** each has its own script. Examples are `RUNS=3 bash scripts/part1/crash_during_call.sh` for a
  failure and `bash scripts/part2/e3_duplicate_approve.sh` for duplicate events.
* **Raw data:** each results folder contains CSV files with every run, call, event and slot, plus the process logs.
