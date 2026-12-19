# Part 2 results: event-driven lifecycle

Generated 2026-12-19T17:26:38+00:00 by `scripts/part2/metrics.py` from the raw CSVs in `results/part2/` (written by `scripts/part2/runner.py`).

Setup: simulated LLM (0.3 s/call) and SDS store (0.05 s/call), one worker process, jobs created via `POST /jobs` with `require_approval=true` and driven only through the HTTP API (E6 also kills the worker with kill -9). Each experiment uses its own API process (port 8200), worker and task queue.

## Overview

| experiment | what | runs | verified | final states | parallel jobs |
|---|---|---|---|---|---|
| e1_approval_on_time | E1 approval arrives on time | 20 | 20/20 | SUCCEEDED 20 | 10 |
| e1b_forced_approval | E1b high-hazard job, agent says finish: approval forced | 6 | 6/6 | SUCCEEDED 6 | 10 |
| e2_no_approval_timeout | E2 no approval: TIMED_OUT at the deadline (ttl 20 s) | 5 | 5/5 | TIMED_OUT 5 | 10 |
| e3_duplicate_approve | E3 the same approve event sent 3 times | 10 | 10/10 | SUCCEEDED 10 | 10 |
| e4_late_approve | E4 approve after cancel / after timeout | 10 | 10/10 | CANCELLED 5, TIMED_OUT 5 | 10 |
| e5_race | E5 race: step completion + approve + cancel fired together | 50 | 50/50 | CANCELLED 45, SUCCEEDED 5 | 3 |
| e5b_same_task_precedence | E5b approve + cancel forced into the same workflow task | 10 | 10/10 | CANCELLED 10 | 1 |
| e6_restart_while_waiting | E6 kill -9 the worker while WAITING_EVENT, restart, approve | 5 | 5/5 | SUCCEEDED 5 | 1 |

## Metrics

### Event receipt -> committed transition (s)

`events.received_at` (row inserted by the API) to `events.applied_at` (set in the same DB transaction that inserts the `transitions` row the event caused). Only events that caused a transition. E6 and E5b are reported separately because no worker is running when their events arrive (by design). E6's approve includes the 10 s sticky-queue stall: the first task after a kill -9 is offered to the dead worker's queue. E5b's cancel waits for the worker restart.

| experiments | event type | p50 | p95 | max | n |
|---|---|---|---|---|---|
| normal (E1, E1b, E2-E5) | approve | 0.292 | 1.725 | 3.684 | 41 |
| normal (E1, E1b, E2-E5) | cancel | 0.516 | 1.436 | 2.611 | 50 |
| E5b (sent while no worker runs) | cancel | 6.442 | 14.472 | 16.715 | 10 |
| E6 (approve after kill -9) | approve | 10.428 | 10.479 | 10.480 | 5 |

### Counters

| metric | value | must be |
|---|---|---|
| approval_forced (workflow overrode the agent's `finish`; `transitions.cause = approval_forced`) | 6 of 83 approval waits (e1b_forced_approval 6) | = number of high-hazard jobs where the agent said finish |
| duplicate deliveries (sum of `events.delivery_count - 1`) | 20 (on 10 distinct event_ids) | any; each answered with the original outcome |
| late events (sent after the job was terminal or past the commit point) | 62 (approve 47, cancel 5, reject 10) | any |
| rejected events (validator) | 18 (wrong_state 18) | any |
| superseded (accepted by the validator, lost the race to cancel/deadline) | 0 | any |
| invalid transitions (`invalid_transitions` rows: trigger blocked an update of a terminal job) | 0 | 0 |
| terminal-state changes (transitions out of a terminal state + jobs with >1 terminal transition + E4 jobs whose transitions changed after late events) | 0 | 0 |
| jobs whose `jobs.status` differs from their last `transitions.to_status` | 0 | 0 |

### Cancel -> processing stopped (s)

E5 runs where the cancel reached an in-flight `draft_report` attempt: `events.received_at` of the cancel to `calls.ended_at` of the attempt (outcome `cancelled`). The heartbeat throttle is 1 s, so the cancel request reaches the activity at its next heartbeat.

| p50 | p95 | max | n |
|---|---|---|---|
| 0.821 | 0.890 | 0.910 | 12 |

Cancel -> CANCELLED committed (E1, E1b, E2-E5, from the latency table): p50 0.516 s, p95 1.436 s (n=50). This includes waiting for the in-flight activity to acknowledge the cancellation.

## Experiments

### E1 approval on time

Job reaches WAITING_EVENT; after 0.2–1.0 s of reviewer think time the approve is posted with the `approval_id` from `GET /jobs/{id}`.

| SUCCEEDED | approve accepted | one publication | approve HTTP RTT p50 / p95 (s) |
|---|---|---|---|
| 20 | 20 | 20 | 0.815 / 1.537 |

### E1b high-hazard job, agent says finish -> approval forced

Amendment check. Real SDS store, `require_approval=false`, agent scripted to `finish` at its first decision (`SIM_DECIDE_SCRIPT=finish`). Chemicals rotate over formaldehyde, chloroform and `Methylene chloride`+acetone (an alias of dichloromethane). The job must still enter WAITING_EVENT (cause `approval_forced`), publish nothing until approved, then succeed. The same rule is tested in `tests/test_lifecycle.py::test_high_hazard_finish_is_overridden_approval_forced`.

| chemicals | runs | agent decisions | approval_forced | wait cause | approval_reason | final | publications |
|---|---|---|---|---|---|---|---|
| Methylene chloride+acetone | 2 | finish | 2 | approval_forced | high hazard: dichloromethane (Carcinogenicity Category 1B) | SUCCEEDED | 2 |
| chloroform | 2 | finish | 2 | approval_forced | high hazard: chloroform (Carcinogenicity Category 2) | SUCCEEDED | 2 |
| formaldehyde | 2 | finish | 2 | approval_forced | high hazard: formaldehyde (Carcinogenicity Category 1A) | SUCCEEDED | 2 |

### E2 no approval -> TIMED_OUT

ttl 20 s; nobody approves. The deadline timer fires while the workflow waits.

| TIMED_OUT from WAITING_EVENT | activities while waiting | publications | transition `at` - deadline p50 / max (s) | recorded - deadline p50 / max (s) |
|---|---|---|---|---|
| 5 | 0 | 0 | 0.304 / 0.442 | 0.608 / 0.759 |

`at` is `workflow.now()` of the task that applied the timeout; `recorded` is the DB commit time.

### E3 the same approve sent 3 times

Same `event_id` three times, sequentially (odd runs) or concurrently with asyncio.gather (even runs).

| mode | runs | approve transitions (total) | publications (total) | responses flagged duplicate | delivery_count |
|---|---|---|---|---|---|
| sequential | 5 | 5 | 5 | 10 | 3 |
| concurrent | 5 | 5 | 5 | 10 | 3 |

Every response carries the original outcome (`accepted`); exactly one WAITING_EVENT -> RUNNING transition and one publication per job.

### E4 approve after cancel / after timeout

Even runs cancel the job in WAITING_EVENT; odd runs use ttl 30 s and let it time out while waiting. Then an approve and a reject with the (formerly valid) approval_id are posted.

| variant | runs | final state | late approve -> HTTP / outcome | late reject outcome | transitions changed | publications |
|---|---|---|---|---|---|---|
| after_cancel | 5 | CANCELLED | 409 / late | late | 0 | 0 |
| after_timeout | 5 | TIMED_OUT | 409 / late | late | 0 | 0 |

### E5 race: draft completion + approve + cancel

`draft_report` does its work and then is held (SIM_HOLD_STEP) until the runner inserts a release row, so its completion can be fired at a chosen instant. With the step held, the runner fires three actions with `asyncio.gather`: release (step completion), approve (with the approval_id the job *will* get: `{job_id}:approval:1`), and cancel. Run r uses ordering r mod 6 of the three actions and a gap of 0 / 0.3 / 1.0 / 2.0 s between them (plus 0–20 ms jitter), so the 24 combinations are each covered twice in 50 runs.

Expected outcome by the race rule (read from the Temporal history of each run): SUCCEEDED iff the `publish` activity (commit point) was scheduled before the cancel signal; otherwise CANCELLED.

**Why 45/5:** every run sends a cancel, and cancel wins unless `publish`, the commit point, has already started. Here that happened only when the step completed and the approve landed on WAITING_EVENT well before the cancel (release > approve > cancel @ 0.3 s; release > approve > cancel @ 1.0 s; release > approve > cancel @ 2.0 s).

| final state | approve | cancel | draft attempt | runs |
|---|---|---|---|---|
| CANCELLED | late | accepted | ok | 19 |
| CANCELLED | rejected | accepted | ok | 14 |
| CANCELLED | late | accepted | cancelled | 8 |
| SUCCEEDED | accepted | late | ok | 5 |
| CANCELLED | rejected | accepted | cancelled | 4 |

| gap (s) | SUCCEEDED | CANCELLED | other |
|---|---|---|---|
| 0.0 | 0 | 14 | 0 |
| 0.3 | 1 | 11 | 0 |
| 1.0 | 2 | 10 | 0 |
| 2.0 | 2 | 10 | 0 |

| fired order | SUCCEEDED | CANCELLED |
|---|---|---|
| approve > cancel > release | 0 | 8 |
| approve > release > cancel | 0 | 8 |
| cancel > approve > release | 0 | 8 |
| cancel > release > approve | 0 | 8 |
| release > approve > cancel | 5 | 4 |
| release > cancel > approve | 0 | 9 |

Rule checks (each run):

| check | passed |
|---|---|
| status_matches_rule | 50/50 |
| one_terminal_transition | 50/50 |
| no_transition_from_terminal | 50/50 |
| publications_match | 50/50 |
| draft_discarded_if_cancel_first | 50/50 |
| cancel_beats_approve_same_task | 50/50 |
| cancel_late_iff_succeeded | 50/50 |

Same workflow task held both the cancel and the draft result in 5 runs, and both the cancel and the approve in 0 runs.

### E5b approve + cancel in the same workflow task (forced)

Job in WAITING_EVENT; the worker is killed; the approve is posted first (an Update, started in the background: it cannot complete without a worker), then after 1 s the cancel (a Signal, written to history at once); then the worker is started. Both events are pending when the new worker takes its first workflow task. Same task is proven per run: the approval validator and the cancel handler log `workflow.info().get_current_history_length()`, and the values must be equal.

| final | runs | approve sent first | same workflow task | approve -> outcome | validator saw cancel pending | cancel | WAITING->RUNNING transitions | publications | cancel won |
|---|---|---|---|---|---|---|---|---|---|
| CANCELLED | 10 | 10 | 10 | 409 late 10 | 10 | accepted | 0 | 0 | 10/10 |

The SDK delivers the signal before the update inside one activation, so the validator already sees the pending cancel and rejects the approve as `late` (no history entry). Had it been accepted, the workflow would still resolve the pair with `cancel > approve` and answer `superseded` (unit test `test_race_precedence_rule`, workflow test `test_cancel_beats_approve_in_the_same_workflow_task`).

### E6 kill -9 while WAITING_EVENT, restart, approve

| run | final | approval_id unchanged | deadline unchanged | approve | approve RTT (s) | kill -> worker ready (s) | full replays on new worker | publications |
|---|---|---|---|---|---|---|---|---|
| 1 | SUCCEEDED | True | True | accepted | 10.4187 | 5.944 | 2 | 1 |
| 2 | SUCCEEDED | True | True | accepted | 10.7775 | 6.858 | 2 | 1 |
| 3 | SUCCEEDED | True | True | accepted | 10.8346 | 5.792 | 2 | 1 |
| 4 | SUCCEEDED | True | True | accepted | 10.6451 | 5.628 | 2 | 1 |
| 5 | SUCCEEDED | True | True | accepted | 10.7827 | 4.559 | 2 | 1 |

The approve RTT includes the sticky-queue timeout (10 s): the first workflow task after the kill is offered to the dead worker's sticky queue before it moves to the normal queue.

## How to reproduce

```
make down && make up
make part2        # E1, E1b, E2-E5, E5b, E6 + this summary
```

Raw data: `<exp>_jobs.csv` (one row per job), `<exp>_events.csv`, `<exp>_transitions.csv`, `<exp>_calls.csv`, `<exp>_invalid.csv`, `<exp>_meta.json`, logs in `logs/<exp>/`.
