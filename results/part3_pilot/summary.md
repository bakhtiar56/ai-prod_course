# Part 3 results: backpressure and fair scheduling

> **Pilot.** This is the first Part 3 run (3 seeds, steady phase 75 s, recovery cut when the queue drained), kept unchanged as the pilot; paths were updated when it was moved here. The final run (steady 800 s, fixed 270 s recovery, identical streams per seed in every cell, n ≥ 20 per tenant × class) is in `results/part3/` and `results/part3_nocap/`; its analysis compares with this pilot.

Generated 2026-12-20T16:56:03+00:00 by `scripts/part3/metrics.py` from `results/part3_pilot/runs.json` and `results/part3_pilot/runs/*.csv` (written by `scripts/part3/loadgen.py`).

## Setup

* Host: Windows-10-10.0.19045-SP0, 4 logical CPUs, Python 3.11.0; Temporal, Postgres and the mock registry in Docker; one API, one worker and one scheduler process per run, each run on its own task queue (pool).
* Slots: GLOBAL_MAX_ACTIVE_STEPS=4, TENANT_MAX_ACTIVE_STEPS=2, equal tenant weights, scheduler pass every 50 ms, lease 30 s. Admission: MAX_ACCEPTED_JOBS=30, TENANT_MAX_ACCEPTED=20 (429 + Retry-After 5 s; a rejected job is not resubmitted).
* Workload: tenants A:B:C = 4:1:1 by submission rate; classes short (each slot step ≈ 1 s) 75% / long (≈ 10 s) 25%; a job has 4 slot steps (fetch_sds, extract, agent_decide, draft_report; 5 with approval) plus publish, which needs no slot. 10% of jobs need approval, given 15 s after they start waiting. Deadlines: short 150 s, long 300 s after creation (queue time counts).
* Calibration (`calibration.json`): 16 jobs at once; mean slot hold short 1.373 s, long 10.268 s; slot utilization with a backlog 96%; capacity C = cap × utilization / slot-s per job = **0.262 jobs/s**.
* Phases (Poisson arrivals, seeded; the stream depends only on the seed, so every policy gets the same jobs in steady and burst; recovery stops once the queue has drained, so a run that drains sooner submits fewer of its low-rate jobs): steady 0.6 C for 75 s; burst 2 C for 60 s; recovery 0.3 C for 30–120 s (recovery ends when no slot request has been queued for 8 s). Seeds [11, 22, 33], policies ['fifo', 'fair'].

## Runs

| run | submitted | accepted | rejected (429) | succeeded | timed out | failed/cancelled | unfinished | duration (s) | max active total / per tenant | slots held while WAITING_EVENT | slots left over | checks ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| fifo_s11 | 44 | 43 | 1 | 43 | 0 | 0 | 0 | 294 | 4 / 2 | 0 | 0 | yes |
| fair_s11 | 44 | 43 | 1 | 43 | 0 | 0 | 0 | 296 | 4 / 2 | 0 | 0 | yes |
| fifo_s22 | 67 | 58 | 9 | 53 | 5 | 0 | 0 | 334 | 4 / 2 | 0 | 0 | yes |
| fair_s22 | 67 | 56 | 11 | 47 | 9 | 0 | 0 | 340 | 4 / 2 | 0 | 0 | yes |
| fifo_s33 | 44 | 44 | 0 | 43 | 1 | 0 | 0 | 284 | 4 / 2 | 0 | 0 | yes |
| fair_s33 | 44 | 44 | 0 | 43 | 1 | 0 | 0 | 289 | 4 / 2 | 0 | 0 | yes |

**Caps never exceeded:** the maximum number of simultaneously granted slots (from `slot_requests.granted_at`/`released_at`) is 4 (cap 4) and per tenant 2 (cap 2) over all runs. No job in WAITING_EVENT held a slot (no slot interval overlaps a WAITING_EVENT interval), and no slot was left pending or granted after a run.

## Waiting time by tenant and class

**Queue wait per job (s)** = sum over the job's slot requests of `granted_at − requested_at` (time spent waiting for a slot), succeeded jobs, 3 seeds pooled. Groups with fewer than 20 completed jobs are flagged: their p95 is close to their maximum.

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 77.8 | 140.7 (n=60) | 111.4–141.3 | 66.8 | 142.0 (n=54) | 112.5–142.4 |
| A | long | 87.4 | 131.4 (n=29) | 85.7–137.1 | 91.9 | 141.0 (n=29) | 90.2–149.7 |
| B | short | 1.7 | 49.6 (n=12, < 20: indicative) | 0.0–50.3 | 1.9 | 15.1 (n=12, < 20: indicative) | 0.0–13.7 |
| B | long | 2.4 | 27.3 (n=5, < 20: indicative) | 3.9–31.5 | 0.1 | 8.1 (n=5, < 20: indicative) | 0.7–9.5 |
| C | short | 0.9 | 55.2 (n=26) | 1.0–55.8 | 0.9 | 49.9 (n=26) | 1.0–51.5 |
| C | long | 6.2 | 40.6 (n=7, < 20: indicative) | 0.2–40.8 | 2.7 | 32.7 (n=7, < 20: indicative) | 0.1–32.8 |

**End-to-end time (s)** = `created_at` → SUCCEEDED, minus the time spent WAITING_EVENT for approval (constant 15 s by design), succeeded jobs, pooled:

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 86.1 | 148.1 (n=60) | 119.1–148.6 | 74.7 | 149.6 (n=54) | 120.2–150.0 |
| A | long | 131.5 | 175.4 (n=29) | 128.9–184.8 | 135.1 | 186.1 (n=29) | 134.1–200.2 |
| B | short | 9.7 | 57.3 (n=12, < 20: indicative) | 7.5–58.1 | 9.5 | 22.8 (n=12, < 20: indicative) | 7.6–22.1 |
| B | long | 49.8 | 72.2 (n=5, < 20: indicative) | 56.6–74.5 | 45.8 | 58.0 (n=5, < 20: indicative) | 54.4–57.4 |
| C | short | 9.8 | 62.6 (n=26) | 10.4–63.2 | 9.7 | 57.6 (n=26) | 10.1–60.4 |
| C | long | 53.3 | 93.9 (n=7, < 20: indicative) | 45.8–96.5 | 55.4 | 83.3 (n=7, < 20: indicative) | 45.9–84.5 |

Per slot request (one step), all granted requests, pooled:

| policy | tenant | class | slot wait p50 (s) | p95 (s) (n) | max (s) |
|---|---|---|---|---|---|
| fifo | A | short | 17.50 | 44.04 (n=272) | 48.4 |
| fifo | A | long | 21.43 | 39.57 (n=118) | 42.1 |
| fifo | B | short | 0.13 | 14.84 (n=48) | 19.5 |
| fifo | B | long | 0.05 | 10.50 (n=21) | 11.1 |
| fifo | C | short | 0.06 | 14.82 (n=107) | 19.4 |
| fifo | C | long | 0.91 | 16.00 (n=30) | 16.8 |
| fair | A | short | 17.37 | 44.44 (n=259) | 57.8 |
| fair | A | long | 22.18 | 43.39 (n=118) | 51.3 |
| fair | B | short | 0.06 | 5.34 (n=48) | 6.6 |
| fair | B | long | 0.03 | 2.32 (n=21) | 7.0 |
| fair | C | short | 0.06 | 13.46 (n=107) | 20.8 |
| fair | C | long | 0.06 | 14.50 (n=30) | 19.0 |

![p95 queue wait](wait_p95.png)

## Starvation signs: maximum wait and oldest queued request

| policy | seed | max slot wait A (s) | max B | max C | oldest queued age: steady (s) | burst | recovery |
|---|---|---|---|---|---|---|---|
| fifo | 11 | 35.8 | 0.0 | 0.8 | 6.4 | 19.5 | 35.0 |
| fifo | 22 | 48.4 | 19.5 | 19.4 | 5.1 | 17.7 | 47.8 |
| fifo | 33 | 41.1 | 5.5 | 6.2 | 0.7 | 23.5 | 40.4 |
| fair | 11 | 38.3 | 0.0 | 0.9 | 8.1 | 23.1 | 37.9 |
| fair | 22 | 57.8 | 7.0 | 20.8 | 5.8 | 17.7 | 57.7 |
| fair | 33 | 42.4 | 6.0 | 8.2 | 0.5 | 24.8 | 42.1 |

## Queue length and active steps over time

![fifo](timeline_fifo.png)
![fair](timeline_fair.png)

## Throughput: completed jobs per second by phase

Mean over seeds (spread). Capacity C = 0.262 jobs/s. "tail" = after the recovery phase until the last job finished.

| policy | steady | burst | recovery | tail | succeeded jobs per run |
|---|---|---|---|---|---|
| fifo | 0.089 (0.053–0.120) | 0.172 (0.117–0.200) | 0.164 (0.150–0.183) | 0.220 (0.164–0.314) | 46.3 (43–53) |
| fair | 0.098 (0.053–0.147) | 0.172 (0.117–0.217) | 0.158 (0.141–0.192) | 0.170 (0.094–0.270) | 44.3 (43–47) |

## Cost of the overload policy: rejected and deadline-expired jobs

Totals over the 3 seeds (per-seed spread). Rejections come from admission control (`admissions` table); TIMED_OUT = the deadline passed while the job was queued or running.

| policy | tenant | submitted | rejected 429 (spread) | reasons | timed out short | timed out long |
|---|---|---|---|---|---|---|
| fifo | A | 105 | 10 (0–9) | tenant_max_accepted 10 | 6 | 0 |
| fifo | B | 17 | 0 (0–0) | – | 0 | 0 |
| fifo | C | 33 | 0 (0–0) | – | 0 | 0 |
| fair | A | 105 | 12 (0–11) | tenant_max_accepted 12 | 10 | 0 |
| fair | B | 17 | 0 (0–0) | – | 0 | 0 |
| fair | C | 33 | 0 (0–0) | – | 0 | 0 |

## Share of processed work by tenant

Step-seconds = time a tenant held slots (`granted_at` → `released_at`). "Contention" = from the burst start to the end of recovery, when requests were queued. Configured weights are equal.

| policy | tenant | weight share | submitted share | step-s share (whole run) | step-s share (contention) | contention share seed spread |
|---|---|---|---|---|---|---|
| fifo | A | 33% | 68% | 68% | 67% | 56–75 % |
| fifo | B | 33% | 11% | 12% | 11% | 0–17 % |
| fifo | C | 33% | 21% | 19% | 23% | 15–27 % |
| fair | A | 33% | 68% | 68% | 66% | 54–76 % |
| fair | B | 33% | 11% | 12% | 11% | 0–18 % |
| fair | C | 33% | 21% | 19% | 23% | 16–28 % |

![share](share.png)

## Is the worker the bottleneck? Where does slot capacity go?

Dispatch = slot granted → the step activity claimed it (signal, workflow task, activity start). For every 1 s sample with queued requests: were all slots granted, were slots free only because every tenant with queued work was at TENANT_MAX_ACTIVE_STEPS (by design), or were slots free while an eligible request waited (scheduler pass + dispatch delay: the cost of a polling scheduler and signals)?

| policy | dispatch p50 (s) | dispatch p95 (s) (n) | seconds with a queue | all slots granted | free slots, queued tenants at their cap | free slots, eligible work queued |
|---|---|---|---|---|---|---|
| fifo | 0.18 | 0.41 (n=596) | 675 | 30% | 67% | 3% |
| fair | 0.19 | 0.40 (n=583) | 680 | 27% | 69% | 4% |

## Interpretation

### What the caps cost and what they buy

The per-tenant cap (2 of 4 slots) is the strongest effect in these runs, stronger than the choice of policy.
Tenant A submits 68% of the jobs. During the burst its demand is about 2 C × 4/6 ≈ 0.35 jobs/s, but with 2 slots it
can be served at most about C/2 ≈ 0.13 jobs/s. A's backlog therefore grows by roughly 13 jobs per minute of burst,
whichever policy runs. Two things limit how far it grows:

* admission control: `TENANT_MAX_ACCEPTED=20`, which caused all 22 rejections, every one of them tenant A's;
* A's own deadlines, which expired 6 FIFO and 10 fair short jobs; all of them were A's and all came from the
  heaviest seeds.

A short job's deadline is 150 s and A's p95 queue wait is about 140 s, so the expirations land exactly where
these limits meet.

The cap is **not work-conserving**: when only A has queued work, A runs on 2 slots and the other 2 sit idle. The
bottleneck table shows this was the most common state while a queue existed (67–69% of those seconds). It
explains why the recovery phase and the tail are slow: completions run at about 0.16–0.22 jobs/s instead of
C = 0.26. Isolation costs throughput here. A heavy tenant cannot take the whole pool, so an arriving light
tenant finds a free slot almost immediately, and B's and C's median per-step slot wait is 0.03–0.9 s under both
policies. A work-conserving variant would let A borrow idle slots and give them back at the next step boundary.
That would raise throughput, but a light tenant arriving just after A borrowed all 4 slots could then wait up to
one full step: about 10 s if those were long steps (see the bound below). The ablation at the end of this
section measures exactly that variant.

The worker is not the limit:

* dispatch (grant → the step activity claims its lease) has p50 0.18 s and p95 0.4 s;
* free slots with eligible work queued occurred in only 3–4% of queued seconds, which is the 50 ms scheduler
  pass plus signal and workflow-task latency;
* the worker's `max_concurrent_activities` (100) is far above the cap of 4.

### FIFO vs fair on the same job stream

Each seed produces the same arrival stream under both policies, and the pool resources are the same.

Sample sizes: A·short, A·long and C·short have n ≥ 20 completed jobs pooled over the 3 seeds. B·short (n=12),
B·long (n=5) and C·long (n=7) do not, so their p95 is close to their maximum and only indicative. The tables
flag them, and the per-step waits below (n = 21–107 slot requests) back up the direction.

* **Light tenants gain most from fair.** B's p95 queue wait per job fell from 50 s to 15 s (short, n=12,
  indicative) and from 27 s to 8 s (long, n=5, indicative). Per step, with n=48 and n=21 requests, B's p95 slot
  wait fell from 14.8 s to 5.3 s (short) and from 10.5 s to 2.3 s (long). B's maximum slot wait fell from
  19.5 s to 7 s.
* **Why FIFO still treats them reasonably.** FIFO here already skips requests from tenants at their cap, so B
  and C never queue behind A's capped backlog. They queue behind A's requests only when the whole pool is full
  and A's requests are older. Fair removes that remaining case: with B backlogged, B's next request is the next
  grant.
* **C gains less** (short p95 55 s → 50 s). C sends twice B's load and C's own requests sometimes compete with
  each other for its 2 slots.
* **A is roughly unchanged** (p95 141 s vs 142 s). A is limited by its own cap either way. The few slot grants
  that fair gives B and C ahead of A cost A little.
* **Fair had more A expirations** (10 vs 6, all in seed 22, plus 1 per policy in seed 33). That is consistent
  with A being served slightly later, but one seed with 56–58 accepted jobs is within the seed-to-seed spread.
* **Shares follow demand, not the equal weights.** In the contention window A got 66–67% of the step-seconds,
  B 11% and C 23% under both policies. B and C never demanded their 1/3 share, so a fair scheduler gives them
  all they ask for and A gets the rest (max-min fairness). Weights matter only when several tenants are
  backlogged at once; the unit test `test_fair_no_starvation_over_many_rounds_and_weights` shows the 2:1 split in that case.
* **Throughput per phase is the same within the spread** (burst 0.172 vs 0.172 jobs/s). Fair changes who waits,
  not how much gets done.

### The limit of step-boundary scheduling for short jobs

Slots are granted and released only between steps; a running step is never preempted. A short step that
arrives when all 4 slots are held waits until the first of those steps ends:

* up to about one long step (≈ 10.3 s measured hold) if all 4 are long steps;
* plus one scheduler pass (≤ 50 ms) and dispatch (p95 ≈ 0.4 s).

Under fair, B's slot waits stayed inside this bound: p95 5.3 s short, 2.3 s long, maximum 7 s.

A job requests a new slot for each of its 4 steps, so this bound applies per step: a short job can be delayed
by up to four long steps in total. Releasing after every step is what lets jobs interleave, and it also means
a job in WAITING_EVENT holds nothing. In every run, no slot interval overlapped a WAITING_EVENT interval.

The price is overhead: request, grant, signal and release add about 0.3 s, so a short step holds its slot for
1.37 s to do about 1 s of work. There are two ways to tighten the bound for short jobs:

* reserve slots for the short class;
* split long steps into shorter units.

Preemption is not an option: an LLM call that is cut off has to be paid for again.

### Priorities

The load generator gives every job the same priority, so these runs compare policies only. Priorities are
implemented within a tenant as `effective_priority = priority + age / SCHED_AGING_S`, and the unit test shows
aging lifting an old low-priority request above newer high-priority ones. The trade-off is that a high priority
makes a job's own wait shorter at the cost of other jobs of the same tenant. Aging bounds the extra delay at
about `Δpriority × SCHED_AGING_S` (30 s per priority level), so nothing starves. Across tenants the stride
order decides, so one tenant's priorities cannot push another tenant back.

### Sustained overload

Sustained overload is bounded at three points:

* Admission caps the number of accepted non-terminal jobs, overall and per tenant. That bounds the queue, and
  with it the wait: roughly 20 jobs × (slot-seconds per job) / 2 slots for A. Clients get 429 with
  `Retry-After` instead of a slowly growing queue.
* Deadlines end the jobs that wait longer than their budget allows. Their queued request is withdrawn, so it
  does not keep consuming capacity.
* The caps keep the tenants that are not overloading the system served normally.

None of the runs left a slot pending or granted after the jobs finished, and no slot was reclaimed: no worker
died during these runs. Lease reclaim is covered by `test_lease_reclaimed_after_worker_dies_and_no_slot_is_lost`.

## Ablation: policy × per-tenant cap

`make part3-nocap` reran the same 3 seeds × 2 policies with TENANT_MAX_ACTIVE_STEPS=4, so no per-tenant cap;
the global cap is still 4. Everything else was the same: load, phases, deadlines, admission limits, and the
same calibrated capacity (reused from `results/part3_pilot/calibration.json`, so the arrival rates are equal too).
The results are in `results/part3_nocap_pilot/`. The table is `results/part3_nocap_pilot/ablation.md`, built by
`scripts/part3/ablation.py`:

Policy × per-tenant cap. The same 3 seeds, the same seeded arrival stream (from the same calibrated capacity) and the same global cap of 4 in all four columns; "no cap" = TENANT_MAX_ACTIVE_STEPS=4. Steady and burst arrivals are identical in every column; the recovery phase stops once the queue has drained, so a column that drains sooner submits fewer of the low-rate recovery jobs (row "submitted jobs"). Waits are per succeeded job (sum of its slot waits), pooled over the 3 seeds, p95 with n; groups with fewer than 20 completed jobs are flagged "indicative". Throughput = mean over seeds (spread). Idle slots = 1 s samples with requests queued and fewer than 4 slots granted. Share = step-seconds from the burst start to the end of recovery; configured weights are equal (33% each).

| metric | FIFO · cap 2 | fair · cap 2 | FIFO · no cap (4) | fair · no cap (4) |
|---|---|---|---|---|
| p95 queue wait A·short (s) | 140.7 (n=60) | 142.0 (n=54) | 99.5 (n=54) | 122.0 (n=61) |
| p95 queue wait A·long (s) | 131.4 (n=29) | 141.0 (n=29) | 106.1 (n=28) | 105.4 (n=28) |
| p95 queue wait B·short (s) | 49.6 (n=12, < 20: indicative) | 15.1 (n=12, < 20: indicative) | 97.0 (n=10, < 20: indicative) | 20.1 (n=11, < 20: indicative) |
| p95 queue wait B·long (s) | 27.3 (n=5, < 20: indicative) | 8.1 (n=5, < 20: indicative) | 64.9 (n=3, < 20: indicative) | 5.9 (n=4, < 20: indicative) |
| p95 queue wait C·short (s) | 55.2 (n=26) | 49.9 (n=26) | 92.5 (n=22) | 48.9 (n=24) |
| p95 queue wait C·long (s) | 40.6 (n=7, < 20: indicative) | 32.7 (n=7, < 20: indicative) | 110.8 (n=7, < 20: indicative) | 42.5 (n=5, < 20: indicative) |
| max job queue wait A (s) | 141.8 | 158.4 | 117.0 | 125.7 |
| max job queue wait B (s) | 51.2 | 17.6 | 98.5 | 21.6 |
| max job queue wait C (s) | 56.0 | 52.1 | 110.9 | 51.3 |
| max slot wait per step A (s) | 48.4 | 57.8 | 38.5 | 48.0 |
| max slot wait per step B (s) | 19.5 | 7.0 | 35.0 | 10.0 |
| max slot wait per step C (s) | 19.4 | 20.8 | 38.6 | 19.8 |
| throughput steady (jobs/s) | 0.089 (0.053–0.120) | 0.098 (0.053–0.147) | 0.084 (0.053–0.107) | 0.084 (0.053–0.107) |
| throughput burst (jobs/s) | 0.172 (0.117–0.200) | 0.172 (0.117–0.217) | 0.083 (0.050–0.117) | 0.128 (0.083–0.183) |
| throughput recovery (jobs/s) | 0.164 (0.150–0.183) | 0.158 (0.141–0.192) | 0.150 (0.100–0.192) | 0.248 (0.200–0.295) |
| throughput tail (jobs/s) | 0.220 (0.164–0.314) | 0.170 (0.094–0.270) | 0.367 (0.144–0.789) | 0.376 (0.243–0.622) |
| succeeded jobs, 3 seeds (per seed) | 139 (43–53) | 133 (43–47) | 124 (39–43) | 133 (41–51) |
| run duration (s) | 304 (284–334) | 308 (289–340) | 317 (267–345) | 258 (230–308) |
| seconds with a queue (3 seeds) | 675 | 680 | 563 | 450 |
| …all slots granted | 30% | 27% | 87% | 92% |
| …idle slots while work queued | 70% | 73% | 13% | 8% |
| …of which: queued tenants at their cap | 67% | 69% | 0% | 0% |
| rejected 429 (total) | 10 | 12 | 18 | 15 |
| …tenant A | 10 | 12 | 13 | 11 |
| …tenant B | 0 | 0 | 3 | 2 |
| …tenant C | 0 | 0 | 2 | 2 |
| deadline expired (short / long) | 6 / 0 | 10 / 0 | 13 / 0 | 1 / 0 |
| …by tenant | A 6, B 0, C 0 | A 10, B 0, C 0 | A 10, B 1, C 2 | A 1, B 0, C 0 |
| share of step-s, contention: A | 67% | 66% | 72% | 70% |
| share of step-s, contention: B | 11% | 11% | 6% | 9% |
| share of step-s, contention: C | 23% | 23% | 22% | 21% |
| submitted jobs, 3 seeds | 155 (A 105, B 17, C 33) | 155 (A 105, B 17, C 33) | 155 (A 105, B 17, C 33) | 149 (A 101, B 17, C 31) |
| submitted share | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% |
| max active total / per tenant | 4 / 2 | 4 / 2 | 4 / 4 | 4 / 4 |
| all run checks ok | yes | yes | yes | yes |

How to read it:

* **"Throughput" per phase** counts the jobs that completed in that phase, so it lags behind the work done.
  The better overall measure is completed jobs per second of run, summed over the 3 seeds:
  * cap 2: FIFO 139/912 s = 0.152, fair 133/924 s = 0.144;
  * no cap: FIFO 124/951 s = 0.130, fair 133/774 s = 0.172.
* **Groups below n = 20.** B·short, B·long and C·long have fewer than 20 completed jobs pooled in every
  column (3–12). Their p95 values are indicative only, and the per-step maxima back up the direction.
* **Fewer submissions in fair · no cap.** Steady and burst arrivals are identical in all four columns. Fair
  without the cap drained its queues sooner in seeds 11 and 33, so it ended recovery earlier and submitted 149 instead of 155
  low-rate recovery jobs. That is a small advantage for it in totals; it does not affect the
  burst.

**What the cap contributes: isolation, paid for with idle slots.** The cap reserves room that the heavy tenant
cannot fill. This matters most under FIFO. FIFO orders step requests by request time, and every job re-queues
for each step, so all jobs in flight share the slots round-robin. Without the cap, A's burst backlog spreads
across every slot and B's and C's jobs advance only at A's pace:

* B·short p95 went from 50 s to 97 s and C·long from 41 s to 111 s (both indicative);
* B's per-step maximum wait went from 19.5 s to 35 s;
* 13 jobs missed their deadline, now including 1 of B's and 2 of C's;
* because every job lived longer, the pool-wide `MAX_ACCEPTED_JOBS` filled up, and B and C got 429s as well
  (5 of the 18 rejections).

The price of the cap shows in the same table:

* 70–73% of queued seconds had idle slots with the cap, against 8–13% without it;
* the burst queue lasted longer (675–680 vs 450–563 queued seconds);
* A's waits were longer (A·long p95 131–141 s vs 105–106 s).

**What the policy contributes: fairness between tenants, independent of how much each tenant sends.** Fair
grants the next slot to the tenant with the lowest weighted usage that has work queued. A light tenant
therefore waits only for the next step boundary, never for the heavy tenant's backlog. Without the cap, this
protection is nearly as good as the cap's:

* B·short p95 20 s vs 15 s with the cap, and C·short 49 s vs 50 s; the B and C figures are indicative;
* B's per-step maximum wait was 10 s, the step-boundary bound of one long step, vs 7 s with the cap.

Because slots rarely sit idle, fair without the cap was the best cell on almost everything else:

* 8% idle queued seconds;
* 1 deadline expiration vs 6–13 in the other cells;
* shorter waits for A (A·short p95 122 s and A·long 105 s, vs 141–142 s with the cap);
* recovery throughput 0.248 vs 0.158 jobs/s;
* the shortest runs (258 s vs 308 s).

The shares stay close to demand (A 70%, B 9%, C 21%). Under FIFO, by contrast, the cap is the only thing
protecting the light tenants.

**What this means for the defaults.** With the fair policy, a hard per-tenant cap mainly buys a tighter
worst-case bound for light tenants: a free slot is usually waiting for them, instead of a wait of up to one
step. It pays for that with throughput and with the heavy tenant's deadlines. Without the cap, the step-boundary
wait (about one long step here) is the cost of work conservation. A cap between the two, for example 3 of 4,
would keep one slot out of A's reach while idling at most one slot; we did not measure it. With FIFO the cap
is necessary. These conclusions rest on 3 seeds of about 50 jobs each and are directional. The B and C tail
values come from small groups.

## Regression: Parts 1-2 with the scheduler in front of every step

`make regression` reran `make part1` and `make part2` with the scheduler process running and every LLM/tool step going through a slot (caps 1000, so they never limit those experiments). Results are in `results/regression/part1/` and `results/regression/part2/`; the committed Part 1/2 results are untouched. Committed (before) vs rerun (after):

### Part 1

| scenario | verified before | verified after | completion p50 (s) | crash → first activity p50 (s) | duplicate publications after |
|---|---|---|---|---|---|
| baseline | 10/10 | 10/10 | 10.4 → 13.7 | – | 0 |
| s1_crash_between_steps | 10/10 | 10/10 | 27.0 → 29.4 | 6.01 → 5.99 | 0 |
| s2_crash_during_call | 10/10 | 10/10 | 26.5 → 29.7 | 6.15 → 6.03 | 0 |
| s3_lost_ack | 10/10 | 10/10 | 13.0 → 16.8 | – | 0 |
| s4_transient_exhausted | 10/10 | 10/10 | 19.8 → 22.9 | – | 0 |

### Part 2

| experiment | verified before | verified after | event → transition p50 (s) | p95 (s) |
|---|---|---|---|---|
| e1_approval_on_time | 20/20 | 20/20 | 0.33 → 0.42 | 0.69 → 1.41 (n=20) |
| e1b_forced_approval | 6/6 | 6/6 | 0.28 → 0.45 | 0.48 → 0.67 (n=6) |
| e2_no_approval_timeout | 5/5 | 5/5 | – → – | – → – (n=0) |
| e3_duplicate_approve | 10/10 | 10/10 | 1.07 → 0.30 | 3.27 → 0.50 (n=10) |
| e4_late_approve | 10/10 | 10/10 | 1.60 → 0.38 | 2.54 → 1.06 (n=5) |
| e5_race | 50/50 | 50/50 | 0.45 → 0.48 | 1.17 → 1.25 (n=50) |
| e5b_same_task_precedence | 10/10 | 10/10 | 6.44 → 5.31 | 14.47 → 8.62 (n=10) |
| e6_restart_while_waiting | 5/5 | 5/5 | 10.43 → 10.26 | 10.48 → 10.37 (n=5) |

**Result:** every Part 1 and Part 2 check still passes with the scheduler in front of every step:

* Part 1: 50/50 runs verified, with 0 duplicate publications.
* Part 2: 116/116 runs verified, including all 50 E5 races and the 10 E5b same-task precedence runs.

**What shifted, and why:**

* **Completion time is about 3 s longer** (baseline p50 10.4 → 13.7 s; S1–S4 +2.4 to +3.8 s). Each of the
  roughly 5 slot steps of a job now adds a `request_slot` activity, a grant by the scheduler (a pass every
  50 ms, then a signal and a workflow task) and a slot release, which comes to about 0.6 s per step. The caps
  (1000) never made anything wait. The whole difference is the protocol's overhead, and it is the same
  overhead that makes a short step hold its slot for 1.37 s for about 1 s of work in Part 3.
* **Crash recovery did not change** (crash → first activity p50 6.01 → 5.99 s in S1 and 6.15 → 6.03 s in S2).
  We expected it might, because a crashed worker's slot lease has to expire. It doesn't matter in practice:
  the retried step on the restarted worker re-claims the job's slot for that step, which is still `granted`,
  and extends its lease. `claim_for_step` matches on `(job_id, seq)`, not on the worker. The restart takes
  about 6 s, well inside the 30 s lease, so no lease expired and `slot_reclaimed` never appears in the
  regression logs. A lease would only expire if the worker stayed down longer than `SLOT_LEASE_TTL_S`. Then
  the slot would go back to the pool, the step would get `SlotLost` and request a new slot. The test
  `test_lease_reclaimed_after_worker_dies_and_no_slot_is_lost` covers that path.
* **Event → transition latency** moved in both directions. E1 p95 rose (0.69 → 1.41 s), plausibly because
  each step now adds extra workflow tasks and a fourth process runs on the same 4 CPUs. E3, E4 and E5b got
  faster; their committed values included a few slow outliers. The medians of E1, E5 and E6 are within about
  0.1 s of the committed values, and E6 still shows the restart time (≈ 10 s) rather than any scheduling
  delay. None of these latencies has a check, and all the outcome checks are unchanged.

## Reproduce

```
make down && make up
make part3        # calibrate + 3 seeds x 2 policies + this summary
make regression   # Parts 1-2 with the scheduler -> results/regression/
make part3-nocap  # ablation without the per-tenant cap -> results/part3_nocap_pilot/
```
