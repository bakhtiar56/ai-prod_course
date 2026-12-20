# Part 3 results: backpressure and fair scheduling (ablation: TENANT_MAX_ACTIVE_STEPS=4)

> **Pilot.** This is the first Part 3 run (3 seeds, steady phase 75 s, recovery cut when the queue drained), kept unchanged as the pilot; paths were updated when it was moved here. The final run (steady 800 s, fixed 270 s recovery, identical streams per seed in every cell, n ≥ 20 per tenant × class) is in `results/part3/` and `results/part3_nocap/`; its analysis compares with this pilot.

Generated 2026-12-20T16:53:48+00:00 by `scripts/part3/metrics.py` from `results/part3_nocap_pilot/runs.json` and `results/part3_nocap_pilot/runs/*.csv` (written by `scripts/part3/loadgen.py`).

Same load, phases, seeds and calibration as `results/part3_pilot/` (capacity reused from `results/part3_pilot/calibration.json`), only TENANT_MAX_ACTIVE_STEPS=4 instead of 2. The comparison with the capped runs is in `results/part3_pilot/analysis.md` (section Ablation).

## Setup

* Host: Windows-10-10.0.19045-SP0, 4 logical CPUs, Python 3.11.0; Temporal, Postgres and the mock registry in Docker; one API, one worker and one scheduler process per run, each run on its own task queue (pool).
* Slots: GLOBAL_MAX_ACTIVE_STEPS=4, TENANT_MAX_ACTIVE_STEPS=4, equal tenant weights, scheduler pass every 50 ms, lease 30 s. Admission: MAX_ACCEPTED_JOBS=30, TENANT_MAX_ACCEPTED=20 (429 + Retry-After 5 s; a rejected job is not resubmitted).
* Workload: tenants A:B:C = 4:1:1 by submission rate; classes short (each slot step ≈ 1 s) 75% / long (≈ 10 s) 25%; a job has 4 slot steps (fetch_sds, extract, agent_decide, draft_report; 5 with approval) plus publish, which needs no slot. 10% of jobs need approval, given 15 s after they start waiting. Deadlines: short 150 s, long 300 s after creation (queue time counts).
* Calibration (`calibration.json`): 16 jobs at once; mean slot hold short 1.373 s, long 10.268 s; slot utilization with a backlog 96% (measured with TENANT_MAX_ACTIVE_STEPS=2); capacity C = cap × utilization / slot-s per job = **0.262 jobs/s**.
* Phases (Poisson arrivals, seeded; the stream depends only on the seed, so FIFO and fair get the same jobs): steady 0.6 C for 75 s; burst 2 C for 60 s; recovery 0.3 C for 30–120 s (recovery ends when no slot request has been queued for 8 s). Seeds [11, 22, 33], policies ['fifo', 'fair'].

## Runs

| run | submitted | accepted | rejected (429) | succeeded | timed out | failed/cancelled | unfinished | duration (s) | max active total / per tenant | slots held while WAITING_EVENT | slots left over | checks ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| fifo_s11 | 44 | 43 | 1 | 42 | 1 | 0 | 0 | 345 | 4 / 4 | 0 | 0 | yes |
| fair_s11 | 41 | 41 | 0 | 41 | 0 | 0 | 0 | 230 | 4 / 4 | 0 | 0 | yes |
| fifo_s22 | 67 | 50 | 17 | 39 | 11 | 0 | 0 | 339 | 4 / 4 | 0 | 0 | yes |
| fair_s22 | 67 | 52 | 15 | 51 | 1 | 0 | 0 | 308 | 4 / 4 | 0 | 0 | yes |
| fifo_s33 | 44 | 44 | 0 | 43 | 1 | 0 | 0 | 267 | 4 / 4 | 0 | 0 | yes |
| fair_s33 | 41 | 41 | 0 | 41 | 0 | 0 | 0 | 235 | 4 / 4 | 0 | 0 | yes |

**Caps never exceeded:** the maximum number of simultaneously granted slots (from `slot_requests.granted_at`/`released_at`) is 4 (cap 4) and per tenant 4 (cap 4) over all runs. No job in WAITING_EVENT held a slot (no slot interval overlaps a WAITING_EVENT interval), and no slot was left pending or granted after a run.

## Waiting time by tenant and class

**Queue wait per job (s)** = sum over the job's slot requests of `granted_at − requested_at` (time spent waiting for a slot), succeeded jobs, 3 seeds pooled. Groups with fewer than 20 completed jobs are flagged: their p95 is close to their maximum.

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 32.8 | 99.5 (n=54) | 77.9–105.5 | 43.0 | 122.0 (n=61) | 49.7–124.1 |
| A | long | 64.3 | 106.1 (n=28) | 62.6–113.5 | 47.8 | 105.4 (n=28) | 37.1–107.3 |
| B | short | 51.6 | 97.0 (n=10, < 20: indicative) | 0.1–95.5 | 8.4 | 20.1 (n=11, < 20: indicative) | 0.1–20.0 |
| B | long | 0.1 | 64.9 (n=3, < 20: indicative) | 64.9–64.9 | 2.2 | 5.9 (n=4, < 20: indicative) | 4.3–5.5 |
| C | short | 72.3 | 92.5 (n=22) | 80.7–93.4 | 10.0 | 48.9 (n=24) | 10.9–50.7 |
| C | long | 81.3 | 110.8 (n=7, < 20: indicative) | 18.0–110.9 | 28.9 | 42.5 (n=5, < 20: indicative) | 21.5–43.1 |

**End-to-end time (s)** = `created_at` → SUCCEEDED, minus the time spent WAITING_EVENT for approval (constant 15 s by design), succeeded jobs, pooled:

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 81.6 | 141.5 (n=54) | 124.1–150.5 | 66.5 | 138.1 (n=61) | 72.9–140.7 |
| A | long | 138.0 | 190.8 (n=28) | 148.0–202.6 | 103.4 | 163.2 (n=28) | 97.0–173.6 |
| B | short | 75.1 | 124.5 (n=10, < 20: indicative) | 15.8–119.9 | 24.8 | 59.8 (n=11, < 20: indicative) | 14.6–63.2 |
| B | long | 58.8 | 136.6 (n=3, < 20: indicative) | 136.6–136.6 | 53.1 | 59.0 (n=4, < 20: indicative) | 50.1–59.1 |
| C | short | 114.9 | 143.0 (n=22) | 115.8–141.1 | 32.7 | 79.8 (n=24) | 35.5–82.1 |
| C | long | 144.6 | 194.8 (n=7, < 20: indicative) | 112.4–198.3 | 84.6 | 113.4 (n=5, < 20: indicative) | 67.1–114.2 |

Per slot request (one step), all granted requests, pooled:

| policy | tenant | class | slot wait p50 (s) | p95 (s) (n) | max (s) |
|---|---|---|---|---|---|
| fifo | A | short | 9.00 | 32.98 (n=264) | 38.5 |
| fifo | A | long | 11.19 | 32.34 (n=114) | 37.0 |
| fifo | B | short | 9.61 | 32.15 (n=44) | 35.0 |
| fifo | B | long | 0.02 | 25.11 (n=13) | 29.0 |
| fifo | C | short | 14.35 | 33.46 (n=98) | 38.6 |
| fifo | C | long | 13.03 | 30.78 (n=30) | 36.1 |
| fair | A | short | 8.61 | 39.99 (n=261) | 48.0 |
| fair | A | long | 9.08 | 35.58 (n=114) | 45.7 |
| fair | B | short | 1.23 | 7.54 (n=44) | 10.0 |
| fair | B | long | 0.02 | 2.20 (n=17) | 2.4 |
| fair | C | short | 2.91 | 15.49 (n=99) | 19.8 |
| fair | C | long | 6.07 | 15.51 (n=21) | 18.4 |

![p95 queue wait](wait_p95.png)

## Starvation signs: maximum wait and oldest queued request

| policy | seed | max slot wait A (s) | max B | max C | oldest queued age: steady (s) | burst | recovery |
|---|---|---|---|---|---|---|---|
| fifo | 11 | 30.8 | 0.0 | 30.3 | 1.7 | 13.9 | 29.8 |
| fifo | 22 | 38.5 | 35.0 | 36.1 | 0.9 | 22.5 | 38.4 |
| fifo | 33 | 37.7 | 32.2 | 38.6 | 0.8 | 22.4 | 38.4 |
| fair | 11 | 20.3 | 0.1 | 4.6 | 0.3 | 11.5 | 20.3 |
| fair | 22 | 48.0 | 8.4 | 19.8 | 2.2 | 24.3 | 47.4 |
| fair | 33 | 40.4 | 10.0 | 9.7 | 0.1 | 23.3 | 39.6 |

## Queue length and active steps over time

![fifo](timeline_fifo.png)
![fair](timeline_fair.png)

## Throughput: completed jobs per second by phase

Mean over seeds (spread). Capacity C = 0.262 jobs/s. "tail" = after the recovery phase until the last job finished.

| policy | steady | burst | recovery | tail | succeeded jobs per run |
|---|---|---|---|---|---|
| fifo | 0.084 (0.053–0.107) | 0.083 (0.050–0.117) | 0.150 (0.100–0.192) | 0.367 (0.144–0.789) | 41.3 (39–43) |
| fair | 0.084 (0.053–0.107) | 0.128 (0.083–0.183) | 0.248 (0.200–0.295) | 0.376 (0.243–0.622) | 44.3 (41–51) |

## Cost of the overload policy: rejected and deadline-expired jobs

Totals over the 3 seeds (per-seed spread). Rejections come from admission control (`admissions` table); TIMED_OUT = the deadline passed while the job was queued or running.

| policy | tenant | submitted | rejected 429 (spread) | reasons | timed out short | timed out long |
|---|---|---|---|---|---|---|
| fifo | A | 105 | 13 (0–12) | max_accepted_jobs 10, tenant_max_accepted 3 | 10 | 0 |
| fifo | B | 17 | 3 (0–3) | max_accepted_jobs 3 | 1 | 0 |
| fifo | C | 33 | 2 (0–2) | max_accepted_jobs 2 | 2 | 0 |
| fair | A | 101 | 11 (0–11) | max_accepted_jobs 5, tenant_max_accepted 6 | 1 | 0 |
| fair | B | 17 | 2 (0–2) | max_accepted_jobs 2 | 0 | 0 |
| fair | C | 31 | 2 (0–2) | max_accepted_jobs 2 | 0 | 0 |

## Share of processed work by tenant

Step-seconds = time a tenant held slots (`granted_at` → `released_at`). "Contention" = from the burst start to the end of recovery, when requests were queued. Configured weights are equal.

| policy | tenant | weight share | submitted share | step-s share (whole run) | step-s share (contention) | contention share seed spread |
|---|---|---|---|---|---|---|
| fifo | A | 33% | 68% | 70% | 72% | 67–78 % |
| fifo | B | 33% | 11% | 8% | 6% | 0–12 % |
| fifo | C | 33% | 21% | 21% | 22% | 16–28 % |
| fair | A | 33% | 68% | 71% | 70% | 57–85 % |
| fair | B | 33% | 11% | 11% | 9% | 0–12 % |
| fair | C | 33% | 21% | 18% | 21% | 15–31 % |

![share](share.png)

## Is the worker the bottleneck? Where does slot capacity go?

Dispatch = slot granted → the step activity claimed it (signal, workflow task, activity start). For every 1 s sample with queued requests: were all slots granted, were slots free only because every tenant with queued work was at TENANT_MAX_ACTIVE_STEPS (by design), or were slots free while an eligible request waited (scheduler pass + dispatch delay: the cost of a polling scheduler and signals)?

| policy | dispatch p50 (s) | dispatch p95 (s) (n) | seconds with a queue | all slots granted | free slots, queued tenants at their cap | free slots, eligible work queued |
|---|---|---|---|---|---|---|
| fifo | 1.00 | 4.03 (n=560) | 563 | 87% | 0% | 13% |
| fair | 0.52 | 1.93 (n=556) | 450 | 92% | 0% | 8% |

## Reproduce

```
make down && make up
make part3        # calibrate + 3 seeds x 2 policies + this summary
make regression   # Parts 1-2 with the scheduler -> results/regression/
make part3-nocap  # ablation without the per-tenant cap -> results/part3_nocap_pilot/
```
