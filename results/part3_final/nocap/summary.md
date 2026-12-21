# Part 3 results: backpressure and fair scheduling (ablation: TENANT_MAX_ACTIVE_STEPS=4)

Generated 2026-12-21T14:10:08+00:00 by `scripts/part3/metrics.py` from `results/part3_final/nocap/runs.json` and `results/part3_final/nocap/runs/*.csv` (written by `scripts/part3/loadgen.py`).

Same load, phases, seeds and calibration as the capped runs (capacity reused from `results/part3_pilot/calibration.json`), only TENANT_MAX_ACTIVE_STEPS=4 instead of 2. The comparison with the capped runs is in `results/part3_final/analysis.md` (section "Ablation: policy × per-tenant cap") and `results/part3_final/ablation.md`.

## Setup

* Host: Windows-10-10.0.19045-SP0, 4 logical CPUs, Python 3.11.0; Temporal, Postgres and the mock registry in Docker; one API, one worker and one scheduler process per run, each run on its own task queue (pool). The cells ran one after another (`results/part3_final/run.log`, local time); each took 19.1–19.2 min. The run paused 35 min between cap_fifo_s33 (done 00:58) and cap_fair_s33 (start 01:33). The pause fell between cells (no run was in progress) and every cell's own duration is normal, so no measurement was affected; most likely the laptop slept or the console window was paused.
* Slots: GLOBAL_MAX_ACTIVE_STEPS=4, TENANT_MAX_ACTIVE_STEPS=4, equal tenant weights, scheduler pass every 50 ms, lease 30 s. Admission: MAX_ACCEPTED_JOBS=30, TENANT_MAX_ACCEPTED=20 (429 + Retry-After 5 s; a rejected job is not resubmitted).
* Workload: tenants A:B:C = 4:1:1 by submission rate; classes short (each slot step ≈ 1 s) 75% / long (≈ 10 s) 25%; a job has 4 slot steps (fetch_sds, extract, agent_decide, draft_report; 5 with approval) plus publish, which needs no slot. 10% of jobs need approval, given 15 s after they start waiting. Deadlines: short 150 s, long 300 s after creation (queue time counts).
* Calibration (`calibration.json`): 16 jobs at once; mean slot hold short 1.373 s, long 10.268 s; slot utilization with a backlog 96% (measured with TENANT_MAX_ACTIVE_STEPS=2); capacity C = cap × utilization / slot-s per job = **0.262 jobs/s**.
* Phases (Poisson arrivals, seeded; the stream depends only on the seed): steady 0.6 C for 800 s; burst 2 C for 60 s; recovery 0.3 C for 270 s (all phases fixed, so every policy and cap setting gets the byte-identical arrival list per seed: its SHA-256 is in runs.json). Seeds [11, 22, 33], policies ['fifo', 'fair'].

## Runs

| run | submitted | accepted | rejected (429) | succeeded | timed out | failed/cancelled | unfinished | duration (s) | max active total / per tenant | slots held while WAITING_EVENT | slots left over | burst backlog cleared after (s) | stream sha256 | checks ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| fifo_s11 | 193 | 177 | 16 | 176 | 1 | 0 | 0 | 1116 | 4 / 4 | 0 | 0 | 116 | 3d370c6c435d | yes |
| fair_s11 | 193 | 178 | 15 | 170 | 8 | 0 | 0 | 1116 | 4 / 4 | 0 | 0 | 124 | 3d370c6c435d | yes |
| fifo_s22 | 189 | 188 | 1 | 188 | 0 | 0 | 0 | 1133 | 4 / 4 | 0 | 0 | 50 | 6b3352fe941c | yes |
| fair_s22 | 189 | 187 | 2 | 187 | 0 | 0 | 0 | 1133 | 4 / 4 | 0 | 0 | 46 | 6b3352fe941c | yes |
| fifo_s33 | 190 | 190 | 0 | 190 | 0 | 0 | 0 | 1120 | 4 / 4 | 0 | 0 | 132 | 0b599e19f621 | yes |
| fair_s33 | 190 | 190 | 0 | 190 | 0 | 0 | 0 | 1120 | 4 / 4 | 0 | 0 | 135 | 0b599e19f621 | yes |

"Burst backlog cleared" = first moment after the burst end with no slot request queued (* = only after the recovery phase had ended).

**Caps never exceeded:** the maximum number of simultaneously granted slots (from `slot_requests.granted_at`/`released_at`) is 4 (cap 4) and per tenant 4 (cap 4) over all runs. No job in WAITING_EVENT held a slot (no slot interval overlaps a WAITING_EVENT interval), and no slot was left pending or granted after a run.

## Waiting time by tenant and class

**Queue wait per job (s)** = sum over the job's slot requests of `granted_at − requested_at` (time spent waiting for a slot), succeeded jobs, 3 seeds pooled. Groups with fewer than 20 completed jobs are flagged: their p95 is close to their maximum.

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 0.8 | 75.9 (n=284) | 45.2–124.6 | 0.6 | 71.3 (n=275) | 25.2–110.5 |
| A | long | 3.3 | 93.0 (n=98) | 38.6–109.9 | 2.9 | 129.1 (n=98) | 40.4–133.2 |
| B | short | 2.2 | 77.3 (n=67) | 45.8–108.6 | 1.6 | 56.3 (n=68) | 19.0–83.1 |
| B | long | 8.6 | 109.8 (n=27) | 18.1–113.0 | 2.1 | 60.7 (n=28) | 11.2–65.2 |
| C | short | 0.1 | 60.0 (n=54) | 20.2–71.0 | 0.0 | 18.3 (n=54) | 3.9–28.7 |
| C | long | 5.0 | 109.3 (n=24) | 15.6–109.9 | 2.6 | 25.8 (n=24) | 6.1–26.9 |

**End-to-end time (s)** = `created_at` → SUCCEEDED, minus the time spent WAITING_EVENT for approval (constant 15 s by design), succeeded jobs, pooled:

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 9.1 | 83.5 (n=284) | 53.5–132.4 | 9.2 | 79.8 (n=275) | 34.7–118.0 |
| A | long | 48.7 | 135.3 (n=98) | 83.4–149.5 | 48.0 | 172.1 (n=98) | 91.4–176.9 |
| B | short | 9.9 | 85.5 (n=67) | 53.5–117.0 | 10.6 | 63.9 (n=68) | 26.8–90.6 |
| B | long | 53.1 | 153.5 (n=27) | 64.4–165.3 | 45.2 | 101.7 (n=28) | 59.2–114.1 |
| C | short | 7.8 | 68.0 (n=54) | 27.3–78.3 | 8.0 | 27.4 (n=54) | 10.9–36.8 |
| C | long | 47.6 | 154.3 (n=24) | 60.5–155.4 | 48.5 | 65.1 (n=24) | 51.7–67.8 |

**Queue wait per job by the phase the job arrived in (s)**, succeeded jobs, pooled. The long steady phase dominates the pooled tables above; this one keeps the burst and recovery arrivals visible. Small groups (burst, recovery) are flagged.

| arrival phase | tenant | class | fifo p50 | fifo p95 (n) | fair p50 | fair p95 (n) |
|---|---|---|---|---|---|---|
| steady | A | short | 0.2 | 27.2 (n=210) | 0.1 | 33.4 (n=210) |
| steady | A | long | 1.9 | 22.1 (n=77) | 1.7 | 24.8 (n=77) |
| steady | B | short | 0.1 | 28.1 (n=44) | 0.6 | 18.2 (n=44) |
| steady | B | long | 2.6 | 25.4 (n=21) | 1.3 | 10.7 (n=21) |
| steady | C | short | 0.0 | 14.7 (n=36) | 0.0 | 11.9 (n=36) |
| steady | C | long | 0.6 | 15.2 (n=16, < 20: indicative) | 0.8 | 6.3 (n=16, < 20: indicative) |
| burst | A | short | 45.5 | 125.4 (n=45) | 51.1 | 123.0 (n=36) |
| burst | A | long | 80.9 | 111.1 (n=16, < 20: indicative) | 119.6 | 134.6 (n=16, < 20: indicative) |
| burst | B | short | 56.7 | 110.3 (n=18, < 20: indicative) | 47.4 | 83.3 (n=19, < 20: indicative) |
| burst | B | long | 107.4 | 113.3 (n=5, < 20: indicative) | 59.1 | 66.0 (n=5, < 20: indicative) |
| burst | C | short | 43.4 | 104.1 (n=10, < 20: indicative) | 1.9 | 30.0 (n=10, < 20: indicative) |
| burst | C | long | 87.6 | 109.9 (n=6, < 20: indicative) | 19.3 | 27.0 (n=6, < 20: indicative) |
| recovery | A | short | 0.0 | 46.1 (n=29) | 0.0 | 92.9 (n=29) |
| recovery | A | long | 18.4 | 62.1 (n=5, < 20: indicative) | 13.9 | 72.4 (n=5, < 20: indicative) |
| recovery | B | short | 0.0 | 0.1 (n=5, < 20: indicative) | 0.0 | 0.0 (n=5, < 20: indicative) |
| recovery | B | long | 12.8 | 12.8 (n=1, < 20: indicative) | 13.6 | 22.2 (n=2, < 20: indicative) |
| recovery | C | short | 0.0 | 35.9 (n=8, < 20: indicative) | 0.0 | 7.1 (n=8, < 20: indicative) |
| recovery | C | long | 49.1 | 59.4 (n=2, < 20: indicative) | 6.7 | 10.0 (n=2, < 20: indicative) |

Per slot request (one step), all granted requests, pooled:

| policy | tenant | class | slot wait p50 (s) | p95 (s) (n) | max (s) |
|---|---|---|---|---|---|
| fifo | A | short | 0.01 | 18.26 (n=1175) | 38.2 |
| fifo | A | long | 0.08 | 24.15 (n=403) | 37.6 |
| fifo | B | short | 0.55 | 23.49 (n=278) | 38.0 |
| fifo | B | long | 0.64 | 30.51 (n=111) | 35.0 |
| fifo | C | short | 0.01 | 18.28 (n=217) | 36.5 |
| fifo | C | long | 0.83 | 30.90 (n=97) | 36.2 |
| fair | A | short | 0.01 | 22.84 (n=1163) | 66.9 |
| fair | A | long | 0.03 | 32.66 (n=403) | 67.6 |
| fair | B | short | 0.22 | 18.28 (n=279) | 27.7 |
| fair | B | long | 0.32 | 15.50 (n=116) | 26.6 |
| fair | C | short | 0.01 | 5.59 (n=217) | 16.1 |
| fair | C | long | 0.47 | 8.27 (n=97) | 13.6 |

![p95 queue wait](wait_p95.png)

## Starvation signs: maximum wait and oldest queued request

| policy | seed | max slot wait A (s) | max B | max C | oldest queued age: steady (s) | burst | recovery |
|---|---|---|---|---|---|---|---|
| fifo | 11 | 38.2 | 38.0 | 36.5 | 8.0 | 28.5 | 37.5 |
| fifo | 22 | 14.4 | 14.8 | 14.0 | 13.2 | 13.9 | 14.2 |
| fifo | 33 | 25.1 | 24.2 | 24.4 | 11.0 | 12.2 | 24.3 |
| fair | 11 | 67.6 | 27.7 | 11.4 | 9.1 | 41.9 | 67.1 |
| fair | 22 | 18.9 | 8.9 | 4.8 | 18.3 | 18.5 | 18.2 |
| fair | 33 | 39.5 | 22.5 | 16.1 | 9.9 | 16.7 | 38.7 |

## Queue length and active steps over time

![fifo](timeline_fifo.png)
![fair](timeline_fair.png)

## Throughput: completed jobs per second by phase

Mean over seeds (spread). Capacity C = 0.262 jobs/s. "tail" = after the recovery phase until the last job finished.

| policy | steady | burst | recovery | tail | succeeded jobs per run |
|---|---|---|---|---|---|
| fifo | 0.162 (0.156–0.165) | 0.172 (0.067–0.267) | 0.164 (0.148–0.181) | 0.123 (0.000–0.369) | 184.7 (176–190) |
| fair | 0.162 (0.156–0.166) | 0.183 (0.050–0.283) | 0.153 (0.126–0.178) | 0.129 (0.000–0.386) | 182.3 (170–190) |

## Cost of the overload policy: rejected and deadline-expired jobs

Totals over the 3 seeds (per-seed spread). Rejections come from admission control (`admissions` table); TIMED_OUT = the deadline passed while the job was queued or running.

| policy | tenant | submitted | rejected 429 (spread) | reasons | timed out short | timed out long |
|---|---|---|---|---|---|---|
| fifo | A | 394 | 12 (0–11) | max_accepted_jobs 11, tenant_max_accepted 1 | 0 | 0 |
| fifo | B | 96 | 1 (0–1) | max_accepted_jobs 1 | 1 | 0 |
| fifo | C | 82 | 4 (0–4) | max_accepted_jobs 4 | 0 | 0 |
| fair | A | 394 | 13 (0–11) | max_accepted_jobs 6, tenant_max_accepted 7 | 8 | 0 |
| fair | B | 96 | 0 (0–0) | – | 0 | 0 |
| fair | C | 82 | 4 (0–4) | max_accepted_jobs 4 | 0 | 0 |

## Share of processed work by tenant

Step-seconds = time a tenant held slots (`granted_at` → `released_at`). "Contention" = from the burst start to the end of recovery, when requests were queued. Configured weights are equal.

| policy | tenant | weight share | submitted share | step-s share (whole run) | step-s share (contention) | contention share seed spread |
|---|---|---|---|---|---|---|
| fifo | A | 33% | 69% | 67% | 60% | 58–62 % |
| fifo | B | 33% | 17% | 18% | 20% | 11–29 % |
| fifo | C | 33% | 14% | 15% | 21% | 9–31 % |
| fair | A | 33% | 69% | 67% | 59% | 57–63 % |
| fair | B | 33% | 17% | 18% | 21% | 11–29 % |
| fair | C | 33% | 14% | 15% | 20% | 8–32 % |

![share](share.png)

## Is the worker the bottleneck? Where does slot capacity go?

Dispatch = slot granted → the step activity claimed it (signal, workflow task, activity start). For every 1 s sample with queued requests: were all slots granted, were slots free only because every tenant with queued work was at TENANT_MAX_ACTIVE_STEPS (by design), or were slots free while an eligible request waited (scheduler pass + dispatch delay: the cost of a polling scheduler and signals)?

| policy | dispatch p50 (s) | dispatch p95 (s) (n) | seconds with a queue | all slots granted | free slots, queued tenants at their cap | free slots, eligible work queued |
|---|---|---|---|---|---|---|
| fifo | 0.17 | 0.36 (n=2281) | 1097 | 96% | 0% | 4% |
| fair | 0.17 | 0.33 (n=2275) | 1099 | 95% | 0% | 5% |

## Reproduce

```
make down && make up
make part3              # the reported results: 4 cells x 3 seeds (~4 h) -> results/part3_final/
                        #   refuses if results exist: FORCE=1 start over, RESUME=1 continue
make part3-pilot        # the pilot (+ the capacity calibration the final run reuses)
make part3-nocap-pilot  # the pilot without the per-tenant cap
make regression         # Parts 1-2 with the scheduler -> results/regression/
```
