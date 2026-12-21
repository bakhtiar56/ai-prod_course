# Part 3 results: backpressure and fair scheduling

Generated 2026-12-21T14:10:08+00:00 by `scripts/part3/metrics.py` from `results/part3_final/cap/runs.json` and `results/part3_final/cap/runs/*.csv` (written by `scripts/part3/loadgen.py`).

## Setup

* Host: Windows-10-10.0.19045-SP0, 4 logical CPUs, Python 3.11.0; Temporal, Postgres and the mock registry in Docker; one API, one worker and one scheduler process per run, each run on its own task queue (pool). The cells ran one after another (`results/part3_final/run.log`, local time); each took 19.1–19.2 min. The run paused 35 min between cap_fifo_s33 (done 00:58) and cap_fair_s33 (start 01:33). The pause fell between cells (no run was in progress) and every cell's own duration is normal, so no measurement was affected; most likely the laptop slept or the console window was paused.
* Slots: GLOBAL_MAX_ACTIVE_STEPS=4, TENANT_MAX_ACTIVE_STEPS=2, equal tenant weights, scheduler pass every 50 ms, lease 30 s. Admission: MAX_ACCEPTED_JOBS=30, TENANT_MAX_ACCEPTED=20 (429 + Retry-After 5 s; a rejected job is not resubmitted).
* Workload: tenants A:B:C = 4:1:1 by submission rate; classes short (each slot step ≈ 1 s) 75% / long (≈ 10 s) 25%; a job has 4 slot steps (fetch_sds, extract, agent_decide, draft_report; 5 with approval) plus publish, which needs no slot. 10% of jobs need approval, given 15 s after they start waiting. Deadlines: short 150 s, long 300 s after creation (queue time counts).
* Calibration (`calibration.json`): 16 jobs at once; mean slot hold short 1.373 s, long 10.268 s; slot utilization with a backlog 96% (measured with TENANT_MAX_ACTIVE_STEPS=2); capacity C = cap × utilization / slot-s per job = **0.262 jobs/s**.
* Phases (Poisson arrivals, seeded; the stream depends only on the seed): steady 0.6 C for 800 s; burst 2 C for 60 s; recovery 0.3 C for 270 s (all phases fixed, so every policy and cap setting gets the byte-identical arrival list per seed: its SHA-256 is in runs.json). Seeds [11, 22, 33], policies ['fifo', 'fair'].

## Runs

| run | submitted | accepted | rejected (429) | succeeded | timed out | failed/cancelled | unfinished | duration (s) | max active total / per tenant | slots held while WAITING_EVENT | slots left over | burst backlog cleared after (s) | stream sha256 | checks ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| fifo_s11 | 193 | 175 | 18 | 167 | 8 | 0 | 0 | 1116 | 4 / 2 | 0 | 0 | 211 | 3d370c6c435d | yes |
| fair_s11 | 193 | 174 | 19 | 163 | 11 | 0 | 0 | 1116 | 4 / 2 | 0 | 0 | 171 | 3d370c6c435d | yes |
| fifo_s22 | 189 | 180 | 9 | 180 | 0 | 0 | 0 | 1133 | 4 / 2 | 0 | 0 | 85 | 6b3352fe941c | yes |
| fair_s22 | 189 | 180 | 9 | 179 | 1 | 0 | 0 | 1134 | 4 / 2 | 0 | 0 | 101 | 6b3352fe941c | yes |
| fifo_s33 | 190 | 178 | 12 | 177 | 1 | 0 | 0 | 1120 | 4 / 2 | 0 | 0 | 98 | 0b599e19f621 | yes |
| fair_s33 | 190 | 175 | 15 | 172 | 3 | 0 | 0 | 1120 | 4 / 2 | 0 | 0 | 132 | 0b599e19f621 | yes |

"Burst backlog cleared" = first moment after the burst end with no slot request queued (* = only after the recovery phase had ended).

**Caps never exceeded:** the maximum number of simultaneously granted slots (from `slot_requests.granted_at`/`released_at`) is 4 (cap 4) and per tenant 2 (cap 2) over all runs. No job in WAITING_EVENT held a slot (no slot interval overlaps a WAITING_EVENT interval), and no slot was left pending or granted after a run.

## Waiting time by tenant and class

**Queue wait per job (s)** = sum over the job's slot requests of `granted_at − requested_at` (time spent waiting for a slot), succeeded jobs, 3 seeds pooled. Groups with fewer than 20 completed jobs are flagged: their p95 is close to their maximum.

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 33.7 | 116.9 (n=258) | 110.9–123.9 | 38.6 | 124.9 (n=253) | 106.3–127.9 |
| A | long | 45.5 | 177.7 (n=95) | 91.9–188.9 | 46.7 | 157.8 (n=90) | 98.2–165.9 |
| B | short | 0.2 | 70.8 (n=66) | 26.7–77.4 | 0.2 | 33.2 (n=65) | 21.7–48.3 |
| B | long | 0.2 | 68.4 (n=28) | 11.5–79.3 | 0.2 | 56.3 (n=28) | 8.6–57.7 |
| C | short | 0.2 | 49.7 (n=53) | 12.2–70.3 | 0.1 | 28.7 (n=55) | 10.2–52.2 |
| C | long | 6.5 | 74.4 (n=24) | 12.1–82.3 | 0.9 | 34.6 (n=23) | 2.9–42.6 |

**End-to-end time (s)** = `created_at` → SUCCEEDED, minus the time spent WAITING_EVENT for approval (constant 15 s by design), succeeded jobs, pooled:

| tenant | class | FIFO p50 | FIFO p95 (n) | FIFO p95 seed spread | fair p50 | fair p95 (n) | fair p95 seed spread |
|---|---|---|---|---|---|---|---|
| A | short | 41.8 | 124.9 (n=258) | 119.0–131.9 | 47.5 | 133.0 (n=253) | 114.2–136.4 |
| A | long | 90.6 | 219.8 (n=95) | 136.4–232.3 | 92.7 | 201.5 (n=90) | 151.4–211.6 |
| B | short | 8.6 | 78.9 (n=66) | 34.2–85.4 | 9.2 | 41.8 (n=65) | 31.5–58.2 |
| B | long | 48.8 | 116.3 (n=28) | 57.0–123.6 | 46.6 | 101.9 (n=28) | 56.6–108.7 |
| C | short | 8.0 | 57.2 (n=53) | 19.4–78.9 | 8.1 | 37.0 (n=55) | 17.6–59.9 |
| C | long | 49.2 | 116.8 (n=24) | 57.0–126.5 | 46.7 | 81.6 (n=23) | 48.0–87.8 |

**Queue wait per job by the phase the job arrived in (s)**, succeeded jobs, pooled. The long steady phase dominates the pooled tables above; this one keeps the burst and recovery arrivals visible. Small groups (burst, recovery) are flagged.

| arrival phase | tenant | class | fifo p50 | fifo p95 (n) | fair p50 | fair p95 (n) |
|---|---|---|---|---|---|---|
| steady | A | short | 31.5 | 118.0 (n=206) | 38.2 | 125.6 (n=199) |
| steady | A | long | 35.4 | 109.4 (n=76) | 40.9 | 122.0 (n=77) |
| steady | B | short | 0.2 | 25.8 (n=44) | 0.2 | 20.9 (n=44) |
| steady | B | long | 0.2 | 12.0 (n=21) | 0.1 | 11.6 (n=21) |
| steady | C | short | 0.1 | 27.0 (n=36) | 0.1 | 18.9 (n=36) |
| steady | C | long | 0.2 | 12.8 (n=16, < 20: indicative) | 0.2 | 6.1 (n=16, < 20: indicative) |
| burst | A | short | 83.5 | 107.5 (n=24) | 107.2 | 121.2 (n=23) |
| burst | A | long | 171.0 | 189.8 (n=14, < 20: indicative) | 158.6 | 170.6 (n=9, < 20: indicative) |
| burst | B | short | 51.1 | 78.7 (n=17, < 20: indicative) | 14.7 | 52.5 (n=16, < 20: indicative) |
| burst | B | long | 61.4 | 80.9 (n=5, < 20: indicative) | 54.6 | 57.8 (n=5, < 20: indicative) |
| burst | C | short | 8.9 | 70.9 (n=9, < 20: indicative) | 16.2 | 57.7 (n=11, < 20: indicative) |
| burst | C | long | 54.2 | 83.5 (n=6, < 20: indicative) | 28.1 | 45.0 (n=5, < 20: indicative) |
| recovery | A | short | 5.6 | 70.9 (n=28) | 14.2 | 117.7 (n=31) |
| recovery | A | long | 38.6 | 59.0 (n=5, < 20: indicative) | 26.4 | 60.8 (n=4, < 20: indicative) |
| recovery | B | short | 0.0 | 0.2 (n=5, < 20: indicative) | 0.0 | 1.9 (n=5, < 20: indicative) |
| recovery | B | long | 25.6 | 48.5 (n=2, < 20: indicative) | 8.8 | 16.5 (n=2, < 20: indicative) |
| recovery | C | short | 0.0 | 23.7 (n=8, < 20: indicative) | 0.0 | 10.1 (n=8, < 20: indicative) |
| recovery | C | long | 26.2 | 34.7 (n=2, < 20: indicative) | 1.2 | 1.7 (n=2, < 20: indicative) |

Per slot request (one step), all granted requests, pooled:

| policy | tenant | class | slot wait p50 (s) | p95 (s) (n) | max (s) |
|---|---|---|---|---|---|
| fifo | A | short | 8.59 | 33.35 (n=1093) | 62.4 |
| fifo | A | long | 10.67 | 46.61 (n=391) | 57.8 |
| fifo | B | short | 0.05 | 20.04 (n=271) | 31.6 |
| fifo | B | long | 0.04 | 22.02 (n=116) | 30.9 |
| fifo | C | short | 0.03 | 13.35 (n=213) | 22.4 |
| fifo | C | long | 0.14 | 22.09 (n=97) | 25.2 |
| fair | A | short | 9.81 | 35.39 (n=1093) | 83.8 |
| fair | A | long | 11.67 | 35.21 (n=371) | 76.3 |
| fair | B | short | 0.05 | 10.64 (n=267) | 27.3 |
| fair | B | long | 0.04 | 12.04 (n=116) | 25.1 |
| fair | C | short | 0.03 | 9.60 (n=221) | 22.8 |
| fair | C | long | 0.05 | 11.64 (n=93) | 17.7 |

![p95 queue wait](wait_p95.png)

## Starvation signs: maximum wait and oldest queued request

| policy | seed | max slot wait A (s) | max B | max C | oldest queued age: steady (s) | burst | recovery |
|---|---|---|---|---|---|---|---|
| fifo | 11 | 62.4 | 31.6 | 25.2 | 38.8 | 47.8 | 61.6 |
| fifo | 22 | 39.4 | 11.8 | 8.0 | 38.8 | 23.7 | 27.0 |
| fifo | 33 | 36.5 | 22.4 | 22.4 | 36.2 | 25.4 | 28.8 |
| fair | 11 | 83.8 | 27.3 | 22.8 | 45.2 | 49.3 | 82.9 |
| fair | 22 | 32.3 | 11.0 | 9.0 | 31.6 | 30.8 | 28.7 |
| fair | 33 | 42.2 | 15.3 | 11.5 | 35.6 | 37.0 | 42.1 |

## Queue length and active steps over time

![fifo](timeline_fifo.png)
![fair](timeline_fair.png)

## Throughput: completed jobs per second by phase

Mean over seeds (spread). Capacity C = 0.262 jobs/s. "tail" = after the recovery phase until the last job finished.

| policy | steady | burst | recovery | tail | succeeded jobs per run |
|---|---|---|---|---|---|
| fifo | 0.149 (0.136–0.157) | 0.205 (0.067–0.300) | 0.158 (0.137–0.185) | 0.105 (0.000–0.316) | 174.7 (167–180) |
| fair | 0.147 (0.132–0.157) | 0.200 (0.100–0.317) | 0.152 (0.133–0.174) | 0.164 (0.000–0.491) | 171.3 (163–179) |

## Cost of the overload policy: rejected and deadline-expired jobs

Totals over the 3 seeds (per-seed spread). Rejections come from admission control (`admissions` table); TIMED_OUT = the deadline passed while the job was queued or running.

| policy | tenant | submitted | rejected 429 (spread) | reasons | timed out short | timed out long |
|---|---|---|---|---|---|---|
| fifo | A | 394 | 32 (9–13) | max_accepted_jobs 15, tenant_max_accepted 17 | 9 | 0 |
| fifo | B | 96 | 2 (0–2) | max_accepted_jobs 2 | 0 | 0 |
| fifo | C | 82 | 5 (0–5) | max_accepted_jobs 5 | 0 | 0 |
| fair | A | 394 | 36 (9–16) | max_accepted_jobs 13, tenant_max_accepted 23 | 15 | 0 |
| fair | B | 96 | 3 (0–3) | max_accepted_jobs 3 | 0 | 0 |
| fair | C | 82 | 4 (0–3) | max_accepted_jobs 4 | 0 | 0 |

## Share of processed work by tenant

Step-seconds = time a tenant held slots (`granted_at` → `released_at`). "Contention" = from the burst start to the end of recovery, when requests were queued. Configured weights are equal.

| policy | tenant | weight share | submitted share | step-s share (whole run) | step-s share (contention) | contention share seed spread |
|---|---|---|---|---|---|---|
| fifo | A | 33% | 69% | 66% | 60% | 57–61 % |
| fifo | B | 33% | 17% | 19% | 21% | 10–30 % |
| fifo | C | 33% | 14% | 15% | 19% | 10–33 % |
| fair | A | 33% | 69% | 65% | 57% | 53–62 % |
| fair | B | 33% | 17% | 19% | 22% | 11–29 % |
| fair | C | 33% | 14% | 16% | 20% | 9–32 % |

![share](share.png)

## Is the worker the bottleneck? Where does slot capacity go?

Dispatch = slot granted → the step activity claimed it (signal, workflow task, activity start). For every 1 s sample with queued requests: were all slots granted, were slots free only because every tenant with queued work was at TENANT_MAX_ACTIVE_STEPS (by design), or were slots free while an eligible request waited (scheduler pass + dispatch delay: the cost of a polling scheduler and signals)?

| policy | dispatch p50 (s) | dispatch p95 (s) (n) | seconds with a queue | all slots granted | free slots, queued tenants at their cap | free slots, eligible work queued |
|---|---|---|---|---|---|---|
| fifo | 0.18 | 0.37 (n=2181) | 2332 | 32% | 65% | 3% |
| fair | 0.18 | 0.38 (n=2161) | 2314 | 27% | 70% | 3% |

## Interpretation (final run)

### What was run

* **Cells:** 4, policy (FIFO, fair) × per-tenant cap (TENANT_MAX_ACTIVE_STEPS=2, or 4 = no per-tenant cap).
* **Runs:** 3 seeds each, all 12 run one after another (`make part3`).
* **Phases:** steady 0.6 C for 800 s, burst 2 C for 60 s, recovery 0.3 C for a fixed 270 s.
* **Capacity:** C = 0.262 jobs/s, reused from the pilot calibration.
* **Job streams:** every cell got the byte-identical arrival list per seed (SHA-256 per seed in `runs.json`;
  `scripts/part3/ablation.py` refuses to build its table otherwise).
* **Run timing:** each cell took 19.1–19.2 min. The overnight run paused 35 min between two cells, after
  cap·FIFO·seed 33 finished at 00:58 and before cap·fair·seed 33 started at 01:33, most likely because the
  laptop slept or the console window was paused. No run was in progress, so no measurement was affected.
* **Burst backlog:** in every run it cleared before recovery ended (46–211 s after the burst; recovery is
  270 s).
* **Unchanged from the pilot:** A at 4× B and C, 25% long jobs, step durations, deadlines and admission limits.

**The pilot.** The first run is kept unchanged in `results/part3_pilot/` and `results/part3_nocap_pilot/`.
That run had 3 seeds, a 75 s steady phase and a recovery cut when the queue drained. Its smallest groups had
only 3–12 jobs. Where the two runs disagree, the final run is the one to trust: it has 4–10× the sample in the
small groups and identical streams in all cells. The last subsection lists every pilot conclusion and whether
it held.

**Sample sizes.** All six tenant × class groups have n ≥ 20 completed jobs pooled over the 3 seeds in all four
cells. The smallest are C·long (n=23–24) and B·long (n=27–28); A·short has n=253–284. The per-arrival-phase
table splits jobs by when they arrived, and its burst and recovery groups are small (n=1–45). They are flagged
there and only indicative. Most jobs arrive in the 800 s steady phase, so the pooled p95s mix steady-state and
burst waiting. The per-arrival-phase table shows the burst separately.

**The worker is not the bottleneck:**

* dispatch (grant → the step claims its slot) has p50 0.17–0.18 s and p95 0.33–0.38 s;
* free slots while eligible work was queued occurred in only 3–5% of queued seconds;
* cells ran one at a time, so the policies did not compete for the CPU.

## Ablation: policy × per-tenant cap

Policy × per-tenant cap. The same 3 seeds, the same seeded arrival stream (from the same calibrated capacity) and the same global cap of 4 in all four columns; "no cap" = TENANT_MAX_ACTIVE_STEPS=4. All phases have fixed lengths, so every column gets the byte-identical arrival list per seed (checked by hash below; the script refuses to build this table otherwise). Waits are per succeeded job (sum of its slot waits), pooled over the 3 seeds, p95 with n; groups with fewer than 20 completed jobs are flagged "indicative". Throughput = mean over seeds (spread). Idle slots = 1 s samples with requests queued and fewer than 4 slots granted. Share = step-seconds from the burst start to the end of recovery; configured weights are equal (33% each).

| metric | FIFO · cap 2 | fair · cap 2 | FIFO · no cap (4) | fair · no cap (4) |
|---|---|---|---|---|
| p95 queue wait A·short (s) | 116.9 (n=258) | 124.9 (n=253) | 75.9 (n=284) | 71.3 (n=275) |
| p95 queue wait A·long (s) | 177.7 (n=95) | 157.8 (n=90) | 93.0 (n=98) | 129.1 (n=98) |
| p95 queue wait B·short (s) | 70.8 (n=66) | 33.2 (n=65) | 77.3 (n=67) | 56.3 (n=68) |
| p95 queue wait B·long (s) | 68.4 (n=28) | 56.3 (n=28) | 109.8 (n=27) | 60.7 (n=28) |
| p95 queue wait C·short (s) | 49.7 (n=53) | 28.7 (n=55) | 60.0 (n=54) | 18.3 (n=54) |
| p95 queue wait C·long (s) | 74.4 (n=24) | 34.6 (n=23) | 109.3 (n=24) | 25.8 (n=24) |
| max job queue wait A (s) | 191.3 | 172.4 | 127.2 | 140.5 |
| max job queue wait B (s) | 83.8 | 64.9 | 124.7 | 85.0 |
| max job queue wait C (s) | 85.4 | 63.2 | 123.3 | 31.0 |
| max slot wait per step A (s) | 62.4 | 83.8 | 38.2 | 67.6 |
| max slot wait per step B (s) | 31.6 | 27.3 | 38.0 | 27.7 |
| max slot wait per step C (s) | 25.2 | 22.8 | 36.5 | 16.1 |
| throughput steady (jobs/s) | 0.149 (0.136–0.157) | 0.147 (0.132–0.157) | 0.162 (0.156–0.165) | 0.162 (0.156–0.166) |
| throughput burst (jobs/s) | 0.205 (0.067–0.300) | 0.200 (0.100–0.317) | 0.172 (0.067–0.267) | 0.183 (0.050–0.283) |
| throughput recovery (jobs/s) | 0.158 (0.137–0.185) | 0.152 (0.133–0.174) | 0.164 (0.148–0.181) | 0.153 (0.126–0.178) |
| throughput tail (jobs/s) | 0.105 (0.000–0.316) | 0.164 (0.000–0.491) | 0.123 (0.000–0.369) | 0.129 (0.000–0.386) |
| succeeded jobs, 3 seeds (per seed) | 524 (167–180) | 514 (163–179) | 554 (176–190) | 547 (170–190) |
| run duration (s) | 1123 (1116–1133) | 1123 (1116–1134) | 1123 (1116–1133) | 1123 (1116–1133) |
| seconds with a queue (3 seeds) | 2332 | 2314 | 1097 | 1099 |
| …all slots granted | 32% | 27% | 96% | 95% |
| …idle slots while work queued | 68% | 73% | 4% | 5% |
| …of which: queued tenants at their cap | 65% | 70% | 0% | 0% |
| rejected 429 (total) | 39 | 43 | 17 | 17 |
| …tenant A | 32 | 36 | 12 | 13 |
| …tenant B | 2 | 3 | 1 | 0 |
| …tenant C | 5 | 4 | 4 | 4 |
| deadline expired (short / long) | 9 / 0 | 15 / 0 | 1 / 0 | 8 / 0 |
| …by tenant | A 9, B 0, C 0 | A 15, B 0, C 0 | A 0, B 1, C 0 | A 8, B 0, C 0 |
| share of step-s, contention: A | 60% | 57% | 60% | 59% |
| share of step-s, contention: B | 21% | 22% | 20% | 21% |
| share of step-s, contention: C | 19% | 20% | 21% | 20% |
| burst backlog cleared after (s, per seed) | 211, 85, 98 | 171, 101, 132 | 116, 50, 132 | 124, 46, 135 |
| submitted jobs, 3 seeds | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) |
| submitted share | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% |
| max active total / per tenant | 4 / 2 | 4 / 2 | 4 / 4 | 4 / 4 |
| all run checks ok | yes | yes | yes | yes |

Stream check: every column ran each seed on the same arrival list (SHA-256 per seed: 11 `3d370c6c435d`, 22 `6b3352fe941c`, 33 `0b599e19f621`).

### What the per-tenant cap contributes: isolation, paid for with idle slots

The cap keeps the heavy tenant A from holding more than 2 of the 4 slots. This matters most under FIFO.
FIFO hands out slots in request order and every job re-queues for each step, so without the cap A's backlog
takes slots in proportion to its volume. Under FIFO, removing the cap made light tenants' long jobs wait about
1.5× longer: B·long p95 went from 68 s to 110 s and C·long from 74 s to 109 s. The effect is smaller for short
jobs: B·short went from 71 s to 77 s and C·short from 50 s to 60 s.

The cost of the cap is large and appears in every column:

* **Idle slots:** with requests queued, slots sat idle 68–73% of the time with the cap and 4–5% without it.
  With the cap, A was at its limit while 2 slots were free.
* **Longer waits for A:** A·short p95 117–125 s vs 71–76 s; A·long 158–178 s vs 93–129 s.
* **More missed deadlines:** 9 vs 1 under FIFO and 15 vs 8 under fair.
* **More rejections:** 39–43 vs 17 429s. A's jobs stay in the system longer, so the pool-wide
  `MAX_ACCEPTED_JOBS=30` fills up, and that also turns away B and C (7 of their jobs in each capped cell vs 4–5 without the cap).
* **Fewer completions:** 514–524 jobs vs 547–554.

The cap therefore buys isolation, and it buys it from the heavy tenant and from total throughput.

### What the policy contributes: fairness between tenants

Fair gives the next slot to the tenant with the lowest weighted usage among those with queued work. Under
both cap settings it cut the light tenants' waits substantially:

| Group | With the cap: FIFO → fair | Without the cap: FIFO → fair |
|---|---|---|
| B·short p95 | 71 s → 33 s | 77 s → 56 s |
| C·short p95 | 50 s → 29 s | 60 s → 18 s |
| C·long p95 | 74 s → 35 s | 109 s → 26 s |
| B·long p95 | 68 s → 56 s | 110 s → 61 s |

Per-step waits, with n of about 100–280 per group, point the same way: B·short p95 slot wait 20.0 s → 10.6 s
with the cap and 23.5 s → 18.3 s without it.

* **The cost falls on A.** A's missed deadlines rise from 9 to 15 with the cap and from 1 to 8 without it, all
  of them A's short jobs. A·long p95 moves 178 s → 158 s with the cap but 93 s → 129 s without it.
* **Throughput per phase and completions are the same** within the seed spread.
* **Aggregate shares are almost unchanged.** In every cell, during contention, A held 57–60% of the
  step-seconds, B 20–22% and C 19–21%. B and C never demanded their equal-weight third, so fairness changes
  who goes first, not how the total is split. A ends up below its 69% submitted share because part of its
  excess was rejected or ran after the contention window.

### Together

Under FIFO the cap is the only thing protecting light tenants. Under fair, the policy already provides most
of that protection, and removing the cap:

* improves C (C·short p95 29 s → 18 s, C·long 35 s → 26 s);
* leaves B·long about the same (56 s → 61 s) but worsens B·short (33 s → 56 s);
* shortens A's short-job waits (A·short 125 s → 71 s), while A·long gets somewhat faster (158 s → 129 s), A has
  fewer missed deadlines (15 → 8) and fewer jobs are rejected (43 → 17);
* cuts idle slots from 73% to 5% of queued time.

For this workload, fair without a hard per-tenant cap is the better trade overall. A cap is worth keeping
only for a hard bound on one tenant's slot use, for example when a tenant must never take the whole pool. A
cap between the two (3 of 4) was not measured.

### The limit of step-boundary scheduling for short jobs

Slots are granted only between steps; a running step is never preempted. When a light tenant has one request
queued and is below its share, that request waits at most until the next step ends anywhere in the pool. That
is up to about one long step (≈ 10.3 s measured hold), plus a scheduler pass of 50 ms or less and dispatch
(p95 ≈ 0.4 s).

The final run shows that this bound applies only to a tenant's first queued request. B and C sometimes had
several jobs queued at once (their burst arrivals are Poisson, so some come close together). Their later requests
then wait behind their own earlier ones, and when all three tenants have work queued, each tenant gets only
its round-robin share of grants. The longest single-step waits under fair were therefore 16–28 s for B and C,
not 10 s; per-step p95 was 5.6–18.3 s.

A job also requests a slot for each of its 4 steps, so a short job can be delayed at several step boundaries.
Releasing after every step is what lets jobs interleave, and it is why a job in WAITING_EVENT holds nothing:
no slot overlapped a WAITING_EVENT interval in any of the 12 runs.

The price is overhead: about 0.3–0.6 s per step for request, grant, signal and release, which is why a short
step holds its slot for 1.37 s to do about 1 s of work. Short jobs could be helped by reserving a slot for
the short class, or by splitting long steps. Preemption would mean paying for a cut-off LLM call again.

### Priorities

The load generator gives every job the same priority, so these runs compare policies only. Priorities work
within a tenant: `effective_priority = priority + age / SCHED_AGING_S`, and a unit test shows aging lifting an
old low-priority request above newer high-priority ones. A higher priority shortens a job's own wait at the
expense of the same tenant's other jobs. Aging bounds that extra delay at about `Δpriority × SCHED_AGING_S`
(30 s per level), so nothing starves. Across tenants the stride order decides, so one tenant's priorities
cannot push another tenant back.

### Sustained overload

Overload is bounded at three points:

* **Admission** bounds the number of accepted non-terminal jobs. The tenant limit catches the heavy tenant
  (`TENANT_MAX_ACCEPTED`: 1–23 of A's rejections per cell). The pool-wide limit catches everyone once the
  pool is full (`MAX_ACCEPTED_JOBS`: the rest of A's, plus 0–5 each for B and C). Clients get 429 with
  `Retry-After` instead of an ever-growing queue.
* **Deadlines** end jobs that wait longer than their budget, at most 15 of A's 394 jobs per cell. The job's
  queued request is withdrawn, so it stops consuming capacity.
* **The caps** limit how many slots any one tenant can take.

After a 2 C burst, every cell's backlog cleared within 46–211 s while recovery load continued. No slot was
left pending or granted after any run. No lease was reclaimed, because no worker died; lease reclaim is
covered by `test_lease_reclaimed_after_worker_dies_and_no_slot_is_lost`.

### Pilot conclusions: which held and which flipped

| # | Pilot conclusion (`results/part3_pilot/analysis.md`) | Final run | Verdict |
|---|---|---|---|
| 1 | Caps never exceeded; no slot held while WAITING_EVENT; no slot leaked | Same in all 12 runs | **holds** |
| 2 | The per-tenant cap is not work-conserving: idle slots 67–73% (cap) vs 8–13% (no cap) of queued time | 68–73% vs 4–5% | **holds** |
| 3 | Fair cuts light tenants' waits under the cap | B·short 71 → 33 s, C·long 74 → 35 s | **holds** |
| 4 | C gains less from fair than B (C·short 55 → 50 s) | C gains as much or more (C·short 50 → 29 s, C·long 74 → 35 s) | **flipped** |
| 5 | Under the cap A is roughly unchanged by the policy | A·short 117 vs 125 s, A·long 178 vs 158 s (mixed directions) | **holds** |
| 6 | Fair costs A more missed deadlines (10 vs 6; called noise) | 15 vs 9 (cap), 8 vs 1 (no cap): now consistent | **holds**, now consistent across cap settings |
| 7 | Shares follow demand, not the equal weights; same under both policies | Same under both policies; A 57–60% vs 69% submitted, B and C above their submitted share | **holds** (A's share now below its submitted share) |
| 8 | Throughput per phase is the same for FIFO and fair | Same within spread | **holds** |
| 9 | Without the cap, FIFO loses isolation for light tenants (B·short 50 → 97 s) | Long jobs: B·long 68 → 110 s, C·long 74 → 109 s; short jobs only slightly (71 → 77 s, 50 → 60 s) | **holds**, weaker for short jobs |
| 10 | FIFO without the cap has the most missed deadlines (13, including B and C) and the fewest completions; removing the cap raises rejections | FIFO without the cap has the fewest missed deadlines (1) and the most completions (554); rejections fall without the cap (17 vs 39–43) | **flipped** |
| 11 | With the cap all rejections were A's (tenant limit); B and C were rejected only without the cap | B and C are rejected in all four cells (pool-wide limit), more with the cap | **flipped** |
| 12 | Fair without the cap protects light tenants about as well as fair with it (B·short 20 vs 15 s) | C better without the cap, B·long similar, B·short worse (56 vs 33 s) | **partly holds** |
| 13 | Fair without the cap is best on almost everything, including the fewest missed deadlines | Best on idle slots, C's waits and A·short; but FIFO without the cap has fewer missed deadlines (1 vs 8) and lower A·long (93 vs 129 s) | **partly flipped** |
| 14 | Under fair, light tenants' slot waits stay within about one long step (max 7–10 s) | Max 16–28 s: the bound holds only for a tenant's first queued request | **flipped** |
| 15 | The worker is not the bottleneck | Dispatch p50 0.17–0.18 s; 3–5% eligible-idle | **holds** |

Every structural conclusion held (#1–3, 5, 7, 8, 15). The cap buys isolation at the cost of idle slots, and
the policy decides who waits. The conclusions that flipped (#4, 10, 11, 14) or partly flipped (#12, 13) all
rested on the pilot's small groups (3–12 jobs) or on one heavy pilot seed. Missed deadlines and rejections
are small counts (at most 15 and 43 out of 572 jobs per cell), so their ranking between cells is the least
stable result. The recommendation also changed: the pilot favoured fair without a cap on almost every
measure. The final run still prefers it overall, but shows that it costs B's short jobs and A some deadlines.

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
make part3              # the reported results: 4 cells x 3 seeds (~4 h) -> results/part3_final/
                        #   refuses if results exist: FORCE=1 start over, RESUME=1 continue
make part3-pilot        # the pilot (+ the capacity calibration the final run reuses)
make part3-nocap-pilot  # the pilot without the per-tenant cap
make regression         # Parts 1-2 with the scheduler -> results/regression/
```
