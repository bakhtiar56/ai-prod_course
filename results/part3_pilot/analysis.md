## Interpretation (pilot)

> **Pilot.** This is the first Part 3 run (3 seeds, steady phase 75 s, recovery cut when the queue drained), kept unchanged as the pilot; paths were updated when it was moved here. The final run (steady 800 s, fixed 270 s recovery, identical streams per seed in every cell, n ≥ 20 per tenant × class) is in `results/part3/` and `results/part3_nocap/`; its analysis compares with this pilot.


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

