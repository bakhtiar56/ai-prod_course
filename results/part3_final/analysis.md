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
