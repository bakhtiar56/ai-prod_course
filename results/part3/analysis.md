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
one full step: about 10 s if those were long steps (see the bound below).

The worker is not the limit:

* dispatch (grant → the step activity claims its lease) has p50 0.18 s and p95 0.4 s;
* free slots with eligible work queued occurred in only 3–4% of queued seconds, which is the 50 ms scheduler
  pass plus signal and workflow-task latency;
* the worker's `max_concurrent_activities` (100) is far above the cap of 4.

### FIFO vs fair on the same job stream

Each seed produces the same arrival stream under both policies, and the pool resources are the same.

* **Light tenants gain most from fair.** B's p95 queue wait per job fell from 50 s to 15 s (short) and from
  27 s to 8 s (long). Per step, B's maximum slot wait fell from 19.5 s to 7 s.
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
