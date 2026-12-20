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
