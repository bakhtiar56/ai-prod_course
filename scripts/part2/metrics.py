"""Aggregate Part 2 experiment results into results/part2/summary.md.

    python scripts/part2/metrics.py

Reads the CSVs written by scripts/part2/runner.py. All latencies come from Postgres timestamps
(one clock): events.received_at (API inserted the event row) -> events.applied_at (the activity that
recorded the transition caused by that event committed). Percentiles interpolate linearly between
order statistics; n is reported with each.
"""

from __future__ import annotations

import csv
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RESULTS = Path(os.environ.get("PART2_RESULTS_DIR") or ROOT / "results" / "part2")
if not RESULTS.is_absolute():
    RESULTS = ROOT / RESULTS
EXPS = ["e1_approval_on_time", "e1b_forced_approval", "e2_no_approval_timeout", "e3_duplicate_approve",
        "e4_late_approve", "e5_race", "e5b_same_task_precedence", "e6_restart_while_waiting"]
E6 = "e6_restart_while_waiting"
WORKER_DOWN = {E6: "E6 (approve after kill -9)", "e5b_same_task_precedence": "E5b (sent while no worker runs)"}
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}


def load(name: str) -> list[dict]:
    p = RESULTS / name
    if not p.is_file() or p.stat().st_size == 0:
        return []
    with open(p, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def num(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def ts(v: str) -> datetime | None:
    return datetime.fromisoformat(v) if v else None


def pct(values, q: float) -> float | None:
    xs = sorted(v for v in values if v is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def f(v, nd: int = 3) -> str:
    return "–" if v is None else f"{v:.{nd}f}"


def dist(xs: list[float], nd: int = 3) -> list[str]:
    xs = [x for x in xs if x is not None]
    return [f(pct(xs, 0.5), nd), f(pct(xs, 0.95), nd), f(max(xs) if xs else None, nd), str(len(xs))]


def table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def truthy(v) -> bool:
    return str(v).lower() == "true"


def main() -> int:
    jobs = {e: load(f"{e}_jobs.csv") for e in EXPS}
    events = {e: load(f"{e}_events.csv") for e in EXPS}
    trans = {e: load(f"{e}_transitions.csv") for e in EXPS}
    invalid = {e: load(f"{e}_invalid.csv") for e in EXPS}
    meta = {e: json.loads((RESULTS / f"{e}_meta.json").read_text()) for e in EXPS
            if (RESULTS / f"{e}_meta.json").is_file()}
    present = [e for e in EXPS if jobs[e]]
    if not present:
        print("no results in results/part2/ - run `make part2` first")
        return 1
    all_events = [ev | {"exp": e} for e in present for ev in events[e]]
    all_trans = [t | {"exp": e} for e in present for t in trans[e]]

    md = ["# Part 2 results: event-driven lifecycle", "",
          f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by `scripts/part2/metrics.py` "
          "from the raw CSVs in `results/part2/` (written by `scripts/part2/runner.py`).", "",
          "Setup: simulated LLM (0.3 s/call) and SDS store (0.05 s/call), one worker process, jobs created via "
          "`POST /jobs` with `require_approval=true` and driven only through the HTTP API (E6 also kills the "
          "worker with kill -9). Each experiment uses its own API process (port 8200), worker and task queue.", ""]

    # ------------------------------------------------------------------ overview
    md += ["## Overview", ""]
    rows = []
    for e in present:
        js = jobs[e]
        ok = sum(truthy(j["ok"]) for j in js)
        st = Counter(j.get("status") or "error" for j in js)
        rows.append([e, meta.get(e, {}).get("title", ""), len(js), f"{ok}/{len(js)}",
                     ", ".join(f"{k} {v}" for k, v in sorted(st.items())), meta.get(e, {}).get("concurrency", "")])
    md += [table(["experiment", "what", "runs", "verified", "final states", "parallel jobs"], rows), ""]

    # ------------------------------------------------------------------ headline metrics
    md += ["## Metrics", ""]
    lat: dict[str, list[float]] = {}
    lat6: dict[tuple[str, str], list[float]] = {}
    for ev in all_events:
        if ev["outcome"] == "accepted" and ev["applied_at"]:
            d = (ts(ev["applied_at"]) - ts(ev["received_at"])).total_seconds()
            if ev["exp"] in WORKER_DOWN:
                lat6.setdefault((WORKER_DOWN[ev["exp"]], ev["type"]), []).append(d)
            else:
                lat.setdefault(ev["type"], []).append(d)
    md += ["### Event receipt -> committed transition (s)", "",
           "`events.received_at` (row inserted by the API) to `events.applied_at` (set in the same DB transaction "
           "that inserts the `transitions` row the event caused). Only events that caused a transition. "
           "E6 and E5b are reported separately because no worker is running when their events arrive (by design). "
           "E6's approve includes the 10 s sticky-queue stall: the first task after a kill -9 is offered to the dead "
           "worker's queue. E5b's cancel waits for the worker restart.", ""]
    md += [table(["experiments", "event type", "p50", "p95", "max", "n"],
                 [["normal (E1, E1b, E2-E5)", k, *dist(v)] for k, v in sorted(lat.items())]
                 + [[e, k, *dist(v)] for (e, k), v in sorted(lat6.items())]
                 or [["–", "–", "–", "–", "–", "0"]]), ""]

    dup_api = sum(int(ev["delivery_count"]) - 1 for ev in all_events if ev["delivery_count"])
    dup_events = sum(1 for ev in all_events if ev["delivery_count"] and int(ev["delivery_count"]) > 1)
    late = Counter(ev["type"] for ev in all_events if ev["outcome"] == "late")
    rejected = Counter(ev["reason"].split(":")[0] for ev in all_events if ev["outcome"] == "rejected")
    superseded = sum(1 for ev in all_events if ev["outcome"] == "superseded")
    inv = sum(len(invalid[e]) for e in present)
    from_terminal = sum(1 for t in all_trans if t["from_status"] in TERMINAL)
    multi_terminal = sum(1 for e in present for j in jobs[e] if j.get("terminal_transitions")
                         and int(j["terminal_transitions"]) > 1)
    status_mismatch = 0
    last_to: dict[str, str] = {}
    for t in sorted(all_trans, key=lambda t: (t["job_id"], int(t["seq"]))):
        last_to[t["job_id"]] = t["to_status"]
    for e in present:
        for j in jobs[e]:
            if j.get("job_id") and last_to.get(j["job_id"]) != j["status"]:
                status_mismatch += 1
    e4_changed = sum(truthy(j.get("transitions_changed")) for j in jobs.get("e4_late_approve", []))
    stop = [num(j.get("cancel_to_step_stopped_s")) for j in jobs.get("e5_race", [])]
    stop = [x for x in stop if x is not None]

    forced_tr = [t for t in all_trans if t["to_status"] == "WAITING_EVENT" and t["cause"] == "approval_forced"]
    forced_by_exp = Counter(t["exp"] for t in forced_tr)
    waits = sum(1 for t in all_trans if t["to_status"] == "WAITING_EVENT")
    md += ["### Counters", "",
           table(["metric", "value", "must be"], [
               ["approval_forced (workflow overrode the agent's `finish`; `transitions.cause = approval_forced`)",
                f"{len(forced_tr)} of {waits} approval waits "
                f"({', '.join(f'{k} {v}' for k, v in sorted(forced_by_exp.items())) or 'none'})",
                "= number of high-hazard jobs where the agent said finish"],
               ["duplicate deliveries (sum of `events.delivery_count - 1`)",
                f"{dup_api} (on {dup_events} distinct event_ids)", "any; each answered with the original outcome"],
               ["late events (sent after the job was terminal or past the commit point)",
                f"{sum(late.values())} ({', '.join(f'{k} {v}' for k, v in sorted(late.items())) or 'none'})", "any"],
               ["rejected events (validator)",
                f"{sum(rejected.values())} ({', '.join(f'{k} {v}' for k, v in sorted(rejected.items())) or 'none'})",
                "any"],
               ["superseded (accepted by the validator, lost the race to cancel/deadline)", superseded, "any"],
               ["invalid transitions (`invalid_transitions` rows: trigger blocked an update of a terminal job)",
                inv, "0"],
               ["terminal-state changes (transitions out of a terminal state + jobs with >1 terminal transition "
                "+ E4 jobs whose transitions changed after late events)",
                from_terminal + multi_terminal + e4_changed, "0"],
               ["jobs whose `jobs.status` differs from their last `transitions.to_status`", status_mismatch, "0"],
           ]), ""]
    md += ["### Cancel -> processing stopped (s)", "",
           "E5 runs where the cancel reached an in-flight `draft_report` attempt: `events.received_at` of the "
           "cancel to `calls.ended_at` of the attempt (outcome `cancelled`). The heartbeat throttle is 1 s, so the "
           "cancel request reaches the activity at its next heartbeat.", "",
           table(["p50", "p95", "max", "n"], [dist(stop)]), ""]
    cancel_applied = lat.get("cancel", [])
    md += [f"Cancel -> CANCELLED committed (E1, E1b, E2-E5, from the latency table): p50 {f(pct(cancel_applied, .5))} s, "
           f"p95 {f(pct(cancel_applied, .95))} s (n={len(cancel_applied)}). This includes waiting for the in-flight "
           "activity to acknowledge the cancellation.", ""]

    # ------------------------------------------------------------------ per experiment
    md += ["## Experiments", ""]
    if jobs.get("e1_approval_on_time"):
        js = jobs["e1_approval_on_time"]
        md += ["### E1 approval on time", "",
               "Job reaches WAITING_EVENT; after 0.2–1.0 s of reviewer think time the approve is posted with the "
               "`approval_id` from `GET /jobs/{id}`.", "",
               table(["SUCCEEDED", "approve accepted", "one publication", "approve HTTP RTT p50 / p95 (s)"],
                     [[sum(j["status"] == "SUCCEEDED" for j in js), sum(j["approve_outcome"] == "accepted" for j in js),
                       sum(j["publications"] == "1" for j in js),
                       " / ".join(dist([num(j["approve_rtt_s"]) for j in js])[:2])]]), ""]
    if jobs.get("e1b_forced_approval"):
        js = jobs["e1b_forced_approval"]
        md += ["### E1b high-hazard job, agent says finish -> approval forced", "",
               "Amendment check. Real SDS store, `require_approval=false`, agent scripted to `finish` at its first "
               "decision (`SIM_DECIDE_SCRIPT=finish`). Chemicals rotate over formaldehyde, chloroform and "
               "`Methylene chloride`+acetone (an alias of dichloromethane). The job must still enter WAITING_EVENT "
               "(cause `approval_forced`), publish nothing until approved, then succeed. The same rule is tested in "
               "`tests/test_lifecycle.py::test_high_hazard_finish_is_overridden_approval_forced`.", "",
               table(["chemicals", "runs", "agent decisions", "approval_forced", "wait cause", "approval_reason",
                      "final", "publications"],
                     [[c, len(g), ", ".join(sorted({j["agent_decisions"] for j in g})),
                       sum(truthy(j["approval_forced"]) for j in g), ", ".join(sorted({j["wait_cause"] for j in g})),
                       "; ".join(sorted({j["approval_reason"] for j in g})), ", ".join(sorted({j["status"] for j in g})),
                       sum(int(j["publications"]) for j in g)]
                      for c in sorted({j.get("chemicals") for j in js if j.get("chemicals")})
                      for g in [[j for j in js if j.get("chemicals") == c]]]), ""]
    if jobs.get("e2_no_approval_timeout"):
        js = jobs["e2_no_approval_timeout"]
        md += ["### E2 no approval -> TIMED_OUT", "",
               "ttl 20 s; nobody approves. The deadline timer fires while the workflow waits.", "",
               table(["TIMED_OUT from WAITING_EVENT", "activities while waiting", "publications",
                      "transition `at` - deadline p50 / max (s)", "recorded - deadline p50 / max (s)"],
                     [[sum(j["status"] == "TIMED_OUT" for j in js),
                       sum(int(j["activity_calls_while_waiting"] or 0) for j in js),
                       sum(int(j["publications"] or 0) for j in js),
                       f"{f(pct([num(j['timed_out_after_deadline_s']) for j in js], .5))} / "
                       f"{f(max(num(j['timed_out_after_deadline_s']) for j in js))}",
                       f"{f(pct([num(j['timed_out_recorded_after_deadline_s']) for j in js], .5))} / "
                       f"{f(max(num(j['timed_out_recorded_after_deadline_s']) for j in js))}"]]), "",
               "`at` is `workflow.now()` of the task that applied the timeout; `recorded` is the DB commit time.", ""]
    if jobs.get("e3_duplicate_approve"):
        js = jobs["e3_duplicate_approve"]
        md += ["### E3 the same approve sent 3 times", "",
               "Same `event_id` three times, sequentially (odd runs) or concurrently with asyncio.gather (even runs).",
               "", table(["mode", "runs", "approve transitions (total)", "publications (total)",
                          "responses flagged duplicate", "delivery_count"],
                         [[m, len(g), sum(int(j["approve_transitions"]) for j in g), sum(int(j["publications"]) for j in g),
                           sum(int(j["duplicates_flagged"]) for j in g),
                           ", ".join(sorted({j["delivery_count"] for j in g}))]
                          for m in ("sequential", "concurrent") for g in [[j for j in js if j["mode"] == m]] if g]), "",
               "Every response carries the original outcome (`accepted`); exactly one WAITING_EVENT -> RUNNING "
               "transition and one publication per job.", ""]
    if jobs.get("e4_late_approve"):
        js = jobs["e4_late_approve"]
        md += ["### E4 approve after cancel / after timeout", "",
               "Even runs cancel the job in WAITING_EVENT; odd runs use ttl 30 s and let it time out while waiting. "
               "Then an approve and a reject with the (formerly valid) approval_id are posted.", "",
               table(["variant", "runs", "final state", "late approve -> HTTP / outcome", "late reject outcome",
                      "transitions changed", "publications"],
                     [[v, len(g), ", ".join(sorted({j["status"] for j in g})),
                       ", ".join(sorted({f"{j['late_approve_http']} / {j['late_approve_outcome']}" for j in g})),
                       ", ".join(sorted({j["late_reject_outcome"] for j in g})),
                       sum(truthy(j["transitions_changed"]) for j in g), sum(int(j["publications"]) for j in g)]
                      for v in ("after_cancel", "after_timeout") for g in [[j for j in js if j["variant"] == v]] if g]),
               ""]
    if jobs.get("e5_race"):
        js = jobs["e5_race"]
        md += ["### E5 race: draft completion + approve + cancel", "",
               "`draft_report` does its work and then is held (SIM_HOLD_STEP) until the runner inserts a release "
               "row, so its completion can be fired at a chosen instant. With the step held, the runner fires "
               "three actions with `asyncio.gather`: release (step completion), approve (with the approval_id the "
               "job *will* get: `{job_id}:approval:1`), and cancel. Run r uses ordering r mod 6 of the three "
               "actions and a gap of 0 / 0.3 / 1.0 / 2.0 s between them (plus 0–20 ms jitter), so the 24 "
               "combinations are each covered twice in 50 runs.", "",
               "Expected outcome by the race rule (read from the Temporal history of each run): SUCCEEDED iff the "
               "`publish` activity (commit point) was scheduled before the cancel signal; otherwise CANCELLED.", ""]
        n_s = sum(j.get("status") == "SUCCEEDED" for j in js)
        won = sorted({f"{j['planned_order'].replace('>', ' > ')} @ {j['gap_s']} s"
                      for j in js if j.get("status") == "SUCCEEDED"})
        md += [f"**Why {len(js) - n_s}/{n_s}:** every run sends a cancel, and cancel wins unless `publish`, the commit "
               f"point, has already started. Here that happened only when the step completed and the approve landed "
               f"on WAITING_EVENT well before the cancel ({'; '.join(won) or 'never'}).", ""]
        out = Counter((j.get("status"), j.get("approve_outcome"), j.get("cancel_outcome"),
                       j.get("draft_attempt_outcome")) for j in js)
        md += [table(["final state", "approve", "cancel", "draft attempt", "runs"],
                     [[*k, v] for k, v in sorted(out.items(), key=lambda kv: -kv[1])]), ""]
        by_gap = Counter((j.get("gap_s"), j.get("status")) for j in js)
        gaps = sorted({j.get("gap_s") for j in js}, key=lambda g: num(g) or 0)
        md += [table(["gap (s)", "SUCCEEDED", "CANCELLED", "other"],
                     [[g, by_gap[(g, "SUCCEEDED")], by_gap[(g, "CANCELLED")],
                       sum(v for (gg, s), v in by_gap.items() if gg == g and s not in ("SUCCEEDED", "CANCELLED"))]
                      for g in gaps]), ""]
        by_order = Counter((j.get("planned_order"), j.get("status")) for j in js)
        orders = sorted({j.get("planned_order") for j in js if j.get("planned_order")})
        md += [table(["fired order", "SUCCEEDED", "CANCELLED"],
                     [[o.replace(">", " > "), by_order[(o, "SUCCEEDED")], by_order[(o, "CANCELLED")]]
                      for o in orders]), ""]
        checks = [k for k in (js[0].keys() if js else []) if k.startswith("check_")]
        md += ["Rule checks (each run):", "",
               table(["check", "passed"], [[c.removeprefix("check_"), f"{sum(truthy(j[c]) for j in js)}/{len(js)}"]
                                           for c in checks]), "",
               f"Same workflow task held both the cancel and the draft result in "
               f"{sum(truthy(j.get('same_task_cancel_and_draft_result')) for j in js)} runs, and both the cancel "
               f"and the approve in {sum(truthy(j.get('same_task_cancel_and_approve')) for j in js)} runs.", ""]
    if jobs.get("e5b_same_task_precedence"):
        js = jobs["e5b_same_task_precedence"]
        md += ["### E5b approve + cancel in the same workflow task (forced)", "",
               "Job in WAITING_EVENT; the worker is killed; the approve is posted first (an Update, started in the "
               "background: it cannot complete without a worker), then after 1 s the cancel (a Signal, written to "
               "history at once); then the worker is started. Both events are pending when the new worker takes "
               "its first workflow task. Same task is proven per run: the approval validator and the cancel handler "
               "log `workflow.info().get_current_history_length()`, and the values must be equal.", "",
               table(["final", "runs", "approve sent first", "same workflow task", "approve -> outcome",
                      "validator saw cancel pending", "cancel", "WAITING->RUNNING transitions", "publications",
                      "cancel won"],
                     [[", ".join(sorted({j.get("status", "?") for j in js})), len(js),
                       sum(truthy(j.get("approve_sent_first")) for j in js),
                       sum(truthy(j.get("same_workflow_task")) for j in js),
                       ", ".join(f"{k} {v}" for k, v in sorted(Counter(
                           f"{j.get('approve_http')} {j.get('approve_outcome')}" for j in js).items())),
                       sum(truthy(j.get("validator_saw_cancel_pending")) for j in js),
                       ", ".join(sorted({j.get("cancel_outcome") or "?" for j in js})),
                       sum(int(j.get("approve_transitions") or 0) for j in js),
                       sum(int(j.get("publications") or 0) for j in js),
                       f"{sum(j.get('status') == 'CANCELLED' for j in js)}/{len(js)}"]]), "",
               "The SDK delivers the signal before the update inside one activation, so the validator already sees "
               "the pending cancel and rejects the approve as `late` (no history entry). Had it been accepted, the "
               "workflow would still resolve the pair with `cancel > approve` and answer `superseded` "
               "(unit test `test_race_precedence_rule`, workflow test "
               "`test_cancel_beats_approve_in_the_same_workflow_task`).", ""]
    if jobs.get("e6_restart_while_waiting"):
        js = jobs["e6_restart_while_waiting"]
        md += ["### E6 kill -9 while WAITING_EVENT, restart, approve", "",
               table(["run", "final", "approval_id unchanged", "deadline unchanged", "approve", "approve RTT (s)",
                      "kill -> worker ready (s)", "full replays on new worker", "publications"],
                     [[j["run"], j["status"], j["approval_id_unchanged"], j["deadline_unchanged"], j["approve_outcome"],
                       j["approve_rtt_s"], j["kill_to_worker_ready_s"], j["full_history_replays_on_new_worker"],
                       j["publications"]] for j in js]), "",
               "The approve RTT includes the sticky-queue timeout (10 s): the first workflow task after the kill "
               "is offered to the dead worker's sticky queue before it moves to the normal queue.", ""]

    md += ["## How to reproduce", "", "```", "make down && make up", "make part2        # E1, E1b, E2-E5, E5b, E6 + this summary",
           "```", "", "Raw data: `<exp>_jobs.csv` (one row per job), `<exp>_events.csv`, `<exp>_transitions.csv`, "
           "`<exp>_calls.csv`, `<exp>_invalid.csv`, `<exp>_meta.json`, logs in `logs/<exp>/`.", ""]
    (RESULTS / "summary.md").write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {RESULTS / 'summary.md'}")
    bad = inv + from_terminal + multi_terminal + e4_changed + status_mismatch
    failed = sum(1 for e in present for j in jobs[e] if not truthy(j["ok"]))
    if bad or failed:
        print(f"FAILED: {failed} unverified runs, {bad} invariant violations")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
