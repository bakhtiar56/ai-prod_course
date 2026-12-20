"""Aggregate Part 1 experiment results into results/part1/summary.md.

    python scripts/part1/metrics.py          (PRICE_PER_1K_TOKENS=0.5 to add a cost column)

Reads <scenario>_runs.csv / _calls.csv / _meta.json written by runner.py. Percentiles use linear
interpolation between order statistics (numpy's default); with n = 10 the p95 sits between the
two largest observations, so it is a rough tail indicator, reported with n.
"""

from __future__ import annotations

import csv
import json
import os
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RESULTS = Path(os.environ.get("PART1_RESULTS_DIR") or ROOT / "results" / "part1")
if not RESULTS.is_absolute():
    RESULTS = ROOT / RESULTS
ORDER = ["baseline", "s1_crash_between_steps", "s2_crash_during_call", "s3_lost_ack", "s4_transient_exhausted"]
SHORT = {"baseline": "baseline", "s1_crash_between_steps": "S1 crash between steps",
         "s2_crash_during_call": "S2 crash during LLM call", "s3_lost_ack": "S3 lost ack ×2",
         "s4_transient_exhausted": "S4 transient exhausted"}


def load(name: str) -> list[dict]:
    p = RESULTS / name
    if not p.is_file() or p.stat().st_size == 0:
        return []
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def pct(values: list[float], q: float) -> float | None:
    xs = sorted(v for v in values if v is not None)
    if not xs:
        return None
    if len(xs) == 1:
        return xs[0]
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def f(v, nd: int = 2) -> str:
    return "–" if v is None else f"{v:.{nd}f}"


def table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


VARIANTS = {"sticky2": ["s1_crash_between_steps", "s2_crash_during_call"]}  # PART1_VARIANT runs (see runner.py)


def replays(name: str, row: dict) -> tuple[int, int]:
    """Full history replays of one job, from the worker logs in logs/<name>/.

    explicit: "full history replay" lines (logged by the workflow when it starts in replay mode).
    inferred: 1 if the restarted worker (w2, a fresh process with an empty workflow cache) ran any
    workflow code for the job, since it could only do so after replaying the history from event 1.
    The inferred count also works for older logs, written before the explicit line existed.
    """
    d = RESULTS / "logs" / name
    explicit = inferred = 0
    for w in ("w1", "w2"):
        p = d / f"run{int(row['run']):02d}_{w}.log"
        if not p.is_file():
            continue
        ran_workflow = False
        for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
            if row["job_id"] not in line:
                continue
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get("job_id") != row["job_id"]:
                continue
            explicit += r.get("msg") == "full history replay"
            ran_workflow |= r.get("logger") in ("temporalio.workflow", "sds_agent.replay")
        inferred += w == "w2" and ran_workflow
    return explicit, inferred


def main() -> int:
    runs = {s: load(f"{s}_runs.csv") for s in ORDER}
    calls = {s: load(f"{s}_calls.csv") for s in ORDER}
    meta = {s: json.loads((RESULTS / f"{s}_meta.json").read_text()) for s in ORDER if (RESULTS / f"{s}_meta.json").is_file()}
    present = [s for s in ORDER if runs[s]]
    if not present:
        print("no results in results/part1/ - run `make part1` first")
        return 1
    price = num(os.environ.get("PRICE_PER_1K_TOKENS"))
    var_runs = {(s, v): load(f"{s}__{v}_runs.csv") for v, ss in VARIANTS.items() for s in ss}
    var_runs = {k: r for k, r in var_runs.items() if r}
    var_meta = {k: json.loads((RESULTS / f"{k[0]}__{k[1]}_meta.json").read_text()) for k in var_runs
                if (RESULTS / f"{k[0]}__{k[1]}_meta.json").is_file()}

    # ------------------------------------------------------------------ token estimate per LLM step
    # A repeated attempt is charged like the successful attempt of the same step in the same run,
    # or (if none succeeded) like the median successful attempt of that step in the baseline.
    base_tokens = defaultdict(list)
    for c in calls.get("baseline", []):
        if c["kind"] == "llm" and c["outcome"] == "ok":
            base_tokens[c["step"]].append(int(c["tokens_in"]) + int(c["tokens_out"]))
    base_med = {k: statistics.median(v) for k, v in base_tokens.items()}

    def extra_tokens(rows: list[dict]) -> dict[str, float]:
        groups = defaultdict(list)
        for c in rows:
            if c["kind"] == "llm":
                groups[(c["run"], c["seq"])].append(c)
        per_run = defaultdict(float)
        for (run, _), g in groups.items():
            if len(g) < 2:
                continue
            ok = [int(c["tokens_in"]) + int(c["tokens_out"]) for c in g if c["outcome"] == "ok"]
            est = ok[0] if ok else base_med.get(g[0]["step"], 0)
            per_run[run] += (len(g) - 1) * est
        return per_run

    md: list[str] = [f"# Part 1 results: recovery and idempotency",
                     f"",
                     f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by "
                     f"`scripts/part1/metrics.py` from the raw CSVs in `results/part1/`.",
                     ""]

    # ------------------------------------------------------------------ setup
    m0 = meta.get(present[0], {})
    md += ["## Setup", "",
           f"* Runs per scenario: {', '.join(f'{SHORT[s]} n={len(runs[s])}' for s in present)}; jobs run one at a time.",
           f"* Job: 3 chemicals {m0.get('chemicals')}, agent loop (3 decisions) → draft_report → publish.",
           f"* **Simulated** LLM and SDS store (`LLM_MODE=sim`, `SDS_MODE=sim`), seed {m0.get('seed')}, "
           f"LLM latency {m0.get('sim_llm_delay_s')} s ×U[0.8, 1.2], tool latency {m0.get('sim_tool_delay_s')} s. "
           "Real-model runs are reported separately (README, LLM section).",
           f"* Retry policy: 1 s initial, ×2 backoff, 10 s cap, 4 attempts; heartbeat every 1 s, heartbeat timeout 5 s.",
           f"* Worker crash = injected `os._exit(1)`; the runner then kills the process (SIGKILL / TerminateProcess) "
           f"and starts a new worker after `PART1_RESTART_DELAY_S` = {m0.get('restart_delay_s', 0):g} s "
           "(i.e. immediately; see *Worker downtime*). No job state is edited.",
           f"* Host: {m0.get('platform')}, {m0.get('cpu_count')} CPUs, Python {m0.get('python')}. "
           f"Infra: Temporal 1.29.1 + PostgreSQL 16.6 in Docker.",
           f"* Percentiles: linear interpolation; with n = 10, p95 is close to the maximum.", ""]

    # ------------------------------------------------------------------ verification
    md += ["## Verification", "", table(
        ["scenario", "runs", "verified", "what is checked"],
        [[SHORT[s], len(runs[s]), sum(r["verified"] == "True" for r in runs[s]), {
            "baseline": "SUCCEEDED, every call attempt 1 / ok, 1 publication",
            "s1_crash_between_steps": "worker crashed after extract; no fetch_sds/extract attempt > 1; steps before the crash ran only on the first worker",
            "s2_crash_during_call": "worker crashed in draft_report; draft attempts = [crashed, ok], retry on the new worker",
            "s3_lost_ack": "publish attempts = [transient, transient, ok]; registry: 1 created + 2 replayed; 1 publication",
            "s4_transient_exhausted": "FAILED after exactly 4 draft attempts with a readable reason; gaps ≈ 1/2/4 s; nothing published",
        }[s]] for s in present]), ""]

    # ------------------------------------------------------------------ recovery latency
    rec = [s for s in present if s in ("s1_crash_between_steps", "s2_crash_during_call")]
    if rec:
        rows = []
        for s in rec:
            for label, col in [("worker_ready → first activity started", "resume_ready_to_first_activity_s"),
                               ("worker_ready → first step attempt", "resume_ready_to_first_step_attempt_s"),
                               ("crash → old worker exit observed", "crash_to_exit_observed_s"),
                               ("new worker spawn → worker_ready", "spawn_to_ready_s"),
                               ("crash → new worker_ready", "crash_to_ready_s"),
                               ("crash → first activity on new worker", "crash_to_first_activity_s"),
                               ("largest idle gap on new worker (sticky stall)", "max_idle_gap_after_restart_s")]:
                v = [num(r[col]) for r in runs[s] if num(r[col]) is not None]
                rows.append([SHORT[s], label, len(v), f(pct(v, .5)), f(pct(v, .95)), f(max(v) if v else None)])
        first = defaultdict(int)
        for s in rec:
            for r in runs[s]:
                first[(s, r["first_activity_after_restart"])] += 1
        md += ["## Recovery latency (seconds)", "", table(["scenario", "interval", "n", "p50", "p95", "max"], rows), "",
               "First activity executed by the restarted worker: "
               + "; ".join(f"{SHORT[s]}: `{a}` ×{n}" for (s, a), n in sorted(first.items())) + ".", "",
               "*Interpretation.* The new worker becomes ready ~"
               + f(pct([num(r['crash_to_ready_s']) for s in rec for r in runs[s]], .5), 1)
               + " s after the crash (process start + Temporal connect). The interrupted activity cannot be retried "
               "until Temporal declares the dead attempt lost (heartbeat timeout 5 s from its last heartbeat) and, for "
               "the step retry, the 1 s retry interval has passed. So `worker_ready → first activity` mostly measures "
               "the remaining failure-detection time, not worker speed.", "",
               f"*Sticky-queue stall.* After a crash, the job's next workflow task is still routed to the dead "
               f"worker's sticky queue; the server reroutes it to the normal queue only after "
               f"`sticky_queue_schedule_to_start_timeout` ({m0.get('worker_sticky_timeout_s', 10):g} s here, the SDK "
               "default). That is the 'largest idle gap' row, and it is paid once per crashed job on top of failure "
               "detection. `WORKER_STICKY_TIMEOUT_S` lowers it; see *Sticky timeout: 10 s vs 2 s*.", ""]

        # -------------------------------------------------------------- worker downtime
        rows = []
        groups = [(s, None, runs[s], meta.get(s, {})) for s in rec]
        groups += [(s, v, r, var_meta.get((s, v), {})) for (s, v), r in var_runs.items()]
        for s, v, R, M in groups:
            col = lambda c: [num(r[c]) for r in R if num(r.get(c)) is not None]  # noqa: E731
            down = col("crash_to_ready_s")
            rows.append([SHORT[s] + (f" ({v})" if v else ""), len(R), f"{M.get('restart_delay_s', 0):g}",
                         f(pct(col("crash_to_exit_observed_s"), .5)), f(pct(col("spawn_to_ready_s"), .5)),
                         f(pct(down, .5)), f(pct(down, .95)), f(max(down) if down else None)])
        md += ["## Worker downtime in the crash scenarios (seconds)", "",
               table(["scenario", "n", "restart delay in script", "crash → old worker exit observed (p50)",
                      "new worker spawn → worker_ready (p50)", "downtime = crash → new worker_ready p50",
                      "p95", "max"], rows), "",
               "The scripts restart the worker **immediately** (`PART1_RESTART_DELAY_S=0`), so the worker is down "
               "only for the old process's exit plus the new process's start-up (`uv run` launcher, Python imports, "
               "connecting to Temporal; ~4–6 s on this Windows host). All recovery numbers above are conditional on "
               "that downtime. With a longer outage, recovery is delayed by the extra downtime, but the server-side "
               "timers (heartbeat timeout, retry interval, sticky timeout) keep running while no worker is up, so "
               "they overlap with the downtime instead of adding to it: roughly, recovery ≈ max(downtime, failure "
               "detection + sticky stall) + start of the first activity. Set `PART1_RESTART_DELAY_S` to measure that.", ""]

    # ------------------------------------------------------------------ sticky comparison
    if var_runs.get(("s1_crash_between_steps", "sticky2")) or var_runs.get(("s2_crash_during_call", "sticky2")):
        rows = []
        for s in VARIANTS["sticky2"]:
            for v, R, M in [(None, runs.get(s, []), meta.get(s, {})),
                            ("sticky2", var_runs.get((s, "sticky2"), []), var_meta.get((s, "sticky2"), {}))]:
                if not R:
                    continue
                name = s + (f"__{v}" if v else "")
                comp = [num(r["completion_s"]) for r in R]
                gap = [num(r["max_idle_gap_after_restart_s"]) for r in R]
                rp = [replays(name, r) for r in R]
                expl = sum(e for e, _ in rp)
                inf = sum(i for _, i in rp)
                logged = any("full_history_replays" in r and r["full_history_replays"] != "" for r in R)
                rows.append([SHORT[s], f"{M.get('worker_sticky_timeout_s', 10):g} s" + (" (default)" if not v else ""),
                             len(R), f(pct(comp, .5)), f(pct(comp, .95)), f(pct(gap, .5)), f(max(gap)),
                             (f"{expl} logged / {inf} inferred" if logged else f"{inf} inferred")
                             + f" ({(expl if logged else inf) / len(R):g}/job)"])
        md += ["## Sticky timeout: 10 s (default) vs 2 s (S1 and S2 only)", "",
               table(["scenario", "sticky timeout", "n", "completion p50", "completion p95",
                      "largest idle gap p50", "largest idle gap max", "full history replays"], rows), "",
               "`WORKER_STICKY_TIMEOUT_S=2`, everything else identical (same seed, same immediate restart). "
               "*Largest idle gap* = longest pause between consecutive log events of the job on the restarted "
               "worker. *Full history replays* are counted from the worker logs: *logged* = the workflow's "
               "\"full history replay\" line (added for this comparison, so the 10 s runs do not have it); "
               "*inferred* = the restarted worker ran workflow code for the job, which a fresh process with an "
               "empty cache can only do after replaying the history from the start. On the 2 s runs both methods "
               "agree. In both settings each crashed job is replayed exactly once (by the new worker), and the "
               "old worker never replays.", "",
               "*Trade-off.* Lowering the sticky timeout to 2 s cut the post-crash stall from ~10 s to ~2 s "
               "(about 7 s off the p50 completion of a crashed job) without adding replays here, because a "
               "restarted worker has an empty cache and must replay the full history once in either setting. "
               "We keep the 10 s default in `config.py` because the timeout also applies to live workers: under "
               "load, a busy worker that does not poll its sticky queue within 2 s loses the task to another "
               "worker, which must replay the whole history, a cost that grows with history length and is paid on "
               "every slow poll, whereas the 10 s stall is paid only once per crash.", ""]

    # ------------------------------------------------------------------ completion time
    base = [num(r["completion_s"]) for r in runs.get("baseline", [])]
    b50 = pct(base, .5)
    rows = []
    for s in present:
        v = [num(r["completion_s"]) for r in runs[s]]
        st = defaultdict(int)
        for r in runs[s]:
            st[r["status"]] += 1
        p50 = pct(v, .5)
        rows.append([SHORT[s], len(v), ", ".join(f"{k} {n}" for k, n in sorted(st.items())), f(p50), f(pct(v, .95)),
                     f(max(v) if v else None), "–" if s == "baseline" or b50 is None or p50 is None else f"+{p50 - b50:.2f}"])
    md += ["## Job completion time (seconds, Temporal start → close)", "",
           table(["scenario", "n", "status", "p50", "p95", "max", "Δ p50 vs baseline"], rows), "",
           "S4 is time to FAILED (no report is produced).", ""]

    # ------------------------------------------------------------------ repeated calls
    rows = []
    for s in present:
        R = runs[s]
        n = len(R)
        tot = lambda c: sum(int(r[c]) for r in R)  # noqa: E731
        rows.append([SHORT[s], n, f(tot("llm_calls") / n, 1), f(tot("tool_calls") / n, 1), f(tot("publish_calls") / n, 1),
                     tot("repeated_llm_calls"), tot("repeated_tool_calls"), tot("repeated_publish_calls")])
    md += ["## Calls per job and repeated calls", "",
           table(["scenario", "n", "LLM calls/job", "tool calls/job", "publish calls/job",
                  "repeated LLM (total)", "repeated tool (total)", "repeated publish (total)"], rows), "",
           "A repeated call = an extra attempt of the same step (same `seq`): physical re-execution, "
           "visible in the `calls` table. Repeated *computation* is expected in S2/S4; repeated *side effects* are "
           "not (next table).", "",
           "*S2: the outcome of the interrupted call is uncertain, and that is harmless here.* When the worker dies "
           "inside `draft_report`, nobody knows whether the LLM call finished. Temporal only sees that the attempt "
           "stopped heartbeating and runs `draft_report` again on the new worker (the 10 repeated LLM calls above). "
           "The simulated LLM has no external side effect, so the re-run is repeated computation only: it costs "
           "time and tokens (next tables) and changes nothing outside the job. The only step with an external "
           "side effect is `publish`, and it is protected by the idempotency key `<job_id>:report:v1`, so even "
           "a repeated publish creates at most one publication.", ""]

    # ------------------------------------------------------------------ publications
    rows = []
    for s in present:
        R = runs[s]
        tot = lambda c: sum(int(r[c]) for r in R)  # noqa: E731
        rows.append([SHORT[s], len(R), tot("publish_calls"), tot("registry_created"), tot("registry_replayed"),
                     tot("registry_publications"), f"**{tot('duplicate_publications')}**"])
    md += ["## Logical publications (side effects)", "",
           table(["scenario", "jobs", "publish requests", "registry: created", "registry: replayed",
                  "logical publications", "duplicate logical publications"], rows), "",
           "Duplicates must be 0: every publish attempt of a job carries the same `Idempotency-Key` "
           "(`<job_id>:report:v1`) and the registry stores it under a UNIQUE constraint.", ""]

    # ------------------------------------------------------------------ extra tokens
    base_job = [num(r["llm_tokens_recorded"]) for r in runs.get("baseline", [])]
    bj = pct(base_job, .5)
    rows = []
    for s in present:
        per = extra_tokens(calls[s])
        vals = [per.get(r["run"], 0.0) for r in runs[s]]
        mean = statistics.mean(vals) if vals else 0
        row = [SHORT[s], len(vals), f(mean, 0), f(sum(vals), 0), "–" if not bj else f"{100 * mean / bj:.0f}%"]
        if price is not None:
            row.append(f"${mean / 1000 * price:.5f} / ${sum(vals) / 1000 * price:.4f}")
        rows.append(row)
    hdr = ["scenario", "n", "extra tokens/job", "extra tokens total", "vs baseline job tokens"]
    if price is not None:
        hdr.append(f"cost/job / total (@ ${price}/1K)")
    md += ["## Extra tokens caused by recovery (estimate)", "",
           table(hdr, rows), "",
           f"Baseline LLM tokens per job (p50): {f(bj, 0)} (simulator token counts: len/4). Estimate: each repeated LLM "
           f"attempt is charged as a full call, i.e. like the successful attempt of the same step (or the baseline median "
           f"for that step: {', '.join(f'{k} {v:.0f}' for k, v in sorted(base_med.items()))}). This is an upper bound: "
           "a crashed call may stop early, and providers usually do not bill 429/5xx responses."
           + ("" if price is not None else " Set `PRICE_PER_1K_TOKENS` for a cost column."), ""]

    # ------------------------------------------------------------------ S4 retry gaps
    if runs.get("s4_transient_exhausted"):
        gaps = defaultdict(list)
        for r in runs["s4_transient_exhausted"]:
            for i, g in enumerate(r["draft_retry_gaps_s"].split(";")):
                if g:
                    gaps[i].append(float(g))
        rows = [[f"attempt {i + 1} → {i + 2}", exp, len(gaps[i]), f(pct(gaps[i], .5)), f(min(gaps[i])), f(max(gaps[i]))]
                for i, exp in zip(range(3), ("1", "2", "4"))]
        md += ["## S4 retry delays (seconds, end of attempt → start of next, from `calls`)", "",
               table(["gap", "policy delay", "n", "p50", "min", "max"], rows), "",
               "The extra ~0.1–0.3 s over the policy delay is task dispatch latency (server → worker poll).", ""]

    md += ["## Raw data", "",
           "`<scenario>_runs.csv` (one row per job), `<scenario>_calls.csv` (every activity attempt), "
           "`<scenario>_meta.json` (parameters), `logs/<scenario>/` (JSON logs of every process). Files and log "
           "folders ending in `__sticky2` are the S1/S2 runs with `WORKER_STICKY_TIMEOUT_S=2` "
           "(`scripts/part1/sticky_compare.sh`).", ""]
    out = "\n".join(md)
    (RESULTS / "summary.md").write_text(out, encoding="utf-8")
    print(out)
    bad = [s for s in present if any(r["verified"] != "True" for r in runs[s])]
    bad += [f"{s}__{v}" for (s, v), R in var_runs.items() if any(r["verified"] != "True" for r in R)]
    dup = sum(int(r["duplicate_publications"]) for s in present for r in runs[s])
    dup += sum(int(r["duplicate_publications"]) for R in var_runs.values() for r in R)
    if bad or dup:
        print(f"\nVERIFICATION FAILED: scenarios {bad}, duplicate publications {dup}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
