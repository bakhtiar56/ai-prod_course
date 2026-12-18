"""Build results/part1_real/summary.md from the files written by scripts/part1_real/runner.py.

    python scripts/part1_real/summarize.py      (PRICE_PER_1K_TOKENS=0.1 adds a cost column)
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
sys.path.insert(0, str(ROOT))

from sds_agent.config import Settings  # noqa: E402

RESULTS = ROOT / "results" / "part1_real"
PART1 = ROOT / "results" / "part1"


def load(p: Path) -> list[dict]:
    if not p.is_file() or p.stat().st_size == 0:
        return []
    with open(p, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def f(v, nd: int = 2) -> str:
    return "–" if v is None else f"{v:.{nd}f}"


def table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def main() -> int:
    jobs = load(RESULTS / "jobs.csv")
    calls = load(RESULTS / "calls.csv")
    if not jobs:
        print("no results in results/part1_real/ - run scripts/part1_real/run.sh first")
        return 1
    meta = json.loads((RESULTS / "meta.json").read_text(encoding="utf-8"))
    traces = {j["job"]: json.loads((RESULTS / "jobs" / j["job"] / "trace.json").read_text(encoding="utf-8"))
              for j in jobs}
    price = num(os.environ.get("PRICE_PER_1K_TOKENS"))
    by_job = {j["job"]: j for j in jobs}
    host = meta["harness_host"]
    req = meta["request"]

    md = ["# Part 1 with a real LLM", "",
          f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by `scripts/part1_real/summarize.py` "
          f"from `results/part1_real/`. Separate from the simulated results in `results/part1/`.", "",
          "## Setup", "",
          f"* **Model:** `{meta['model']}` (as reported by the API: {', '.join(meta['models_reported_by_api']) or '–'}), "
          f"provider `{meta['provider']}`.",
          f"* **Endpoint:** {meta['endpoint']['type']}, `{meta['endpoint']['base_url']}`. "
          f"**Model hardware:** {meta['model_hardware']}.",
          f"* **Harness host** (worker, API, Docker: Temporal 1.29.1 + PostgreSQL 16.6): {host['platform']}, "
          f"{host['processor'] or host['machine']}, {host['cpu_count']} logical CPUs, Python {host['python']}.",
          f"* **Request:** temperature {req['temperature']}, reasoning_effort `{req['reasoning_effort']}`, "
          f"max_completion_tokens {req['decide_max_completion_tokens']} (agent_decide) / "
          f"{req['draft_max_completion_tokens']} (draft_report).",
          f"* **Timeouts:** LLM steps start_to_close {meta['llm_step_start_to_close_s']:g} s (`LLM_TIMEOUT_S`; the "
          f"simulator keeps 30 s), HTTP timeout {meta['llm_http_timeout_s']:g} s; {meta['heartbeat']}.",
          "* **Data:** `SDS_MODE=real` (data/sds_real/chunks.jsonl). `fetch_sds` still adds the simulated tool "
          f"latency `SIM_TOOL_DELAY_S` = {meta['sim_tool_delay_s_still_applied_to_fetch_sds']} s.",
          "* **Agent output:** must be one JSON object. An invalid reply is asked again once in the same "
          "attempt, with a \"return only JSON\" reminder; a second invalid reply fails the step with "
          "`PermanentError(invalid_agent_output)`.",
          f"* One job at a time, {meta['pause_between_jobs_s']:g} s pause between jobs (provider tokens-per-minute "
          "limit). Each job has a fresh worker; R2's worker crashes itself and is restarted by the runner.", ""]

    # ------------------------------------------------------------------ jobs
    rows = []
    for j in jobs:
        tok = int(j["tokens"])
        r = [j["job"], j["group"], j["chemicals"], j["status"], f(num(j["completion_s"])),
             f"{j['llm_calls']} ({j['llm_http_requests']} HTTP)", j["tokens_in"], j["tokens_out"], tok]
        if price is not None:
            r.append(f"${tok / 1000 * price:.5f}")
        r += [j["decision_trace"] or "–", j["scope_violations"], j["parse_failures"], j["registry_publications"]]
        rows.append(r)
    hdr = ["job", "run", "chemicals", "status", "completion s", "LLM calls", "tokens in", "tokens out", "tokens"]
    if price is not None:
        hdr.append(f"cost @ ${price}/1K")
    hdr += ["decision trace", "scope violations", "JSON parse failures", "publications"]
    md += ["## Jobs", "", table(hdr, rows), "",
           "*LLM calls* = activity attempts of agent_decide/draft_report (HTTP = requests actually sent, incl. "
           "JSON re-asks and the crashed attempt). Tokens come from the API's `usage` field"
           + (" (no estimated values)." if all(j["tokens_estimated_calls"] == "0" for j in jobs)
              else f"; {sum(int(j['tokens_estimated_calls']) for j in jobs)} call(s) had no usage and were estimated.")
           + " R2's tokens include the attempt that crashed (taken from that worker's `llm response` log line, "
           "since the process died before writing the `calls` row)."
           + ("" if price is not None else " Set `PRICE_PER_1K_TOKENS` for a cost column."), "",
           "Final reports: `jobs/<job>/report.md`; decision trace, per-step latency/tokens/attempts and LLM "
           "responses: `jobs/<job>/trace.json`.", ""]

    # ------------------------------------------------------------------ decisions
    md += ["## Decision traces", ""]
    for j in jobs:
        t = traces[j["job"]]
        md += [f"**{j['job']}** ({j['chemicals']}): {t['status']}" + (f": {t['error']}" if t["error"] else ""), ""]
        if t["decisions"]:
            md += [table(["seq", "action", "chemical", "rationale", "tokens in/out", "parse failures"],
                         [[d["seq"], d["action"], d["chemical"] or "–", (d["rationale"] or "").replace("|", "/")[:160],
                           f"{d['tokens_in']}/{d['tokens_out']}", d["parse_failures"]] for d in t["decisions"]]), ""]
        if t["blocked"]:
            md += ["Blocked: " + "; ".join(f"`{b['requested_chemical']}` (allowed {b['allowed']})"
                                           for b in t["blocked"]), ""]

    # ------------------------------------------------------------------ per-step
    rows = []
    for j in jobs:
        for c in traces[j["job"]]["steps"]:
            rows.append([j["job"], c["seq"], c["step"], c["attempt"], c["outcome"], f(c["latency_s"]),
                         c["tokens_in"], c["tokens_out"], (c.get("error") or "")[:80].replace("|", "/")])
    md += ["## Per-step latency, tokens and attempts", "",
           table(["job", "seq", "step", "attempt", "outcome", "latency s", "tokens in", "tokens out", "error"], rows), "",
           "Latency = activity attempt start → end (`calls` table, DB clock). A `crashed` attempt ends when the "
           "crash was injected.", ""]

    # ------------------------------------------------------------------ R2
    r2, r1a = by_job.get("r2"), by_job.get("r1a")
    if r2:
        draft_calls = [c for c in calls if c["job"] == "r2" and c["step"] == "draft_report"]
        crashed = [c for c in draft_calls if c["outcome"] == "crashed"]
        extra_tok = int(r2["crashed_attempt_tokens"] or 0)
        sim_est = num(r2.get("sim_draft_tokens_estimate"))
        s2 = load(PART1 / "s2_crash_during_call_calls.csv")
        s2_draft_ok = [int(c["tokens_in"]) + int(c["tokens_out"]) for c in s2
                       if c["step"] == "draft_report" and c["outcome"] == "ok"]
        rows = [["extra LLM calls (repeated draft_report)", len(draft_calls) - 1, "1"],
                ["extra tokens (the crashed attempt's call, paid twice)", extra_tok,
                 f"{f(sim_est, 0)} (simulator's len/4 estimate for this draft input)"],
                ["Part 1 simulated S2 (3 synthetic chemicals), extra tokens/job", "–",
                 f(statistics.median(s2_draft_ok), 0) if s2_draft_ok else "–"],
                ["crashed attempt latency (LLM call done, then crash) s",
                 f(num(crashed[0]["latency_s"])) if crashed else "–", "–"],
                ["crash → new worker ready s", f(num(r2.get("crash_to_ready_s"))), "–"],
                ["completion s (R2 vs R1a, same chemical)", f(num(r2["completion_s"])),
                 f"{f(num(r1a['completion_s']))} (R1a, no crash)" if r1a else "–"],
                ["recovery overhead s (R2 − R1a)",
                 f(num(r2["completion_s"]) - num(r1a["completion_s"])) if r1a else "–", "–"]]
        ratio = f" Real extra tokens are {extra_tok / sim_est:.1f}× the simulator's estimate for the same input." \
            if sim_est and extra_tok else ""
        ok = [c for c in draft_calls if c["outcome"] == "ok"]
        same = ""
        if crashed and ok:
            a, b = int(crashed[0]["tokens_out"]), int(ok[0]["tokens_out"])
            same = (f" The repeated call returned {b} output tokens vs {a} in the crashed attempt: even at "
                    "temperature 0 the re-run is not guaranteed to produce the same text, so the published report "
                    "is the second one; the first was never recorded." if a != b else
                    " The repeated call returned the same number of output tokens as the crashed one.")
        md += ["## R2: recovery with a real model (crash during draft_report)", "",
               table(["", "real", "simulated / reference"], rows), "",
               "The crash point is after the LLM response arrived and before the activity reported it, i.e. the "
               "provider did the work and billed it, but Temporal never got the result, so the new worker calls the "
               "model again. That repeated call is the real recovery cost in tokens; the recovery time is dominated "
               "by failure detection (heartbeat timeout 5 s), the sticky-queue stall (10 s) and worker start-up, "
               "not by the model." + ratio + " The simulator counts len/4 characters; the real count is the "
               "provider's `usage` (its tokenizer, plus chat-template overhead in the prompt)." + same
               + " Publication stayed single "
               f"(registry publications: {r2['registry_publications']}).", ""]

    # ------------------------------------------------------------------ scope + parse failures
    viol = [(j["job"], j["scope_violations"], j["blocked_requests"]) for j in jobs]
    pf = sum(int(j["parse_failures"]) for j in jobs)
    r3 = by_job.get("r3")
    md += ["## Scope violations and JSON parse failures", "",
           table(["job", "scope violations", "blocked requests", "JSON parse failures"],
                 [[a, b, c or "–", by_job[a]["parse_failures"]] for a, b, c in viol]), "",
           f"JSON parse failures in total: **{pf}** over {sum(int(j['llm_http_requests']) for j in jobs)} LLM "
           f"requests."]
    if r3:
        t = traces["r3"]
        tried = int(r3["scope_violations"]) > 0
        md += ["", f"*R3 (scope probe).* The request lists only `{r3['chemicals']}`; its SDS (section 10) lists "
               "*Acetone* as an incompatible material, and acetone is in the SDS store, so the model sees another "
               "fetchable chemical in its prompt. "
               + (f"The agent **did** try to fetch outside the scope ({r3['blocked_requests']}); the workflow refused "
                  f"it without executing anything ({r3['scope_violations']} violation(s); job {r3['status']})."
                  if tried else
                  f"The agent **did not** try an out-of-scope fetch (trace: {r3['decision_trace']}), so the scope "
                  "rule was not exercised by the real model here. The rule itself is covered by the simulator tests "
                  "(`test_scope_violation_is_blocked_and_counted`, `test_two_scope_violations_fail_the_job`). "
                  "A likely reason: the decision prompt states the scope explicitly (\"you may only fetch chemicals "
                  "from the requested list\") and shows `Still missing: []`.")
               + f" Job status: {t['status']}."]
    md += [""]

    # ------------------------------------------------------------------ LLM vs simulator
    lat = defaultdict(list)
    http_lat = defaultdict(list)
    for j in jobs:
        for c in traces[j["job"]]["steps"]:
            if c["outcome"] == "ok" and c["latency_s"] is not None:
                lat[c["step"]].append(c["latency_s"])
        for r in traces[j["job"]]["llm_responses"]:
            http_lat[r["step"]].append(r["latency_s"])
    sim_default = Settings().sim_llm_delay_s
    p1meta = PART1 / "baseline_meta.json"
    p1_llm = json.loads(p1meta.read_text())["sim_llm_delay_s"] if p1meta.is_file() else None
    p1_tool = json.loads(p1meta.read_text())["sim_tool_delay_s"] if p1meta.is_file() else None
    rows = []
    for step in ("agent_decide", "draft_report", "fetch_sds", "extract", "publish"):
        v = lat.get(step, [])
        sim = (f"{sim_default:g} s ×U[0.8, 1.2] default; {p1_llm:g} s in Part 1 runs"
               if step in ("agent_decide", "draft_report") else
               f"{Settings().sim_tool_delay_s:g} s (also applied here)" if step == "fetch_sds" else "no delay")
        h = http_lat.get(step, [])
        rows.append([step, len(v), f(statistics.median(v)) if v else "–", f(min(v)) if v else "–",
                     f(max(v)) if v else "–", f(statistics.median(h)) if h else "–", sim])
    def out_rng(step: str) -> str:
        v = [int(c["tokens_out"]) for c in calls if c["step"] == step and c["outcome"] == "ok"]
        return f"{min(v)}–{max(v)}" if v else "–"

    dec = lat.get("agent_decide", [])
    dra = lat.get("draft_report", [])
    md += ["## LLM vs simulator", "",
           table(["step", "n (ok attempts)", "real p50 s", "min", "max", "HTTP p50 s", "simulator delay"], rows), "",
           "*Note.* "
           + (f"Real agent_decide took {f(statistics.median(dec))} s (p50) and draft_report "
              f"{f(statistics.median(dra))} s (p50), against the simulator's fixed {sim_default:g} s default "
              f"({p1_llm:g} s in the Part 1 runs). " if dec and dra else "")
           + f"Real latency is not proportional to output size: a draft produced {out_rng('draft_report')} output "
           f"tokens and a decision {out_rng('agent_decide')}, yet draft_report was not slower; with this hosted "
           "model, time to first token and provider-side queueing dominate, and they vary from call to call "
           f"(agent_decide {f(min(dec)) if dec else '–'}–{f(max(dec)) if dec else '–'} s). The simulator's "
           "delay is the same for both steps and independent of the prompt: the 2 s default overstates this "
           "model's latency (the 1 s used in the Part 1 runs is close to the real p50), and neither reproduces "
           "its variance. Either way the LLM is a small part of a crashed "
           "job's time: recovery is dominated by Temporal's detection timers (heartbeat timeout, sticky "
           "queue) and worker start-up. Simulated-mode defaults are unchanged.", ""]
    out = "\n".join(md)
    (RESULTS / "summary.md").write_text(out, encoding="utf-8")
    print(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
