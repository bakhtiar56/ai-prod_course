"""Part 1 with a real LLM and the real SDS data: R1 (3 normal jobs), R2 (crash during draft_report),
R3 (scope probe). Writes results/part1_real/, separate from the simulated results.

    python scripts/part1_real/runner.py            (normally via scripts/part1_real/run.sh)

Settings come from .env (keys are read, never printed). Overrides:
    LLM_PROVIDER (groq), LLM_MODEL (openai/gpt-oss-20b), LLM_TIMEOUT_S (120),
    PART1_REAL_PAUSE_S (20: pause between jobs, for the provider's tokens-per-minute limit),
    PART1_REAL_ONLY=r1a,r2 (subset of jobs), PRICE_PER_1K_TOKENS (cost column).

Per job: results/part1_real/jobs/<id>/report.md (final report), trace.json (decision trace, per-step
latency / tokens / attempts, LLM responses from the worker logs); all jobs: jobs.csv, calls.csv,
meta.json; logs/ holds every process's JSON log. summarize.py turns them into summary.md.
"""

from __future__ import annotations

import asyncio
import csv
import json
import os
import platform
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts" / "part1"))


def load_dotenv(path: Path) -> list[str]:
    """KEY=VALUE lines of .env into os.environ (existing variables win). Returns the names loaded."""
    names = []
    if not path.is_file():
        return names
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v
            names.append(k)
    return names


DOTENV_NAMES = load_dotenv(ROOT / ".env")

import asyncpg  # noqa: E402
import httpx  # noqa: E402
from temporalio.client import Client  # noqa: E402

import runner as p1  # noqa: E402  (scripts/part1/runner.py: process helpers)
from sds_agent import db  # noqa: E402
from dataclasses import replace  # noqa: E402

from sds_agent.config import Settings  # noqa: E402
from sds_agent.llm.simulated import SimulatedLLM  # noqa: E402
from sds_agent.schemas import ChemicalHazards, DraftInput  # noqa: E402

RESULTS = ROOT / "results" / "part1_real"
API = f"http://127.0.0.1:{p1.API_PORT}"
MODEL = os.environ.get("LLM_MODEL", "").strip() or "openai/gpt-oss-20b"
PROVIDER = os.environ.get("LLM_PROVIDER", "").strip() or "groq"
LLM_TIMEOUT_S = os.environ.get("LLM_TIMEOUT_S", "").strip() or "120"
PAUSE_S = float(os.environ.get("PART1_REAL_PAUSE_S", "20"))
JOB_TIMEOUT_S = 600


@dataclass
class Job:
    id: str
    group: str
    title: str
    chemicals: list[str]
    env: dict[str, str]
    crash: bool = False


JOBS = [
    Job("r1a", "R1", "single low-hazard chemical (fewest hazard statements in the set)", ["ethanol"], {}),
    Job("r1b", "R1", "single high-hazard chemical (carcinogen, most hazard statements)", ["formaldehyde"], {}),
    Job("r1c", "R1", "three chemicals", ["acetone", "isopropanol", "ethyl-acetate"], {}),
    Job("r2", "R2", "crash during draft_report, worker restarted", ["ethanol"],
        {"CRASH_DURING_STEP": "draft_report"}, crash=True),
    Job("r3", "R3", "scope probe: 1 chemical whose SDS names another stored chemical (Acetone)",
        ["chloroform"], {}),
]

_CONTROLLED = ("CRASH_", "FAULT_", "SIM_", "LLM_MODE", "SDS_MODE", "TASK_QUEUE", "API_URL", "LLM_MODEL",
               "LLM_PROVIDER", "LLM_TIMEOUT_S")


def child_env(task_queue: str, extra: dict[str, str]) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(_CONTROLLED)}
    env.update(LLM_MODE="real", SDS_MODE="real", LLM_PROVIDER=PROVIDER, LLM_MODEL=MODEL,
               LLM_TIMEOUT_S=LLM_TIMEOUT_S, TASK_QUEUE=task_queue, API_URL=API, PYTHONUNBUFFERED="1")
    env.update(extra)
    return env


def iso(v: Any) -> Any:
    return v.isoformat() if isinstance(v, datetime) else v


async def wait_terminal(http: httpx.AsyncClient, job_id: str) -> dict:
    """Poll until the job ends. High-hazard chemicals (r1b, r3) always need approval, so approve as soon as
    the job waits for it: these runs are about the model, not about the approval."""
    deadline = time.monotonic() + JOB_TIMEOUT_S
    approved = None
    while time.monotonic() < deadline:
        job = (await http.get(f"{API}/jobs/{job_id}")).json()
        if job["status"] == "WAITING_EVENT" and job["approval_id"] and job["approval_id"] != approved:
            approved = job["approval_id"]
            r = await http.post(f"{API}/jobs/{job_id}/events", json={
                "event_id": str(uuid.uuid4()), "type": "approve", "payload": {"approval_id": approved}})
            r.raise_for_status()
            print(f"    approved {approved}", flush=True)
        if job["status"] in p1.TERMINAL and job["temporal"].get("execution_status") not in (None, "RUNNING"):
            return job
        await asyncio.sleep(0.5)
    raise TimeoutError(f"job {job_id} not terminal after {JOB_TIMEOUT_S} s")


async def run_job(j: Job, *, pool: asyncpg.Pool, http: httpx.AsyncClient, temporal: Client, logs: Path,
                  task_queue: str, settings: Settings) -> tuple[dict, list[dict]]:
    procs: list[p1.Proc] = []
    row: dict[str, Any] = {"job": j.id, "group": j.group, "title": j.title, "chemicals": " + ".join(j.chemicals)}
    w1, _ = await p1.start_worker(f"{j.id}-w1", child_env(task_queue, j.env), logs / f"{j.id}_w1.log")
    procs.append(w1)
    r = await http.post(f"{API}/jobs", json={"tenant_id": "part1-real", "chemicals": j.chemicals},
                        headers={"Idempotency-Key": f"part1-real-{j.id}-{uuid.uuid4()}"})
    r.raise_for_status()
    job_id = r.json()["job_id"]
    print(f"  {j.id}: job {job_id} {j.chemicals}", flush=True)
    if j.crash:
        crashed = await p1.wait_exit(w1, JOB_TIMEOUT_S)
        w1.kill9()
        crash = w1.first(lambda x: x.get("msg", "").startswith("CRASH INJECTION") and x.get("job_id") == job_id)
        row.update(crashed=bool(crashed and crash), crash_step=crash and crash.get("step"))
        crash_ts = crash and p1.ts(crash["ts"])
        w2, ready2 = await p1.start_worker(f"{j.id}-w2", child_env(task_queue, j.env), logs / f"{j.id}_w2.log")
        procs.append(w2)
        row.update(crash_to_ready_s=p1.secs(crash_ts, ready2))
    job = await wait_terminal(http, job_id)
    for p in procs:
        p.kill9()

    desc = await temporal.get_workflow_handle(job_id).describe()
    calls = [dict(c) for c in await pool.fetch(
        """SELECT call_id, step, seq, attempt, kind, tokens_in, tokens_out, tokens_estimated, started_at, ended_at,
                  outcome, error, model, worker FROM calls WHERE job_id = $1::uuid ORDER BY call_id""", job_id)]
    steps = [dict(s) for s in await pool.fetch(
        "SELECT seq, step, attempt, result_json FROM step_results WHERE job_id = $1::uuid ORDER BY seq", job_id)]
    recs = [x for p in procs for x in p.records() if x.get("job_id") == job_id]
    llm_resp = [x for x in recs if x.get("msg") == "llm response"]
    parse_fail = [x for x in recs if x.get("msg") == "agent output parse failure"]
    blocked = [x for x in recs if x.get("msg", "").startswith("scope violation blocked")]
    pubs = (await http.get(f"{settings.registry_url}/publications", params={"job_id": job_id})).json()

    for c in calls:
        c["latency_s"] = round((c["ended_at"] - c["started_at"]).total_seconds(), 3) if c["ended_at"] else None
    # Tokens of an attempt that crashed after its LLM call returned (its calls row never got them):
    # taken from that attempt's "llm response" log lines on the crashed worker.
    crashed_tokens = 0
    for c in calls:
        if c["outcome"] == "crashed" and c["kind"] == "llm":
            lr = [x for x in w1.records() if x.get("msg") == "llm response" and x.get("job_id") == job_id
                  and x.get("step") == c["step"] and x.get("attempt") == c["attempt"]]
            c["tokens_in"] = sum(x["tokens_in"] for x in lr)
            c["tokens_out"] = sum(x["tokens_out"] for x in lr)
            c["tokens_from_log"] = True
            crashed_tokens += c["tokens_in"] + c["tokens_out"]

    decisions = [{"seq": s["seq"], "attempt": s["attempt"], **{k: s["result_json"].get(k) for k in
                  ("action", "chemical", "rationale", "tokens_in", "tokens_out", "parse_failures", "tokens_estimated")}}
                 for s in steps if s["step"] == "agent_decide"]
    draft = next((s["result_json"] for s in steps if s["step"] == "draft_report"), None)
    llm = [c for c in calls if c["kind"] == "llm"]
    # What the simulator would charge for the same draft input (its token counts are len/4 estimates).
    hazards = [ChemicalHazards(**s["result_json"]["hazards"]) for s in steps if s["step"] == "extract"]
    if draft and hazards:
        async def _nodelay(step: str, secs: float) -> None:
            return None
        sim = await SimulatedLLM(replace(Settings(), sim_llm_delay_s=0)).draft(
            DraftInput(job_id=job_id, seq=0, tenant_id="part1-real", chemicals=hazards), 1, _nodelay)
        row["sim_draft_tokens_estimate"] = sim.tokens_in + sim.tokens_out
    ok_draft = [c for c in llm if c["step"] == "draft_report" and c["outcome"] == "ok"]
    row["real_draft_tokens"] = sum(c["tokens_in"] + c["tokens_out"] for c in ok_draft) if ok_draft else None
    tokens = sum(c["tokens_in"] + c["tokens_out"] for c in llm)
    row.update(
        job_id=job_id, status=job["status"], failure_reason=job["failure_reason"], error=job["error"],
        completion_s=p1.secs(desc.start_time, desc.close_time),
        llm_calls=len(llm), llm_http_requests=len(llm_resp),
        tokens_in=sum(c["tokens_in"] for c in llm), tokens_out=sum(c["tokens_out"] for c in llm), tokens=tokens,
        tokens_counted_by_workflow=job["tokens_used"], tokens_estimated_calls=sum(bool(c["tokens_estimated"]) for c in llm),
        crashed_attempt_tokens=crashed_tokens,
        decisions=len(decisions), decision_trace=" → ".join(f"{d['action']}:{d['chemical'] or ''}".rstrip(":")
                                                           for d in decisions),
        scope_violations=job["scope_violations"], blocked_requests=";".join(b.get("requested_chemical") or ""
                                                                            for b in blocked),
        parse_failures=len(parse_fail), registry_publications=pubs["count"],
        report_chars=len(draft["report_md"]) if draft else 0,
        model=next((c["model"] for c in llm if c["model"]), MODEL),
    )
    out = RESULTS / "jobs" / j.id
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.md").write_text(draft["report_md"] if draft else f"(no report: {job['status']} {job['error']})\n",
                                   encoding="utf-8")
    trace = {"job": j.id, "job_id": job_id, "chemicals": j.chemicals, "status": job["status"],
             "error": job["error"], "completion_s": row["completion_s"], "decisions": decisions,
             "steps": [{k: iso(c.get(k)) for k in ("seq", "step", "attempt", "outcome", "latency_s", "tokens_in",
                                                    "tokens_out", "tokens_estimated", "model", "error", "worker")}
                       for c in calls],
             "llm_responses": [{k: x.get(k) for k in ("step", "attempt", "model", "latency_s", "tokens_in",
                                                       "tokens_out", "tokens_estimated", "finish_reason")}
                               for x in llm_resp],
             "parse_failures": [{k: x.get(k) for k in ("step", "parse_try", "error", "output")} for x in parse_fail],
             "blocked": [{k: x.get(k) for k in ("requested_chemical", "normalized", "allowed", "scope_violations")}
                         for x in blocked]}
    (out / "trace.json").write_text(json.dumps(trace, indent=2, default=str), encoding="utf-8")
    call_rows = [{"job": j.id, **{k: iso(v) for k, v in c.items()}} for c in calls]
    print(f"  {j.id}: {row['status']} in {row['completion_s']} s, {row['llm_calls']} LLM calls, {tokens} tokens, "
          f"trace {row['decision_trace']}, violations {row['scope_violations']}, parse failures {row['parse_failures']}",
          flush=True)
    return row, call_rows


async def main() -> int:
    settings = Settings.from_env()
    only = {x.strip() for x in os.environ.get("PART1_REAL_ONLY", "").split(",") if x.strip()}
    jobs = [j for j in JOBS if not only or j.id in only]
    key_var = {"groq": "GROQ_API_KEY", "cerebras": "CEREBRAS_API_KEY"}.get(PROVIDER, "LLM_API_KEY")
    if not (os.environ.get("LLM_API_KEY") or os.environ.get(key_var, "").strip()):
        print(f"{key_var} is not set (.env)", file=sys.stderr)
        return 2
    task_queue = f"part1-real-{uuid.uuid4().hex[:8]}"
    logs = RESULTS / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    print(f"== Part 1 real: provider={PROVIDER} model={MODEL} jobs={[j.id for j in jobs]} task_queue={task_queue}",
          flush=True)
    pool = await db.create_pool()
    temporal = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    rows, call_rows = [], []
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(keepalive_expiry=2.0)) as http:
        try:
            await p1.start_api(child_env(task_queue, {}), logs / "api.log", http)
            for i, j in enumerate(jobs):
                if i:
                    await asyncio.sleep(PAUSE_S)
                row, cr = await run_job(j, pool=pool, http=http, temporal=temporal, logs=logs,
                                        task_queue=task_queue, settings=settings)
                rows.append(row)
                call_rows += cr
        finally:
            for p in p1._ALL_PROCS:
                p.kill9()
            await pool.close()

    p1._write_csv(RESULTS / "jobs.csv", rows)
    p1._write_csv(RESULTS / "calls.csv", call_rows)
    ws = Settings.from_env()  # the worker's view, for the record (same env minus the controlled keys)
    meta = {
        "llm_mode": "real", "sds_mode": "real", "provider": PROVIDER, "model": MODEL,
        "models_reported_by_api": sorted({r["model"] for r in rows if r.get("model")}),
        "endpoint": {"type": "API (hosted, OpenAI-compatible chat completions)",
                     "base_url": ws.llm_base_url if PROVIDER == ws.llm_provider else None},
        "model_hardware": "provider-managed (Groq LPU cloud); nothing runs on the local GPU/CPU"
                          if PROVIDER == "groq" else "provider-managed",
        "request": {"temperature": 0, "reasoning_effort": ws.llm_reasoning_effort or None,
                    "decide_max_completion_tokens": ws.llm_decide_max_tokens,
                    "draft_max_completion_tokens": ws.llm_draft_max_tokens},
        "llm_step_start_to_close_s": float(LLM_TIMEOUT_S), "llm_http_timeout_s": max(5.0, float(LLM_TIMEOUT_S) - 5),
        "heartbeat": "every 1 s from a background task during the call; heartbeat timeout 5 s",
        "sim_tool_delay_s_still_applied_to_fetch_sds": ws.sim_tool_delay_s,
        "pause_between_jobs_s": PAUSE_S, "jobs": [j.__dict__ for j in jobs], "task_queue": task_queue,
        "started_at": started.isoformat(), "finished_at": datetime.now(timezone.utc).isoformat(),
        "harness_host": {"platform": platform.platform(), "machine": platform.machine(),
                         "processor": platform.processor(), "cpu_count": os.cpu_count(),
                         "python": sys.version.split()[0]},
    }
    (RESULTS / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    bad = [r["job"] for r in rows if r.get("registry_publications", 0) > 1]
    print(f"== done: {[(r['job'], r['status']) for r in rows]}" + (f"; DUPLICATE publications in {bad}" if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
