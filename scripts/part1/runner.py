"""Part 1 experiment runner: reproducible failure scenarios against the real stack.

    python scripts/part1/runner.py <scenario> [--runs 10]
    scenarios: baseline | s1 | s2 | s3 | s4   (see SCENARIOS)

For each scenario it starts its own API and worker processes (a dedicated task queue, so other
workers cannot interfere), submits jobs one at a time through the HTTP API, kills and restarts the
worker itself where the scenario needs it, and writes raw data to results/part1/:

    <scenario>_runs.csv    one row per run (job, timings, counts, verification)
    <scenario>_calls.csv   every activity attempt of every run (the `calls` table)
    <scenario>_meta.json   parameters and environment
    logs/<scenario>/       JSON logs of every worker/API process

Worker kill = Popen.kill(): SIGKILL on Linux/macOS (kill -9), TerminateProcess on Windows. The
worker is the Python process itself (not a `uv run` wrapper), so the kill hits the real worker.
No job state is ever edited by hand: recovery is Temporal's.

Clocks: completion time comes from Temporal (start/close time, server clock); resume latency
uses the worker logs (host clock on both ends); retry gaps use the `calls` table (DB clock).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import platform
import signal
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import asyncpg  # noqa: E402
import httpx  # noqa: E402
from temporalio.client import Client  # noqa: E402

from sds_agent import db  # noqa: E402
from sds_agent.config import RETRY_MAXIMUM_ATTEMPTS, Settings  # noqa: E402

# PART1_RESULTS_DIR: write elsewhere (the Part 3 regression rerun uses results/regression/part1).
RESULTS = Path(os.environ.get("PART1_RESULTS_DIR") or ROOT / "results" / "part1")
if not RESULTS.is_absolute():
    RESULTS = ROOT / RESULTS
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}

SEED = int(os.environ.get("PART1_SEED", "42"))
SIM_LLM_DELAY_S = os.environ.get("PART1_SIM_LLM_DELAY_S", "1.0")
SIM_TOOL_DELAY_S = os.environ.get("PART1_SIM_TOOL_DELAY_S", "0.2")
API_PORT = int(os.environ.get("PART1_API_PORT", "8100"))
# Worker downtime in the crash scenarios = this delay + process start-up. 0 = restart immediately.
RESTART_DELAY_S = float(os.environ.get("PART1_RESTART_DELAY_S", "0"))
# Optional suffix so a parameter variant (e.g. WORKER_STICKY_TIMEOUT_S=2) does not overwrite the default results.
VARIANT = os.environ.get("PART1_VARIANT", "").strip()
STICKY_S = float(os.environ.get("WORKER_STICKY_TIMEOUT_S", "10"))
CHEMICALS = ["CHEM-001", "CHEM-002", "CHEM-003"]
JOB_TIMEOUT_S = 180


@dataclass
class Scenario:
    key: str
    title: str
    env: dict[str, str]
    restart_after_crash: bool  # the worker crashes itself; the runner restarts it


SCENARIOS = {
    "baseline": Scenario("baseline", "No failure", {}, False),
    "s1": Scenario("s1_crash_between_steps", "S1 worker crash between steps (CRASH_AFTER_STEP=extract)",
                   {"CRASH_AFTER_STEP": "extract"}, True),
    "s2": Scenario("s2_crash_during_call", "S2 worker crash during LLM call (CRASH_DURING_STEP=draft_report)",
                   {"CRASH_DURING_STEP": "draft_report"}, True),
    "s3": Scenario("s3_lost_ack", "S3 publication done, acknowledgement lost twice (FAULT_DROP_ACK_TIMES=2)",
                   {"FAULT_DROP_ACK": "1", "FAULT_DROP_ACK_TIMES": "2"}, False),
    "s4": Scenario("s4_transient_exhausted", "S4 transient LLM error on every draft_report attempt",
                   {"SIM_LLM_TRANSIENT_RATE": "1.0", "SIM_FAIL_STEPS": "draft_report"}, False),
}

_CONTROLLED_PREFIXES = ("CRASH_", "FAULT_", "SIM_", "LLM_MODE", "SDS_MODE", "TASK_QUEUE", "API_URL")


def child_env(task_queue: str, extra: dict[str, str]) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(_CONTROLLED_PREFIXES)}
    # Part 3: a slot scheduler sits in front of every step. These experiments are about recovery, not
    # scheduling, so its caps default high enough never to limit them (override via the env).
    env.setdefault("GLOBAL_MAX_ACTIVE_STEPS", "1000")
    env.setdefault("TENANT_MAX_ACTIVE_STEPS", "1000")
    env.update(LLM_MODE="sim", SDS_MODE="sim", SIM_SEED=str(SEED), SIM_LLM_DELAY_S=SIM_LLM_DELAY_S,
               SIM_TOOL_DELAY_S=SIM_TOOL_DELAY_S, TASK_QUEUE=task_queue,
               API_URL=f"http://127.0.0.1:{API_PORT}", PYTHONUNBUFFERED="1")
    env.update(extra)
    return env


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s)


def secs(a: datetime | None, b: datetime | None) -> float | None:
    return round((b - a).total_seconds(), 3) if a and b else None


# =========================================================================== processes


_ALL_PROCS: list["Proc"] = []   # everything started, killed on exit even if a run raises


class Proc:
    def __init__(self, name: str, module: str, env: dict[str, str], log_path: Path) -> None:
        _ALL_PROCS.append(self)
        self.name = name
        self.log_path = log_path
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log = open(log_path, "w", encoding="utf-8")
        self.p = subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=env,
                                  stdout=self._log, stderr=subprocess.STDOUT)

    @property
    def pid(self) -> int:
        return self.p.pid

    def alive(self) -> bool:
        return self.p.poll() is None

    def real_pid(self) -> int | None:
        """PID of the Python process itself, from its worker_ready line. On Windows a uv venv's
        python.exe is a launcher that runs the real interpreter as a child, so Popen.pid is not it."""
        rec = self.first(lambda r: r.get("msg") == "worker_ready")
        return rec and rec.get("pid")

    def kill9(self) -> None:
        pid = self.real_pid()
        if pid and pid != self.p.pid:
            try:  # SIGKILL on POSIX; on Windows os.kill(pid, SIGTERM) is TerminateProcess
                os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))
            except OSError:
                pass  # already gone
        if self.alive():
            self.p.kill()        # SIGKILL / TerminateProcess on the launcher
        self.p.wait(timeout=30)
        if not self._log.closed:
            self._log.close()

    def records(self) -> list[dict[str, Any]]:
        out = []
        for line in self.log_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("{"):
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
        return out

    def first(self, pred) -> dict[str, Any] | None:
        return next((r for r in self.records() if pred(r)), None)


async def start_worker(name: str, env: dict[str, str], log_path: Path) -> tuple[Proc, datetime]:
    w = Proc(name, "sds_agent.worker", env, log_path)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        rec = w.first(lambda r: r.get("msg") == "worker_ready")
        if rec:
            return w, ts(rec["ready_at"])
        if not w.alive():
            raise RuntimeError(f"worker {name} exited during startup; see {log_path}")
        await asyncio.sleep(0.1)
    raise RuntimeError(f"worker {name} not ready after 60 s; see {log_path}")


async def start_scheduler(env: dict[str, str], log_path: Path) -> Proc:
    """Part 3 slot scheduler for the experiment's pool (TASK_QUEUE in env)."""
    sch = Proc("scheduler", "sds_agent.scheduler", env, log_path)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if sch.first(lambda r: r.get("msg") == "scheduler_ready"):
            return sch
        if not sch.alive():
            raise RuntimeError(f"scheduler exited during startup; see {log_path}")
        await asyncio.sleep(0.1)
    raise RuntimeError(f"scheduler not ready after 60 s; see {log_path}")


async def start_api(env: dict[str, str], log_path: Path, http: httpx.AsyncClient) -> Proc:
    api = Proc("api", "sds_agent.api", env, log_path)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if (await http.get(f"http://127.0.0.1:{API_PORT}/healthz")).status_code == 200:
                return api
        except httpx.HTTPError:
            pass
        if not api.alive():
            raise RuntimeError(f"API exited during startup; see {log_path}")
        await asyncio.sleep(0.2)
    raise RuntimeError("API not ready after 60 s")


# =========================================================================== one run


@dataclass
class Ctx:
    sc: Scenario
    pool: asyncpg.Pool
    http: httpx.AsyncClient
    temporal: Client
    settings: Settings
    logs: Path
    task_queue: str
    calls_rows: list[dict] = field(default_factory=list)


async def request(ctx: Ctx, method: str, url: str, **kw) -> httpx.Response:
    """Retry transport errors (e.g. a keep-alive socket closed by the server at the same moment).
    Safe for POST /jobs because the retry carries the same Idempotency-Key: at most one job."""
    for attempt in range(1, 4):
        try:
            return await ctx.http.request(method, url, **kw)
        except httpx.TransportError as e:
            if attempt == 3:
                raise
            print(f"    (retrying {method} {url.rsplit('/', 2)[-2:]} after {type(e).__name__})", flush=True)
            await asyncio.sleep(0.2 * attempt)
    raise AssertionError


async def submit(ctx: Ctx, run: int) -> str:
    key = f"part1-{ctx.sc.key}-{run}-{uuid.uuid4()}"
    r = await request(ctx, "POST", f"http://127.0.0.1:{API_PORT}/jobs",
                      json={"tenant_id": "part1", "chemicals": CHEMICALS}, headers={"Idempotency-Key": key})
    r.raise_for_status()
    return r.json()["job_id"]


async def wait_terminal(ctx: Ctx, job_id: str) -> dict:
    deadline = time.monotonic() + JOB_TIMEOUT_S
    while time.monotonic() < deadline:
        job = (await request(ctx, "GET", f"http://127.0.0.1:{API_PORT}/jobs/{job_id}")).json()
        if job["status"] in TERMINAL and job["temporal"].get("execution_status") not in (None, "RUNNING"):
            return job
        await asyncio.sleep(0.25)
    raise TimeoutError(f"job {job_id} not terminal after {JOB_TIMEOUT_S} s")


async def wait_exit(proc: Proc, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not proc.alive():
            return True
        await asyncio.sleep(0.05)
    return False


async def run_once(ctx: Ctx, run: int, worker: Proc | None) -> tuple[dict, Proc | None]:
    """Returns (row, worker to keep for the next run)."""
    sc = ctx.sc
    row: dict[str, Any] = {"scenario": sc.key, "run": run, "seed": SEED}
    crash_ts = ready2 = None
    w2: Proc | None = None
    if sc.restart_after_crash:
        w1, ready1 = await start_worker(f"run{run:02d}-w1", child_env(ctx.task_queue, sc.env),
                                        ctx.logs / f"run{run:02d}_w1.log")
        job_id = await submit(ctx, run)
        crashed = await wait_exit(w1, 120)
        exit_seen = datetime.now(timezone.utc)
        w1.kill9()                                          # kill -9 (no-op if it already exited)
        if RESTART_DELAY_S:
            await asyncio.sleep(RESTART_DELAY_S)
        crash = w1.first(lambda r: r.get("msg", "").startswith("CRASH INJECTION") and r.get("job_id") == job_id)
        crash_ts = ts(crash["ts"]) if crash else None
        row.update(crashed=crashed and crash is not None, crash_step=crash and crash.get("step"),
                   crash_ts=crash and crash["ts"], w1_pid=w1.pid)
        spawn = datetime.now(timezone.utc)
        w2, ready2 = await start_worker(f"run{run:02d}-w2", child_env(ctx.task_queue, sc.env),
                                        ctx.logs / f"run{run:02d}_w2.log")
        row.update(restart_ready_ts=ready2.isoformat(), w2_pid=w2.pid, restart_delay_s=RESTART_DELAY_S,
                   crash_to_exit_observed_s=secs(crash_ts, exit_seen), spawn_to_ready_s=secs(spawn, ready2))
        job = await wait_terminal(ctx, job_id)
        first_act = w2.first(lambda r: r.get("msg") == "activity started" and r.get("job_id") == job_id)
        first_step = w2.first(lambda r: r.get("msg") == "attempt started" and r.get("job_id") == job_id)
        # Largest idle gap between consecutive log lines of this job on the restarted worker
        # (the sticky-queue stall shows up here).
        jl = [r for r in w2.records() if r.get("job_id") == job_id]
        gaps = [((ts(b["ts"]) - ts(a["ts"])).total_seconds(), f"{a['msg']} -> {b.get('step')} {b['msg']}")
                for a, b in zip(jl, jl[1:])]
        big = max(gaps, default=(None, None))
        row.update(
            max_idle_gap_after_restart_s=big[0] and round(big[0], 3), max_idle_gap_between=big[1],
            first_activity_after_restart=first_act and f"{first_act['step']}#{first_act['attempt']}",
            resume_ready_to_first_activity_s=secs(ready2, first_act and ts(first_act["ts"])),
            resume_ready_to_first_step_attempt_s=secs(ready2, first_step and ts(first_step["ts"])),
            crash_to_ready_s=secs(crash_ts, ready2),
            crash_to_first_activity_s=secs(crash_ts, first_act and ts(first_act["ts"])),
        )
        row["full_history_replays"] = sum(
            1 for w in (w1, w2) for r in w.records()
            if r.get("msg") == "full history replay" and r.get("job_id") == job_id)
        w2.kill9()
        keep = None
    else:
        job_id = await submit(ctx, run)
        job = await wait_terminal(ctx, job_id)
        row["full_history_replays"] = sum(
            1 for r in worker.records() if r.get("msg") == "full history replay" and r.get("job_id") == job_id)
        keep = worker

    desc = await ctx.temporal.get_workflow_handle(job_id).describe()
    row.update(job_id=job_id, status=job["status"], failure_reason=job["failure_reason"], error=job["error"],
               temporal_status=desc.status.name if desc.status else None,
               completion_s=secs(desc.start_time, desc.close_time),
               tokens_used_counted=job["tokens_used"])

    calls = await ctx.pool.fetch(
        """SELECT call_id, job_id::text, step, seq, attempt, kind, tokens_in, tokens_out, started_at, ended_at,
                  outcome, model, worker FROM calls WHERE job_id = $1::uuid ORDER BY call_id""", job_id)
    for c in calls:
        ctx.calls_rows.append({"scenario": sc.key, "run": run, **{k: (v.isoformat() if isinstance(v, datetime) else v)
                                                                 for k, v in dict(c).items()}})
    pubs = (await request(ctx, "GET", f"{ctx.settings.registry_url}/publications", params={"job_id": job_id})).json()

    def by(kind: str) -> list:
        return [c for c in calls if c["kind"] == kind]

    def repeated(rows: list) -> int:
        return len(rows) - len({c["seq"] for c in rows})

    llm, tool, pub = by("llm"), by("tool"), by("publish")
    row.update(
        llm_calls=len(llm), tool_calls=len(tool), publish_calls=len(pub),
        repeated_llm_calls=repeated(llm), repeated_tool_calls=repeated(tool), repeated_publish_calls=repeated(pub),
        llm_tokens_recorded=sum(c["tokens_in"] + c["tokens_out"] for c in llm),
        registry_publications=pubs["count"],
        registry_created=pubs["requests_by_outcome"].get("created", 0),
        registry_replayed=pubs["requests_by_outcome"].get("replayed", 0),
        duplicate_publications=max(0, pubs["count"] - 1),
    )
    draft = [c for c in calls if c["step"] == "draft_report"]
    gaps = [round((b["started_at"] - a["ended_at"]).total_seconds(), 3)
            for a, b in zip(draft, draft[1:]) if a["ended_at"] and b["started_at"]]
    row["draft_retry_gaps_s"] = ";".join(str(g) for g in gaps)
    ok, notes = verify(sc.key, row, calls)
    row.update(verified=ok, verify_notes="; ".join(notes))
    print(f"  run {run:2d}  {row['status']:9}  {row['completion_s']:>7}s  verified={ok}"
          + (f"  resume={row.get('resume_ready_to_first_activity_s')}s" if sc.restart_after_crash else "")
          + (f"  NOTES: {row['verify_notes']}" if not ok else ""), flush=True)
    return row, keep


def verify(key: str, row: dict, calls: list) -> tuple[bool, list[str]]:
    notes: list[str] = []

    def need(cond: bool, msg: str) -> None:
        if not cond:
            notes.append(msg)

    steps = lambda name: [c for c in calls if c["step"] == name]  # noqa: E731
    need(row["duplicate_publications"] == 0, "duplicate logical publication")
    if key == "s4_transient_exhausted":
        draft = steps("draft_report")
        need(row["status"] == "FAILED", f"status {row['status']} != FAILED")
        need(len(draft) == RETRY_MAXIMUM_ATTEMPTS and all(c["outcome"] == "transient" for c in draft),
             f"draft attempts {[c['outcome'] for c in draft]}")
        need((row["error"] or "").startswith(f"draft_report: TransientError after {RETRY_MAXIMUM_ATTEMPTS} attempts"),
             f"error {row['error']!r}")
        gaps = [float(g) for g in row["draft_retry_gaps_s"].split(";") if g]
        need(len(gaps) == 3 and all(e * 0.9 <= g <= e + 1.5 for g, e in zip(gaps, (1, 2, 4))),
             f"retry gaps {gaps} not ~[1, 2, 4] s")
        need(row["publish_calls"] == 0 and row["registry_publications"] == 0, "published despite failure")
        return not notes, notes

    need(row["status"] == "SUCCEEDED", f"status {row['status']} ({row['error']})")
    need(row["registry_publications"] == 1, f"{row['registry_publications']} publications")
    if key == "baseline":
        need(all(c["outcome"] == "ok" and c["attempt"] == 1 for c in calls), "baseline had a non-ok attempt")
    elif key == "s1_crash_between_steps":
        need(bool(row.get("crashed")) and row.get("crash_step") == "extract", "no crash after extract")
        fe = steps("fetch_sds") + steps("extract")
        need(row["repeated_tool_calls"] == 0 and all(c["attempt"] == 1 and c["outcome"] == "ok" for c in fe),
             "fetch_sds/extract re-executed after restart")
        crash_seq = min(c["seq"] for c in steps("extract"))
        w1 = {c["worker"] for c in fe if c["seq"] <= crash_seq}
        need(len(w1) == 1, f"steps completed before the crash ran on {w1}")
        need(row["repeated_llm_calls"] == 0, "LLM call repeated")
    elif key == "s2_crash_during_call":
        need(bool(row.get("crashed")) and row.get("crash_step") == "draft_report", "no crash during draft_report")
        draft = steps("draft_report")
        need([c["outcome"] for c in draft] == ["crashed", "ok"], f"draft attempts {[c['outcome'] for c in draft]}")
        need(len({c["worker"] for c in draft}) == 2, "retry did not run on the restarted worker")
        need(row["repeated_tool_calls"] == 0, "tool call repeated")
    elif key == "s3_lost_ack":
        pub = steps("publish")
        need([c["outcome"] for c in pub] == ["transient", "transient", "ok"], f"publish attempts {[c['outcome'] for c in pub]}")
        need(row["registry_created"] == 1 and row["registry_replayed"] == 2,
             f"registry requests created={row['registry_created']} replayed={row['registry_replayed']}")
    return not notes, notes


# =========================================================================== main


async def main(key: str, runs: int) -> int:
    sc = SCENARIOS[key]
    settings = Settings.from_env()
    task_queue = f"part1-{sc.key}-{uuid.uuid4().hex[:8]}"
    name = sc.key + (f"__{VARIANT}" if VARIANT else "")
    logs = RESULTS / "logs" / name
    logs.mkdir(parents=True, exist_ok=True)
    for old in logs.glob("*.log"):
        old.unlink()
    started = datetime.now(timezone.utc)
    print(f"== {sc.title}{f' [{VARIANT}]' if VARIANT else ''}: {runs} runs, seed={SEED}, "
          f"sticky={STICKY_S:g}s, restart_delay={RESTART_DELAY_S:g}s, task_queue={task_queue}", flush=True)

    pool = await db.create_pool()
    temporal = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    rows: list[dict] = []
    # keepalive_expiry below uvicorn's 5 s keep-alive timeout, so idle sockets are not reused as the server closes them.
    async with httpx.AsyncClient(timeout=15, limits=httpx.Limits(keepalive_expiry=2.0)) as http:
        ctx = Ctx(sc, pool, http, temporal, settings, logs, task_queue)
        worker = None
        try:
            await start_api(child_env(task_queue, {}), logs / "api.log", http)
            await start_scheduler(child_env(task_queue, {}), logs / "scheduler.log")
            if not sc.restart_after_crash:
                worker, _ = await start_worker("w", child_env(task_queue, sc.env), logs / "worker.log")
            for run in range(1, runs + 1):
                row, worker = await run_once(ctx, run, worker)
                rows.append(row)
        finally:
            for p in _ALL_PROCS:
                p.kill9()
            await pool.close()

    RESULTS.mkdir(parents=True, exist_ok=True)
    _write_csv(RESULTS / f"{name}_runs.csv", rows)
    _write_csv(RESULTS / f"{name}_calls.csv", ctx.calls_rows)
    meta = {"scenario": sc.key, "variant": VARIANT or None, "title": sc.title, "runs": runs, "seed": SEED,
            "chemicals": CHEMICALS, "restart_delay_s": RESTART_DELAY_S,
            "scenario_env": sc.env, "sim_llm_delay_s": float(SIM_LLM_DELAY_S), "sim_tool_delay_s": float(SIM_TOOL_DELAY_S),
            "llm_mode": "sim", "sds_mode": "sim", "task_queue": task_queue,
            "worker_sticky_timeout_s": STICKY_S,
            "started_at": started.isoformat(), "finished_at": datetime.now(timezone.utc).isoformat(),
            "python": sys.version.split()[0], "platform": platform.platform(), "machine": platform.machine(),
            "cpu_count": os.cpu_count()}
    (RESULTS / f"{name}_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    failed = [r["run"] for r in rows if not r["verified"]]
    print(f"== {sc.key}: {len(rows) - len(failed)}/{len(rows)} runs verified"
          + (f"; FAILED runs {failed}" if failed else ""), flush=True)
    return 1 if failed else 0


def _write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    cols: list[str] = []
    for r in rows:
        cols += [k for k in r if k not in cols]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=sorted(SCENARIOS))
    ap.add_argument("--runs", type=int, default=int(os.environ.get("RUNS", "10")))
    a = ap.parse_args()
    sys.exit(asyncio.run(main(a.scenario, a.runs)))
