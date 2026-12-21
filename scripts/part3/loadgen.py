"""Part 3 load generator: multi-tenant job stream against the real stack, fifo vs fair.

    python scripts/part3/loadgen.py calibrate              # capacity at full slots -> <results>/calibration.json
    python scripts/part3/loadgen.py run --policy fair --seed 11
    python scripts/part3/loadgen.py all                    # calibrate + 3 seeds x 2 policies

Each run starts its own API (:8300), worker and scheduler on a fresh task queue (pool), with
GLOBAL_MAX_ACTIVE_STEPS=4, TENANT_MAX_ACTIVE_STEPS=2 and admission limits, and drives it only
through the HTTP API:

  * 3 tenants; A submits 4x as many jobs as B and C. 2 classes: short (every slot step ~1 s) and
    long (~10 s), simulated LLM, no failures. 10% of jobs require approval; the generator approves
    each 15 s after it enters WAITING_EVENT (waiting must hold no slot).
  * Poisson arrivals from a seeded RNG, in three phases relative to the calibrated capacity C (jobs/s):
    steady 0.6 C, burst 2 C for 60 s, recovery 0.3 C until the slot queue has drained.
  * The arrival stream depends only on the seed, so both policies see the same jobs (recovery stops once
    the queue has drained, so a run that drains sooner submits fewer of the low-rate recovery jobs).
  * A 429 (admission control) is recorded and not retried: the job is counted as rejected.

Run scripts: make part3 (scripts/part3/run_final.sh, the reported results), make part3-pilot and
make part3-nocap-pilot. They set PART3_RESULTS_DIR, PART3_TENANT_MAX_ACTIVE_STEPS (4 = no per-tenant cap),
PART3_PROFILE and PART3_CALIBRATION_FROM (reuse a capacity, so the arrival streams of a seed are identical).

Final run (make part3-final): PART3_PROFILE=final -> steady 800 s, recovery FIXED at 270 s (no early
cut), so every cell gets the byte-identical arrival list per seed; its SHA-256 is stored in runs.json.

Outputs in PART3_RESULTS_DIR (default results/part3_final/cap): runs.json (parameters, seeds, capacity, phase times per run),
runs/<run>_{submissions,jobs,slots,admissions,transitions}.csv, logs/<run>/.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import math
import os
import platform
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts" / "part1"))

import asyncpg  # noqa: E402
import httpx  # noqa: E402

import runner as p1  # noqa: E402  (process helpers from Part 1)
from sds_agent import db  # noqa: E402
from sds_agent.config import JOB_CLASS_STEP_S  # noqa: E402

p1.API_PORT = int(os.environ.get("PART3_API_PORT", "8300"))
API = f"http://127.0.0.1:{p1.API_PORT}"
RESULTS = ROOT / os.environ.get("PART3_RESULTS_DIR", "results/part3_final/cap")      # relative to the repo root
CALIBRATION_FROM = os.environ.get("PART3_CALIBRATION_FROM")                    # reuse a calibration (ablation)
PROFILE = os.environ.get("PART3_PROFILE", "pilot")                             # pilot | final
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}

PARAMS: dict[str, Any] = {
    "global_max_active_steps": 4,
    "tenant_max_active_steps": int(os.environ.get("PART3_TENANT_MAX_ACTIVE_STEPS", "2")),
    "tenant_weights": "",                       # equal weights
    "tenant_mix": {"A": 4, "B": 1, "C": 1},     # relative submission rates
    "class_mix": {"short": 0.75, "long": 0.25},
    "class_step_s": JOB_CLASS_STEP_S,
    "approval_rate": 0.10,
    "approve_after_s": 15,
    "ttl_s": {"short": 150, "long": 300},       # deadline = created_at + ttl (queue time counts)
    "max_accepted_jobs": 30,                    # admission: non-terminal jobs in the pool
    "tenant_max_accepted": 20,
    "admission_retry_after_s": 5,
    "profile": PROFILE,
    "phases": [                                 # load x capacity, duration
        {"name": "steady", "x": 0.6, "duration_s": 75},
        {"name": "burst", "x": 2.0, "duration_s": 60},
        {"name": "recovery", "x": 0.3, "min_s": 30, "max_s": 120, "drained_quiet_s": 8},
    ] if PROFILE == "pilot" else [              # final: n >= 20 per tenant x class pooled, identical streams
        {"name": "steady", "x": 0.6, "duration_s": 800},
        {"name": "burst", "x": 2.0, "duration_s": 60},
        {"name": "recovery", "x": 0.3, "duration_s": 270},   # fixed: > the slowest pilot cell's drain
    ] if PROFILE == "final" else [              # smoke: a 2-minute self-test of the final code path
        {"name": "steady", "x": 0.6, "duration_s": 20},
        {"name": "burst", "x": 2.0, "duration_s": 15},
        {"name": "recovery", "x": 0.3, "duration_s": 40},
    ],
    "final_wait_max_s": 240,
    "sim_llm_delay_s": 0.05,
    "sim_tool_delay_s": 0.05,
    "sched_interval_s": 0.05,
    "sched_aging_s": 30,
    "slot_lease_ttl_s": 30,
    "seeds": [11, 22, 33],
    "policies": ["fifo", "fair"],
    "calibration": {"jobs": 16, "tenants": ["A", "B", "C"], "max_s": 150},
}


def now() -> datetime:
    return datetime.now(timezone.utc)


def child_env(task_queue: str, policy: str, seed: int) -> dict[str, str]:
    return p1.child_env(task_queue, {
        "SCHED_POLICY": policy, "SIM_SEED": str(seed),
        "GLOBAL_MAX_ACTIVE_STEPS": str(PARAMS["global_max_active_steps"]),
        "TENANT_MAX_ACTIVE_STEPS": str(PARAMS["tenant_max_active_steps"]),
        "TENANT_WEIGHTS": PARAMS["tenant_weights"],
        "MAX_ACCEPTED_JOBS": str(PARAMS["max_accepted_jobs"]),
        "TENANT_MAX_ACCEPTED": str(PARAMS["tenant_max_accepted"]),
        "ADMISSION_RETRY_AFTER_S": str(PARAMS["admission_retry_after_s"]),
        "SIM_LLM_DELAY_S": str(PARAMS["sim_llm_delay_s"]), "SIM_TOOL_DELAY_S": str(PARAMS["sim_tool_delay_s"]),
        "SCHED_INTERVAL_S": str(PARAMS["sched_interval_s"]), "SCHED_AGING_S": str(PARAMS["sched_aging_s"]),
        "SLOT_LEASE_TTL_S": str(PARAMS["slot_lease_ttl_s"]),
    })


def arrivals(seed: int, capacity: float) -> dict[str, list[dict]]:
    """Seeded Poisson arrivals per phase (offsets from the phase start). Recovery is generated up to
    its max duration and cut when the queue has drained."""
    rng = random.Random(f"part3:{seed}")
    tenants, weights = zip(*PARAMS["tenant_mix"].items())
    classes, cw = zip(*PARAMS["class_mix"].items())
    out: dict[str, list[dict]] = {}
    for ph in PARAMS["phases"]:
        rate = ph["x"] * capacity
        horizon = ph.get("duration_s") or ph["max_s"]      # duration_s: fixed phase; else max_s (cut early)
        t, lst = 0.0, []
        while True:
            t += rng.expovariate(rate)
            if t >= horizon:
                break
            lst.append({"offset_s": round(t, 3), "tenant": rng.choices(tenants, weights)[0],
                        "job_class": rng.choices(classes, cw)[0],
                        "approval": rng.random() < PARAMS["approval_rate"],
                        "chemical": f"CHEM-{rng.randint(1, 500):03d}"})
        out[ph["name"]] = lst
    return out


def stream_sha256(stream: dict[str, list[dict]]) -> str:
    """Hash of the generated arrival list (canonical JSON): equal hashes = byte-identical job streams."""
    return hashlib.sha256(json.dumps(stream, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class Run:
    def __init__(self, name: str, policy: str, seed: int, http: httpx.AsyncClient, pool: asyncpg.Pool) -> None:
        self.name, self.policy, self.seed, self.http, self.pool = name, policy, seed, http, pool
        self.task_queue = f"part3-{name}-{uuid.uuid4().hex[:6]}"
        self.logs = RESULTS / "logs" / name
        self.submissions: list[dict] = []
        self.tasks: list[asyncio.Task] = []
        self.approvals: list[dict] = []

    async def start(self) -> None:
        try:        # a leftover API (e.g. of a killed earlier run) would answer for this run: refuse
            if (await self.http.get(f"{API}/healthz")).status_code == 200:
                raise RuntimeError(f"something already serves {API}: stop the leftover API process first")
        except httpx.HTTPError:
            pass
        self.logs.mkdir(parents=True, exist_ok=True)
        for old in self.logs.glob("*.log"):
            old.unlink()
        env = child_env(self.task_queue, self.policy, self.seed)
        await p1.start_api(env, self.logs / "api.log", self.http)
        await p1.start_worker("w", env, self.logs / "worker.log")
        await p1.start_scheduler(env, self.logs / "scheduler.log")

    def stop(self) -> None:
        for p in list(p1._ALL_PROCS):
            p.kill9()
            p1._ALL_PROCS.remove(p)

    async def submit(self, a: dict, phase: str) -> None:
        body = {"tenant_id": a["tenant"], "chemicals": [a["chemical"]], "job_class": a["job_class"],
                "require_approval": a["approval"], "deadline_s": PARAMS["ttl_s"][a["job_class"]]}
        t0 = now()
        try:
            r = await self.http.post(f"{API}/jobs", json=body, headers={"Idempotency-Key": str(uuid.uuid4())})
            status, js = r.status_code, (r.json() if r.content else {})
        except httpx.HTTPError as e:
            status, js, r = 0, {"error": repr(e)}, None
        row = {"phase": phase, "submitted_at": t0.isoformat(), "tenant": a["tenant"], "job_class": a["job_class"],
               "approval": a["approval"], "http": status, "job_id": js.get("job_id"),
               "retry_after": r.headers.get("Retry-After") if r is not None else None,
               "reject_reason": (js.get("detail") or {}).get("reason") if status == 429 else None,
               "rtt_s": round((now() - t0).total_seconds(), 4)}
        self.submissions.append(row)
        if status == 201 and a["approval"]:
            self.tasks.append(asyncio.create_task(self.approver(row["job_id"])))

    async def approver(self, jid: str) -> None:
        """Approve PARAMS['approve_after_s'] after the job enters WAITING_EVENT."""
        while True:
            j = (await self.http.get(f"{API}/jobs/{jid}")).json()
            if j["status"] in TERMINAL:
                return
            if j["status"] == "WAITING_EVENT" and j.get("approval_id"):
                break
            await asyncio.sleep(0.5)
        waiting_seen = now()
        await asyncio.sleep(PARAMS["approve_after_s"])
        r = await self.http.post(f"{API}/jobs/{jid}/events", json={
            "event_id": str(uuid.uuid4()), "type": "approve", "payload": {"approval_id": j["approval_id"]}})
        self.approvals.append({"job_id": jid, "waiting_seen_at": waiting_seen.isoformat(),
                               "approved_at": now().isoformat(), "http": r.status_code})

    async def pending_slots(self) -> int:
        return await self.pool.fetchval(
            "SELECT count(*) FROM slot_requests WHERE task_queue = $1 AND state = 'pending'", self.task_queue)

    async def unfinished(self) -> int:
        return await self.pool.fetchval(
            "SELECT count(*) FROM jobs WHERE task_queue = $1 AND status IN ('QUEUED','RUNNING','WAITING_EVENT')",
            self.task_queue)

    async def drive(self, stream: dict[str, list[dict]]) -> list[dict]:
        phases = []
        for ph in PARAMS["phases"]:
            start, started_at, lst = time.monotonic(), now(), stream[ph["name"]]
            if "duration_s" in ph:          # fixed-length phase (all phases of the final profile)
                for a in lst:
                    wait = start + a["offset_s"] - time.monotonic()
                    if wait > 0:
                        await asyncio.sleep(wait)
                    self.tasks.append(asyncio.create_task(self.submit(a, ph["name"])))
                rest = start + ph["duration_s"] - time.monotonic()
                if rest > 0:
                    await asyncio.sleep(rest)
            else:
                # Keep the recovery load on until the slot queue has been empty for drained_quiet_s.
                idx, quiet = 0, None
                while True:
                    el = time.monotonic() - start
                    if el >= ph["max_s"]:
                        break
                    if el >= ph["min_s"]:
                        if await self.pending_slots() == 0:
                            quiet = quiet or time.monotonic()
                            if time.monotonic() - quiet >= ph["drained_quiet_s"]:
                                break
                        else:
                            quiet = None
                    while idx < len(lst) and lst[idx]["offset_s"] <= el:
                        self.tasks.append(asyncio.create_task(self.submit(lst[idx], ph["name"])))
                        idx += 1
                    await asyncio.sleep(0.25)
            phases.append({"name": ph["name"], "x": ph["x"], "start": started_at.isoformat(), "end": now().isoformat(),
                           "submitted": sum(1 for s in self.submissions if s["phase"] == ph["name"])})
            print(f"    phase {ph['name']:8} {phases[-1]['submitted']:3d} submitted, "
                  f"{(datetime.fromisoformat(phases[-1]['end']) - started_at).total_seconds():5.1f} s, "
                  f"pending slots {await self.pending_slots()}, unfinished jobs {await self.unfinished()}", flush=True)
        end = time.monotonic() + PARAMS["final_wait_max_s"]
        while await self.unfinished() and time.monotonic() < end:
            await asyncio.sleep(1.0)
        await asyncio.gather(*self.tasks, return_exceptions=True)
        return phases

    async def export(self) -> dict[str, int]:
        tq = self.task_queue
        q = {
            "jobs": """SELECT j.job_id, j.tenant_id, j.job_class, j.require_approval, j.status, j.created_at, j.deadline,
                              j.failure_reason,
                              (SELECT min(at) FROM transitions t WHERE t.job_id = j.job_id AND t.to_status = 'RUNNING') AS first_running_at,
                              (SELECT max(at) FROM transitions t WHERE t.job_id = j.job_id
                                 AND t.to_status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')) AS ended_at,
                              (SELECT max(recorded_at) FROM transitions t WHERE t.job_id = j.job_id
                                 AND t.to_status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')) AS ended_recorded_at
                         FROM jobs j WHERE j.task_queue = $1 ORDER BY j.created_at""",
            "slots": "SELECT * FROM slot_requests WHERE task_queue = $1 ORDER BY requested_at",
            "admissions": "SELECT * FROM admissions WHERE task_queue = $1 ORDER BY id",
            "transitions": """SELECT t.* FROM transitions t JOIN jobs j USING (job_id) WHERE j.task_queue = $1
                               ORDER BY t.job_id, t.seq""",
        }
        out = RESULTS / "runs"
        out.mkdir(parents=True, exist_ok=True)
        counts = {}
        for name, sql in q.items():
            rows = [{k: (v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, uuid.UUID) else v)
                     for k, v in dict(r).items()} for r in await self.pool.fetch(sql, tq)]
            p1._write_csv(out / f"{self.name}_{name}.csv", rows)
            counts[name] = len(rows)
        p1._write_csv(out / f"{self.name}_submissions.csv", self.submissions)
        p1._write_csv(out / f"{self.name}_approvals.csv", self.approvals)
        return counts

    @staticmethod
    def backlog_cleared(rows, phases: list[dict]) -> dict[str, Any]:
        """When did the burst backlog clear: the first moment after the burst end with no slot request
        pending. Reported, not a hard check (a cell that never cleared would still finish in the tail)."""
        burst_end = datetime.fromisoformat(next(p["end"] for p in phases if p["name"] == "burst"))
        rec_end = datetime.fromisoformat(phases[-1]["end"])
        ev = []
        for r in rows:
            end = r["granted_at"] or r["released_at"]
            ev += [(r["requested_at"], 1), (end or datetime.max.replace(tzinfo=timezone.utc), -1)]
        ev.sort(key=lambda e: (e[0], e[1]))
        pend, cleared = 0, None
        for t, d in ev:
            pend += d
            if pend == 0 and t >= burst_end:
                cleared = t
                break
        if cleared is None:     # queue already empty at the burst end?
            if not any(r["requested_at"] <= burst_end < (r["granted_at"] or r["released_at"] or rec_end)
                       for r in rows):
                cleared = burst_end
        after = round((cleared - burst_end).total_seconds(), 1) if cleared else None
        return {"backlog_cleared_after_burst_s": after,
                "backlog_cleared_before_recovery_end": bool(cleared and cleared <= rec_end)}

    async def checks(self, phases: list[dict]) -> dict[str, Any]:
        """Hard invariants of the run (from the slot table): caps, no leaked slots, waiting holds none."""
        tq = self.task_queue
        rows = await self.pool.fetch("SELECT * FROM slot_requests WHERE task_queue = $1", tq)
        ev = []
        for r in rows:
            if r["granted_at"]:
                ev += [(r["granted_at"], 1, r["tenant_id"]), (r["released_at"] or now(), -1, r["tenant_id"])]
        ev.sort(key=lambda e: (e[0], e[1]))
        tot, per, mx, mxt = 0, {}, 0, {}
        for _, d, t in ev:
            tot += d
            per[t] = per.get(t, 0) + d
            mx, mxt[t] = max(mx, tot), max(mxt.get(t, 0), per[t])
        overlap = await self.pool.fetchval(
            """SELECT count(*) FROM slot_requests s
                 JOIN transitions w ON w.job_id = s.job_id AND w.to_status = 'WAITING_EVENT'
                 JOIN LATERAL (SELECT min(at) AS at FROM transitions n WHERE n.job_id = w.job_id AND n.seq > w.seq) n ON true
                WHERE s.task_queue = $1 AND s.granted_at IS NOT NULL
                  AND s.granted_at < COALESCE(n.at, 'infinity') AND COALESCE(s.released_at, 'infinity') > w.at""", tq)
        left = sum(1 for r in rows if r["state"] in ("pending", "granted"))
        return {"max_active_total": mx, "max_active_per_tenant": mxt, "slots_held_while_waiting": overlap,
                "slots_left_pending_or_granted": left, **self.backlog_cleared(rows, phases),
                "ok": mx <= PARAMS["global_max_active_steps"]
                      and all(v <= PARAMS["tenant_max_active_steps"] for v in mxt.values())
                      and overlap == 0 and left == 0}


async def calibrate(http: httpx.AsyncClient, pool: asyncpg.Pool) -> dict:
    """Capacity C (jobs/s at full slots) for the workload mix: GLOBAL cap x utilization / E[slot-s per job]."""
    cal = PARAMS["calibration"]
    run = Run("calibration", "fair", 1, http, pool)
    print(f"== calibration: {cal['jobs']} jobs at once, task_queue={run.task_queue}", flush=True)
    await run.start()
    try:
        rng = random.Random("part3:calibration")
        n_long = round(cal["jobs"] * PARAMS["class_mix"]["long"])
        classes = ["long"] * n_long + ["short"] * (cal["jobs"] - n_long)
        rng.shuffle(classes)
        t0 = now()
        await asyncio.gather(*(run.submit({"tenant": cal["tenants"][i % 3], "job_class": c, "approval": False,
                                           "chemical": f"CHEM-{100 + i:03d}"}, "calibration")
                               for i, c in enumerate(classes)))
        end = time.monotonic() + cal["max_s"]
        while await run.unfinished() and time.monotonic() < end:
            await asyncio.sleep(1.0)
        rows = await pool.fetch("SELECT * FROM slot_requests WHERE task_queue = $1 AND granted_at IS NOT NULL",
                                run.task_queue)
        hold = {c: [(r["released_at"] - r["granted_at"]).total_seconds() for r in rows if r["job_class"] == c]
                for c in PARAMS["class_mix"]}
        steps = {c: len([r for r in rows if r["job_class"] == c]) / max(1, classes.count(c)) for c in PARAMS["class_mix"]}
        # utilization while there was a backlog (some request pending)
        t_start = min(r["requested_at"] for r in rows)
        t_last_grant = max(r["granted_at"] for r in rows)
        busy = sum((min(r["released_at"], t_last_grant) - max(r["granted_at"], t_start)).total_seconds()
                   for r in rows if r["granted_at"] < t_last_grant)
        util = busy / (PARAMS["global_max_active_steps"] * (t_last_grant - t_start).total_seconds())
        slot_s_per_job = sum(PARAMS["class_mix"][c] * steps[c] * (sum(hold[c]) / len(hold[c])) for c in hold)
        slot_s_per_job *= 1 + PARAMS["approval_rate"] / 4          # approval jobs make one more decision
        capacity = PARAMS["global_max_active_steps"] * util / slot_s_per_job
        done = await pool.fetchval("SELECT count(*) FROM jobs WHERE task_queue = $1 AND status = 'SUCCEEDED'",
                                   run.task_queue)
        res = {"task_queue": run.task_queue, "jobs": cal["jobs"], "succeeded": done, "started_at": t0.isoformat(),
               "mean_hold_s": {c: round(sum(v) / len(v), 3) for c, v in hold.items()},
               "steps_per_job": {c: round(v, 2) for c, v in steps.items()},
               "slot_utilization_with_backlog": round(util, 3), "slot_s_per_job": round(slot_s_per_job, 3),
               "capacity_jobs_per_s": round(capacity, 4),
               "dispatch_s_p95": _p95([(r["started_at"] - r["granted_at"]).total_seconds() for r in rows
                                       if r["started_at"]])}
        print(f"   capacity {capacity:.3f} jobs/s (hold short {res['mean_hold_s']['short']} s, "
              f"long {res['mean_hold_s']['long']} s, utilization {util:.2f})", flush=True)
        RESULTS.mkdir(parents=True, exist_ok=True)
        (RESULTS / "calibration.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
        await run.export()
        return res
    finally:
        run.stop()


def _p95(xs: list[float]) -> float | None:
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, math.ceil(0.95 * len(xs)) - 1)], 3) if xs else None


async def one_run(http, pool, policy: str, seed: int, capacity: float) -> dict:
    run = Run(f"{policy}_s{seed}", policy, seed, http, pool)
    stream = arrivals(seed, capacity)
    digest = stream_sha256(stream)
    print(f"== run {run.name}: capacity {capacity:.3f} jobs/s, arrivals "
          + ", ".join(f"{k} {len(v)}" for k, v in stream.items()) + f", stream sha256 {digest[:12]}, task_queue={run.task_queue}", flush=True)
    await run.start()
    t0 = now()
    try:
        phases = await run.drive(stream)
        counts = await run.export()
        checks = await run.checks(phases)
    finally:
        run.stop()
    acc = sum(1 for s in run.submissions if s["http"] == 201)
    rej = sum(1 for s in run.submissions if s["http"] == 429)
    other = len(run.submissions) - acc - rej
    info = {"name": run.name, "policy": policy, "seed": seed, "task_queue": run.task_queue,
            "started_at": t0.isoformat(), "finished_at": now().isoformat(), "phases": phases,
            "submitted": len(run.submissions), "accepted": acc, "rejected_429": rej, "other_http": other,
            "exported": counts, "checks": checks, "stream_sha256": digest, "capacity_jobs_per_s": capacity,
            "stream_counts": {k: len(v) for k, v in stream.items()}}
    print(f"   {run.name}: accepted {acc}, rejected {rej}, other {other}; caps max {checks['max_active_total']} "
          f"/ {checks['max_active_per_tenant']}; held while waiting {checks['slots_held_while_waiting']}; "
          f"backlog cleared {checks['backlog_cleared_after_burst_s']} s after the burst "
          f"(before recovery end: {checks['backlog_cleared_before_recovery_end']}); "
          f"ok={checks['ok'] and other == 0}", flush=True)
    return info


async def amain(cmd: str, policy: str | None, seed: int | None) -> int:
    pool = await db.create_pool()
    await db.ensure_schema(pool)
    stale = await pool.fetchval("SELECT count(*) FROM jobs WHERE task_queue LIKE 'part3-%' AND "
                                "status IN ('QUEUED','RUNNING','WAITING_EVENT') AND deadline > now()")
    if stale:
        print(f"note: {stale} unfinished part3 jobs of earlier runs (other pools; they do not affect this run)")
    runs_path = RESULTS / "runs.json"
    async with httpx.AsyncClient(timeout=30, limits=httpx.Limits(keepalive_expiry=2.0, max_connections=200)) as http:
        try:
            if cmd in ("all", "run") and CALIBRATION_FROM:
                src = ROOT / CALIBRATION_FROM
                cal = dict(json.loads(src.read_text()), reused_from=CALIBRATION_FROM)
                RESULTS.mkdir(parents=True, exist_ok=True)
                (RESULTS / "calibration.json").write_text(json.dumps(cal, indent=2), encoding="utf-8")
                print(f"== calibration reused from {CALIBRATION_FROM}: capacity {cal['capacity_jobs_per_s']:.3f} jobs/s",
                      flush=True)
            elif cmd in ("calibrate", "all"):
                cal = await calibrate(http, pool)
            else:
                cal = json.loads((RESULTS / "calibration.json").read_text())
            capacity = cal["capacity_jobs_per_s"]
            todo = ([(p, s) for s in PARAMS["seeds"] for p in PARAMS["policies"]] if cmd == "all"
                    else [(policy, seed)] if cmd == "run" else [])
            doc = json.loads(runs_path.read_text()) if runs_path.is_file() and cmd == "run" else {"runs": []}
            ran = []
            for pol, sd in todo:
                info = await one_run(http, pool, pol, sd, capacity)
                ran.append(info["name"])
                streams = doc.setdefault("streams", {})
                if streams.get(str(sd), info["stream_sha256"]) != info["stream_sha256"]:
                    raise RuntimeError(f"seed {sd}: stream hash {info['stream_sha256'][:12]} differs from the one "
                                       f"already in {runs_path} ({streams[str(sd)][:12]}): parameters changed")
                streams[str(sd)] = info["stream_sha256"]
                doc["runs"] = [r for r in doc["runs"] if r["name"] != info["name"]] + [info]
                doc.update(params=PARAMS, calibration=cal, environment={
                    "python": sys.version.split()[0], "platform": platform.platform(), "cpu_count": os.cpu_count()})
                RESULTS.mkdir(parents=True, exist_ok=True)
                runs_path.write_text(json.dumps(doc, indent=2, default=str), encoding="utf-8")
        finally:
            for p in p1._ALL_PROCS:
                p.kill9()
            await pool.close()
    if cmd == "calibrate":
        return 0
    bad = [r["name"] for r in doc["runs"] if (cmd == "all" or r["name"] in ran)
           and not (r["checks"]["ok"] and r["other_http"] == 0)]
    print("== all runs ok" if not bad else f"== FAILED runs: {bad}")
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["calibrate", "run", "all"])
    ap.add_argument("--policy", choices=PARAMS["policies"])
    ap.add_argument("--seed", type=int)
    a = ap.parse_args()
    if a.cmd == "run" and (a.policy is None or a.seed is None):
        ap.error("run needs --policy and --seed")
    sys.exit(asyncio.run(amain(a.cmd, a.policy, a.seed)))
