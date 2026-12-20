"""Part 2 experiments: event-driven lifecycle (approval, dedup, late events, races, restart while waiting).

    python scripts/part2/runner.py <e1|e2|e3|e4|e5|e6> [--runs N]

Each experiment starts its own API (port 8200) and worker on a fresh task queue, drives jobs only
through the HTTP API (and kill -9 for E6), and writes results/part2/:

    <exp>_jobs.csv          one row per job: outcome, checks, latencies
    <exp>_events.csv        the `events` rows of those jobs (dedup / late / applied_at)
    <exp>_transitions.csv   the `transitions` rows of those jobs
    <exp>_calls.csv         the `calls` rows (activity attempts)
    <exp>_meta.json         parameters
    logs/<exp>/             JSON logs of the processes

Simulated LLM and SDS store (fast: LLM 0.3 s, tool 0.05 s). Jobs use require_approval=true.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import random
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts" / "part1"))

import asyncpg  # noqa: E402
import httpx  # noqa: E402
from temporalio.api.enums.v1 import EventType  # noqa: E402
from temporalio.client import Client  # noqa: E402

import runner as p1  # noqa: E402  (process helpers from Part 1)
from sds_agent import db  # noqa: E402
from sds_agent.config import Settings  # noqa: E402

p1.API_PORT = int(os.environ.get("PART2_API_PORT", "8200"))
API = f"http://127.0.0.1:{p1.API_PORT}"
RESULTS = Path(os.environ.get("PART2_RESULTS_DIR") or ROOT / "results" / "part2")
if not RESULTS.is_absolute():
    RESULTS = ROOT / RESULTS
TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")
SEED = int(os.environ.get("PART2_SEED", "7"))
SIM_LLM_DELAY_S = os.environ.get("PART2_SIM_LLM_DELAY_S", "0.3")
SIM_TOOL_DELAY_S = os.environ.get("PART2_SIM_TOOL_DELAY_S", "0.05")
CONCURRENCY = int(os.environ.get("PART2_CONCURRENCY", "10"))
# E5 holds a step open in every in-flight job and fires three actions at once; at 10 parallel jobs the
# single worker process on a laptop starts timing out workflow tasks (10 s), which distorts the race.
E5_CONCURRENCY = int(os.environ.get("PART2_E5_CONCURRENCY", "3"))


def concurrency_for(key: str) -> int:
    return 1 if key in ("e5b", "e6") else min(CONCURRENCY, E5_CONCURRENCY) if key == "e5" else CONCURRENCY
CHEMICALS = ["CHEM-101"]


@dataclass
class Exp:
    key: str
    title: str
    runs: int
    worker_env: dict[str, str] = field(default_factory=dict)


EXPS = {
    "e1": Exp("e1_approval_on_time", "E1 approval arrives on time", 20),
    # Amendment: high-hazard chemicals from the real SDS store, require_approval=false, and the agent is scripted
    # to say "finish" at once -> the workflow must still wait for approval (approval_forced).
    "e1b": Exp("e1b_forced_approval", "E1b high-hazard job, agent says finish: approval forced", 6,
               {"SDS_MODE": "real", "SIM_DECIDE_SCRIPT": "finish"}),
    "e2": Exp("e2_no_approval_timeout", "E2 no approval: TIMED_OUT at the deadline (ttl 20 s)", 5),
    "e3": Exp("e3_duplicate_approve", "E3 the same approve event sent 3 times", 10),
    "e4": Exp("e4_late_approve", "E4 approve after cancel / after timeout", 10),
    "e5": Exp("e5_race", "E5 race: step completion + approve + cancel fired together", 50,
              {"SIM_HOLD_STEP": "draft_report"}),
    # Sticky timeout 2 s on the killed worker only shortens the wait after the restart; no workflow task can
    # start while no worker runs, so both events are pending when the new worker takes the first task.
    "e5b": Exp("e5b_same_task_precedence", "E5b approve + cancel forced into the same workflow task", 10,
               {"WORKER_STICKY_TIMEOUT_S": "2"}),
    "e6": Exp("e6_restart_while_waiting", "E6 kill -9 the worker while WAITING_EVENT, restart, approve", 5),
}

_CONTROLLED = ("CRASH_", "FAULT_", "SIM_", "LLM_MODE", "SDS_MODE", "TASK_QUEUE", "API_URL")


def child_env(task_queue: str, extra: dict[str, str]) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(_CONTROLLED)}
    env.setdefault("GLOBAL_MAX_ACTIVE_STEPS", "1000")   # Part 3 scheduler: never the limit here
    env.setdefault("TENANT_MAX_ACTIVE_STEPS", "1000")
    env.update(LLM_MODE="sim", SDS_MODE="sim", SIM_SEED=str(SEED), SIM_LLM_DELAY_S=SIM_LLM_DELAY_S,
               SIM_TOOL_DELAY_S=SIM_TOOL_DELAY_S, TASK_QUEUE=task_queue, API_URL=API, PYTHONUNBUFFERED="1")
    env.update(extra)
    return env


def now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class Ctx:
    exp: Exp
    http: httpx.AsyncClient
    pool: asyncpg.Pool
    temporal: Client
    settings: Settings
    logs: Path
    task_queue: str
    worker: p1.Proc | None = None


# =========================================================================== API helpers


async def create(ctx: Ctx, *, deadline_s: int | None = None, chemicals: list[str] | None = None,
                 require_approval: bool = True) -> str:
    body: dict[str, Any] = {"tenant_id": "part2", "chemicals": chemicals or CHEMICALS,
                            "require_approval": require_approval}
    if deadline_s:
        body["deadline_s"] = deadline_s
    r = await ctx.http.post(f"{API}/jobs", json=body, headers={"Idempotency-Key": str(uuid.uuid4())})
    r.raise_for_status()
    return r.json()["job_id"]


async def get(ctx: Ctx, jid: str) -> dict:
    return (await ctx.http.get(f"{API}/jobs/{jid}")).json()


async def wait_for(ctx: Ctx, jid: str, pred, timeout: float = 120) -> dict:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        job = await get(ctx, jid)
        if pred(job):
            return job
        await asyncio.sleep(0.05)
    raise TimeoutError(f"{jid}: condition not reached; last status {job['status']}")


async def wait_terminal(ctx: Ctx, jid: str, timeout: float = 120) -> dict:
    return await wait_for(ctx, jid, lambda j: j["status"] in TERMINAL
                          and j["temporal"].get("execution_status") not in (None, "RUNNING"), timeout)


async def send(ctx: Ctx, jid: str, etype: str, approval_id: str | None = None, event_id: str | None = None,
               delay: float = 0.0) -> dict:
    if delay:
        await asyncio.sleep(delay)
    eid = event_id or str(uuid.uuid4())
    t0 = now()
    if etype == "cancel":
        r = await ctx.http.post(f"{API}/jobs/{jid}/cancel", json={"event_id": eid, "reason": ctx.exp.key})
    else:
        r = await ctx.http.post(f"{API}/jobs/{jid}/events",
                                json={"event_id": eid, "type": etype, "payload": {"approval_id": approval_id}})
    body = r.json()
    body = body.get("detail", body) if r.status_code == 409 else body
    return {"type": etype, "event_id": eid, "http": r.status_code, "sent_at": t0.isoformat(),
            "rtt_s": round((now() - t0).total_seconds(), 4),
            "outcome": body.get("outcome") if isinstance(body, dict) else None,
            "duplicate": body.get("duplicate") if isinstance(body, dict) else None,
            "reason": body.get("reason") if isinstance(body, dict) else str(body)}


async def release(ctx: Ctx, jid: str, step: str, delay: float) -> dict:
    await asyncio.sleep(delay)
    t0 = now()
    await ctx.pool.execute("INSERT INTO step_releases (job_id, step) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                           uuid.UUID(jid), step)
    return {"type": "release", "sent_at": t0.isoformat()}


def waiting(j: dict) -> bool:
    return j["status"] == "WAITING_EVENT" and j["approval_id"] is not None


async def publications(ctx: Ctx, jid: str) -> int:
    return (await ctx.http.get(f"{ctx.settings.registry_url}/publications", params={"job_id": jid})).json()["count"]


def summarize(job: dict) -> dict[str, Any]:
    tr = job["transitions"]
    term = [t for t in tr if t["to_status"] in TERMINAL]
    return {
        "job_id": job["job_id"], "status": job["status"], "failure_reason": job["failure_reason"],
        "transitions": " > ".join(f"{t['to_status']}({t['cause']})" for t in tr),
        "terminal_transitions": len(term),
        "transitions_from_terminal": sum(1 for t in tr if t["from_status"] in TERMINAL),
        "approval_id": job["approval_id"], "deadline": job["deadline"],
    }


# =========================================================================== experiments


async def e1(ctx: Ctx, rep: int) -> dict:
    jid = await create(ctx)
    j = await wait_for(ctx, jid, waiting)
    await asyncio.sleep(random.uniform(0.2, 1.0))           # reviewer think time
    a = await send(ctx, jid, "approve", j["approval_id"])
    done = await wait_terminal(ctx, jid)
    pubs = await publications(ctx, jid)
    row = {**summarize(done), "approve_http": a["http"], "approve_outcome": a["outcome"], "approve_rtt_s": a["rtt_s"],
           "publications": pubs}
    row["ok"] = done["status"] == "SUCCEEDED" and a["outcome"] == "accepted" and pubs == 1
    return row


E1B_CHEMICALS = [["formaldehyde"], ["chloroform"], ["Methylene chloride", "acetone"]]   # alias of dichloromethane


async def e1b(ctx: Ctx, rep: int) -> dict:
    chems = E1B_CHEMICALS[(rep - 1) % len(E1B_CHEMICALS)]
    jid = await create(ctx, chemicals=chems, require_approval=False)
    j = await wait_for(ctx, jid, waiting)
    decisions = await ctx.pool.fetch(
        "SELECT result_json->>'action' AS action FROM step_results WHERE job_id = $1 AND step = 'agent_decide' "
        "ORDER BY seq", uuid.UUID(jid))
    a = await send(ctx, jid, "approve", j["approval_id"])
    done = await wait_terminal(ctx, jid)
    to_wait = next((t for t in done["transitions"] if t["to_status"] == "WAITING_EVENT"), None)
    row = {**summarize(done), "chemicals": "+".join(chems), "require_approval": False,
           "agent_decisions": ",".join(d["action"] for d in decisions),
           "approval_forced": done["approval_forced"], "approval_reason": done["approval_reason"],
           "wait_cause": to_wait and to_wait["cause"], "approve_outcome": a["outcome"],
           "publications": await publications(ctx, jid)}
    row["ok"] = (row["agent_decisions"] == "finish" and done["approval_forced"] is True
                 and row["wait_cause"] == "approval_forced" and a["outcome"] == "accepted"
                 and done["status"] == "SUCCEEDED" and row["publications"] == 1)
    return row


async def e2(ctx: Ctx, rep: int) -> dict:
    jid = await create(ctx, deadline_s=20)
    j = await wait_for(ctx, jid, waiting)
    calls_waiting = sum(c["n"] for c in j["calls"])
    done = await wait_terminal(ctx, jid, timeout=60)
    t_out = next(t for t in done["transitions"] if t["to_status"] == "TIMED_OUT")
    deadline = datetime.fromisoformat(done["deadline"])
    row = {**summarize(done), "publications": await publications(ctx, jid),
           "activity_calls_while_waiting": sum(c["n"] for c in done["calls"]) - calls_waiting,
           "timed_out_after_deadline_s": round((datetime.fromisoformat(t_out["at"]) - deadline).total_seconds(), 3),
           "timed_out_recorded_after_deadline_s":
               round((datetime.fromisoformat(t_out["recorded_at"]) - deadline).total_seconds(), 3)}
    row["ok"] = (done["status"] == "TIMED_OUT" and t_out["from_status"] == "WAITING_EVENT"
                 and row["publications"] == 0 and row["activity_calls_while_waiting"] == 0
                 and 0 <= row["timed_out_after_deadline_s"] < 2)
    return row


async def e3(ctx: Ctx, rep: int) -> dict:
    jid = await create(ctx)
    j = await wait_for(ctx, jid, waiting)
    eid = str(uuid.uuid4())
    mode = "concurrent" if rep % 2 == 0 else "sequential"
    if mode == "concurrent":
        res = await asyncio.gather(*[send(ctx, jid, "approve", j["approval_id"], event_id=eid) for _ in range(3)])
    else:
        res = [await send(ctx, jid, "approve", j["approval_id"], event_id=eid) for _ in range(3)]
    done = await wait_terminal(ctx, jid)
    pubs = await publications(ctx, jid)
    approvals = sum(1 for t in done["transitions"] if t["from_status"] == "WAITING_EVENT" and t["to_status"] == "RUNNING")
    ev = next(e for e in done["events"] if e["event_id"] == eid)
    row = {**summarize(done), "mode": mode, "responses": ";".join(f"{r['http']}:{r['outcome']}:dup={r['duplicate']}"
                                                                  for r in res),
           "duplicates_flagged": sum(bool(r["duplicate"]) for r in res), "delivery_count": ev["delivery_count"],
           "approve_transitions": approvals, "publications": pubs}
    row["ok"] = (done["status"] == "SUCCEEDED" and approvals == 1 and pubs == 1 and ev["delivery_count"] == 3
                 and all(r["outcome"] == "accepted" for r in res) and row["duplicates_flagged"] == 2)
    return row


async def e4(ctx: Ctx, rep: int) -> dict:
    variant = "after_cancel" if rep % 2 == 0 else "after_timeout"
    jid = await create(ctx, deadline_s=None if variant == "after_cancel" else 30)  # room to reach WAITING under load
    # after_timeout: the job may pass WAITING_EVENT -> TIMED_OUT between two polls; the approval_id stays set.
    j = await wait_for(ctx, jid, lambda j: waiting(j) or (variant == "after_timeout" and j["approval_id"]
                                                         and j["status"] in TERMINAL))
    if variant == "after_cancel":
        c = await send(ctx, jid, "cancel")
    done = await wait_terminal(ctx, jid, timeout=60)
    late = await send(ctx, jid, "approve", j["approval_id"])
    late2 = await send(ctx, jid, "reject", j["approval_id"])
    after = await get(ctx, jid)
    row = {**summarize(after), "variant": variant, "late_approve_http": late["http"],
           "late_approve_outcome": late["outcome"], "late_reject_outcome": late2["outcome"],
           "status_before_late_events": done["status"], "publications": await publications(ctx, jid),
           "transitions_changed": len(after["transitions"]) != len(done["transitions"])}
    expect = "CANCELLED" if variant == "after_cancel" else "TIMED_OUT"
    row["ok"] = (done["status"] == after["status"] == expect and late["http"] == 409 and late["outcome"] == "late"
                 and late2["outcome"] == "late" and not row["transitions_changed"] and row["publications"] == 0
                 and any(t["from_status"] == "WAITING_EVENT" and t["to_status"] == expect for t in done["transitions"]))
    return row


def _history_facts(events) -> dict[str, Any]:
    """Indexes of the race-relevant events in the workflow history and the workflow task they were
    processed in. Inputs (signals, activity results) belong to the next WorkflowTaskStarted after them;
    an UpdateAccepted is written after the WorkflowTaskCompleted of the task that processed it."""
    sched: dict[int, str] = {}
    wft_started: list[int] = []
    f: dict[str, Any] = {"cancel": None, "draft_done": None, "draft_cancelled": None, "publish_sched": None,
                         "update_accepted": []}
    for i, e in enumerate(events):
        t = e.event_type
        if t == EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED:
            wft_started.append(i)
        elif t == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            name = e.activity_task_scheduled_event_attributes.activity_type.name
            sched[e.event_id] = name
            if name == "publish" and f["publish_sched"] is None:
                f["publish_sched"] = i
        elif t == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
            if sched.get(e.activity_task_completed_event_attributes.scheduled_event_id) == "draft_report":
                f["draft_done"] = i
        elif t == EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
            if sched.get(e.activity_task_canceled_event_attributes.scheduled_event_id) == "draft_report":
                f["draft_cancelled"] = i
        elif t == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
            if e.workflow_execution_signaled_event_attributes.signal_name == "cancel" and f["cancel"] is None:
                f["cancel"] = i
        elif t == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
            f["update_accepted"].append(i)

    def next_wft(i):
        return next((w for w in wft_started if w > i), None) if i is not None else None

    def prev_wft(i):
        return max((w for w in wft_started if w < i), default=None) if i is not None else None

    f["wft_cancel"] = next_wft(f["cancel"])
    f["wft_draft_done"] = next_wft(f["draft_done"])
    f["wft_update"] = prev_wft(f["update_accepted"][0]) if f["update_accepted"] else None
    return f


async def e5(ctx: Ctx, rep: int) -> dict:
    jid = await create(ctx)
    # wait until draft_report is running (held by SIM_HOLD_STEP)
    end = time.monotonic() + 60
    while not await ctx.pool.fetchval(
            "SELECT 1 FROM calls WHERE job_id = $1 AND step = 'draft_report' AND outcome = 'started'", uuid.UUID(jid)):
        if time.monotonic() > end:
            raise TimeoutError("draft_report never started")
        await asyncio.sleep(0.05)
    await asyncio.sleep(0.2)                                # the held attempt is running and heartbeating
    approval_id = f"{jid}:approval:1"                       # deterministic, known before the wait starts
    # Systematic coverage: run r uses ordering ORDERS[(r-1) % 6] of (completion, approve, cancel) with the gap
    # GAPS[((r-1) // 6) % 4] between consecutive actions (0 = all fired at the same instant), plus 0-20 ms
    # random jitter per action. 50 runs cover all 24 combinations at least twice.
    planned = ORDERS[(rep - 1) % len(ORDERS)]
    gap = GAPS[((rep - 1) // len(ORDERS)) % len(GAPS)]
    at = {name: i * gap + random.uniform(0, 0.02) for i, name in enumerate(planned)}
    jit = [at["release"], at["approve"], at["cancel"]]
    rel, appr, canc = await asyncio.gather(release(ctx, jid, "draft_report", jit[0]),
                                           send(ctx, jid, "approve", approval_id, delay=jit[1]),
                                           send(ctx, jid, "cancel", delay=jit[2]))
    done = await wait_terminal(ctx, jid)
    hist = await ctx.temporal.get_workflow_handle(jid).fetch_history()
    f = _history_facts(list(hist.events))
    pubs = await publications(ctx, jid)
    draft_recorded = await ctx.pool.fetchval(
        "SELECT count(*) FROM step_results WHERE job_id = $1 AND step = 'draft_report'", uuid.UUID(jid))
    draft_calls = await ctx.pool.fetch(
        "SELECT outcome, ended_at FROM calls WHERE job_id = $1 AND step = 'draft_report' ORDER BY call_id",
        uuid.UUID(jid))
    cancel_ev = next((e for e in done["events"] if e["event_id"] == canc["event_id"]), None)

    # ---- expected outcome from history order (the race rule) ----
    if f["publish_sched"] is not None and (f["cancel"] is None or f["publish_sched"] < f["cancel"]):
        expected = "SUCCEEDED"            # publish (commit point) scheduled before the cancel was seen
    else:
        expected = "CANCELLED"
    same_wft_cancel_draft = f["wft_cancel"] is not None and f["wft_cancel"] == f["wft_draft_done"]
    same_wft_cancel_approve = f["wft_cancel"] is not None and f["wft_cancel"] == f["wft_update"]
    cancel_before_draft = f["cancel"] is not None and (f["draft_done"] is None or f["wft_cancel"] <= f["wft_draft_done"])
    checks = {
        "status_matches_rule": done["status"] == expected,
        "one_terminal_transition": summarize(done)["terminal_transitions"] == 1,
        "no_transition_from_terminal": summarize(done)["transitions_from_terminal"] == 0,
        "publications_match": pubs == (1 if done["status"] == "SUCCEEDED" else 0),
        # cancel pending in the same task as (or before) the draft result -> the result is discarded
        "draft_discarded_if_cancel_first": (draft_recorded == 0) if cancel_before_draft else True,
        # approve and cancel in the same task -> cancel wins (approve superseded or rejected)
        "cancel_beats_approve_same_task": (done["status"] == "CANCELLED" and appr["outcome"] != "accepted")
                                          if same_wft_cancel_approve else True,
        "cancel_late_iff_succeeded": ((cancel_ev or {}).get("outcome") == "late") == (done["status"] == "SUCCEEDED"),
    }
    stop_s = None
    if draft_calls and draft_calls[0]["outcome"] == "cancelled" and cancel_ev:
        stop_s = round((draft_calls[0]["ended_at"] - datetime.fromisoformat(cancel_ev["received_at"])).total_seconds(), 3)
    order = sorted([("release", rel["sent_at"]), ("approve", appr["sent_at"]), ("cancel", canc["sent_at"])],
                   key=lambda x: x[1])
    row = {**summarize(done), "gap_s": gap, "planned_order": ">".join(planned), "expected_by_rule": expected,
           "send_order": ">".join(k for k, _ in order),
           "jitter_s": ";".join(f"{x:.3f}" for x in jit),
           "approve_http": appr["http"], "approve_outcome": appr["outcome"], "approve_reason": appr["reason"],
           "cancel_http": canc["http"], "cancel_outcome": (cancel_ev or {}).get("outcome"),
           "draft_attempt_outcome": draft_calls[0]["outcome"] if draft_calls else None,
           "draft_result_recorded": draft_recorded, "publications": pubs,
           "same_task_cancel_and_draft_result": same_wft_cancel_draft,
           "same_task_cancel_and_approve": same_wft_cancel_approve,
           "cancel_to_step_stopped_s": stop_s, **{f"check_{k}": v for k, v in checks.items()}}
    row["ok"] = all(checks.values())
    return row


async def e6(ctx: Ctx, rep: int) -> dict:
    jid = await create(ctx)
    j = await wait_for(ctx, jid, waiting)
    before = {"approval_id": j["approval_id"], "deadline": j["deadline"]}
    q_before = await ctx.temporal.get_workflow_handle(jid).query("progress")
    w = ctx.worker
    w.kill9()                                                    # kill -9 while WAITING_EVENT
    killed_at = now()
    await asyncio.sleep(1.0)                                     # worker is down
    ctx.worker, ready = await p1.start_worker(f"e6-run{rep:02d}", child_env(ctx.task_queue, ctx.exp.worker_env),
                                              ctx.logs / f"worker_run{rep:02d}.log")
    a = await send(ctx, jid, "approve", before["approval_id"])
    done = await wait_terminal(ctx, jid)
    q_after = await ctx.temporal.get_workflow_handle(jid).query("progress")
    replays = sum(1 for r in ctx.worker.records() if r.get("msg") == "full history replay" and r.get("job_id") == jid)
    row = {**summarize(done), "approval_id_before": before["approval_id"], "approve_http": a["http"],
           "approve_outcome": a["outcome"], "approve_rtt_s": a["rtt_s"],
           "deadline_unchanged": done["deadline"] == before["deadline"] and q_after["deadline"] == q_before["deadline"],
           "approval_id_unchanged": done["approval_id"] == before["approval_id"],
           "kill_to_worker_ready_s": round((ready - killed_at).total_seconds(), 3),
           "full_history_replays_on_new_worker": replays, "publications": await publications(ctx, jid)}
    row["ok"] = (done["status"] == "SUCCEEDED" and a["outcome"] == "accepted" and row["deadline_unchanged"]
                 and row["approval_id_unchanged"] and row["publications"] == 1)
    return row


async def e5b(ctx: Ctx, rep: int) -> dict:
    """Same-workflow-task precedence on purpose: with no worker running, the approve (an Update, started
    in the background: it blocks until a worker handles it) and then the cancel (a Signal, written to
    history at once) are both pending; the restarted worker gets them in ONE workflow task."""
    jid = await create(ctx)
    j = await wait_for(ctx, jid, waiting)
    ctx.worker.kill9()                                          # no worker: nothing can be processed
    await asyncio.sleep(0.5)
    approve_task = asyncio.create_task(send(ctx, jid, "approve", j["approval_id"]))
    await asyncio.sleep(1.0)                                    # the Update is admitted by the server
    c = await send(ctx, jid, "cancel")                          # the Signal lands in history
    await asyncio.sleep(0.5)
    ctx.worker, _ = await p1.start_worker(f"e5b-run{rep:02d}", child_env(ctx.task_queue, ctx.exp.worker_env),
                                          ctx.logs / f"worker_run{rep:02d}.log")
    a = await approve_task
    done = await wait_terminal(ctx, jid)
    hist = list((await ctx.temporal.get_workflow_handle(jid).fetch_history()).events)
    f = _history_facts(hist)
    recs = [r for r in ctx.worker.records() if r.get("job_id") == jid]
    v = next((r for r in recs if r.get("msg") == "approval event validating"), None)
    k = next((r for r in recs if r.get("msg") == "cancel requested"), None)
    starts = [i for i, e in enumerate(hist) if e.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED]
    first_wft_after_cancel = next((i for i in starts if f["cancel"] is not None and i > f["cancel"]), None)
    cancel_ev = next((e for e in done["events"] if e["event_id"] == c["event_id"]), None)
    approvals = sum(1 for t in done["transitions"] if t["from_status"] == "WAITING_EVENT" and t["to_status"] == "RUNNING")
    same_task = bool(v and k and v.get("history_length") == k.get("history_length"))
    row = {**summarize(done), "approve_sent_first": a["sent_at"] < c["sent_at"], "approve_http": a["http"],
           "approve_outcome": a["outcome"], "approve_reason": a["reason"], "cancel_http": c["http"],
           "cancel_outcome": (cancel_ev or {}).get("outcome"),
           "validator_history_length": v and v.get("history_length"),
           "cancel_history_length": k and k.get("history_length"),
           "validator_saw_cancel_pending": v and v.get("cancel_pending"),
           "update_accepted_in_history": bool(f["update_accepted"]),
           "first_wft_after_cancel_is_first_after_restart": first_wft_after_cancel is not None
               and not any(f["cancel"] < i < first_wft_after_cancel for i in starts),
           "same_workflow_task": same_task, "approve_transitions": approvals,
           "publications": await publications(ctx, jid)}
    row["ok"] = (done["status"] == "CANCELLED" and same_task and a["outcome"] in ("late", "superseded")
                 and row["cancel_outcome"] == "accepted" and approvals == 0 and row["publications"] == 0
                 and summarize(done)["terminal_transitions"] == 1)
    return row


ORDERS = [("release", "approve", "cancel"), ("release", "cancel", "approve"), ("approve", "release", "cancel"),
          ("approve", "cancel", "release"), ("cancel", "release", "approve"), ("cancel", "approve", "release")]
GAPS = [0.0, 0.3, 1.0, 2.0]

RUNNERS = {"e1": e1, "e1b": e1b, "e2": e2, "e3": e3, "e4": e4, "e5": e5, "e5b": e5b, "e6": e6}


# =========================================================================== main


async def main(key: str, runs: int | None) -> int:
    exp = EXPS[key]
    n = runs or exp.runs
    random.seed(f"{SEED}:{key}")
    settings = Settings.from_env()
    task_queue = f"part2-{exp.key}-{uuid.uuid4().hex[:8]}"
    logs = RESULTS / "logs" / exp.key
    logs.mkdir(parents=True, exist_ok=True)
    for old in logs.glob("*.log"):
        old.unlink()
    started = now()
    print(f"== {exp.title}: {n} runs, task_queue={task_queue}", flush=True)
    pool = await db.create_pool()
    temporal = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    rows: list[dict] = []
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(keepalive_expiry=2.0)) as http:
        ctx = Ctx(exp, http, pool, temporal, settings, logs, task_queue)
        try:
            await p1.start_api(child_env(task_queue, {k: v for k, v in exp.worker_env.items() if k == "SDS_MODE"}),
                               logs / "api.log", http)
            await p1.start_scheduler(child_env(task_queue, {}), logs / "scheduler.log")
            ctx.worker, _ = await p1.start_worker("w", child_env(task_queue, exp.worker_env), logs / "worker.log")
            conc = concurrency_for(key)
            sem = asyncio.Semaphore(conc)

            async def one(rep: int) -> None:
                async with sem:
                    try:
                        row = await RUNNERS[key](ctx, rep)
                    except Exception as e:  # noqa: BLE001 - recorded as a failed run
                        row = {"ok": False, "error": f"{type(e).__name__}: {e}"}
                    rows.append({"experiment": exp.key, "run": rep, **row})
                    print(f"  run {rep:2d}  {row.get('status', '?'):10} ok={row['ok']}"
                          + (f"  {row.get('error')}" if row.get("error") else ""), flush=True)

            await asyncio.gather(*[one(i) for i in range(1, n + 1)])
        finally:
            for p in p1._ALL_PROCS:
                p.kill9()

        rows.sort(key=lambda r: r["run"])
        ids = [uuid.UUID(r["job_id"]) for r in rows if r.get("job_id")]
        dump = {
            "events": "SELECT * FROM events WHERE job_id = ANY($1) ORDER BY received_at",
            "transitions": "SELECT * FROM transitions WHERE job_id = ANY($1) ORDER BY job_id, seq",
            "calls": "SELECT * FROM calls WHERE job_id = ANY($1) ORDER BY call_id",
            "invalid": "SELECT * FROM invalid_transitions WHERE job_id = ANY($1) ORDER BY id",
        }
        RESULTS.mkdir(parents=True, exist_ok=True)
        for name, sql in dump.items():
            recs = [{k: (v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, uuid.UUID) else v)
                     for k, v in dict(r).items()} for r in await pool.fetch(sql, ids)]
            p1._write_csv(RESULTS / f"{exp.key}_{name}.csv", recs)
        await pool.close()
    p1._write_csv(RESULTS / f"{exp.key}_jobs.csv", rows)
    meta = {"experiment": exp.key, "title": exp.title, "runs": n, "seed": SEED, "chemicals": E1B_CHEMICALS if key == "e1b" else CHEMICALS,
            "require_approval": key != "e1b", "worker_env": exp.worker_env, "sim_llm_delay_s": float(SIM_LLM_DELAY_S),
            "sim_tool_delay_s": float(SIM_TOOL_DELAY_S), "concurrency": concurrency_for(key),
            "task_queue": task_queue, "started_at": started.isoformat(), "finished_at": now().isoformat(),
            "python": sys.version.split()[0], "platform": platform.platform(), "cpu_count": os.cpu_count()}
    (RESULTS / f"{exp.key}_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    bad = [r["run"] for r in rows if not r["ok"]]
    print(f"== {exp.key}: {n - len(bad)}/{n} ok" + (f"; FAILED runs {bad}" if bad else ""), flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("experiment", choices=sorted(EXPS))
    ap.add_argument("--runs", type=int, default=None)
    a = ap.parse_args()
    sys.exit(asyncio.run(main(a.experiment, a.runs)))
