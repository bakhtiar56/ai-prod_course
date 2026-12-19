"""Part 2 lifecycle: approval, event dedup, late events, cancellation in each state, deadline,
race precedence, and the terminal-state trigger."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest
from temporalio.client import WorkflowFailureError, WorkflowUpdateFailedError
from temporalio.worker import Worker

from sds_agent.activities import Activities
from sds_agent.schemas import CancelEvent
from sds_agent.worker import WORKER_OPTIONS
from sds_agent.workflow import SdsReportWorkflow, approval_policy, resolve_race

from .conftest import approve, new_job, registry_publications, wait_progress


@asynccontextmanager
async def worker(env, pool, http, settings, task_queue: str, **kw):
    acts = Activities(pool, http, replace(settings))
    async with Worker(env.client, task_queue=task_queue, workflows=[SdsReportWorkflow], activities=acts.all(),
                      **WORKER_OPTIONS, **kw):
        yield


async def start(env, job, task_queue):
    return await env.client.start_workflow(SdsReportWorkflow.run, job, id=job.job_id, task_queue=task_queue)


async def result(handle):
    try:
        return await handle.result(), None
    except WorkflowFailureError as e:
        return None, e


async def rows(pool: asyncpg.Pool, job_id: str):
    jid = uuid.UUID(job_id)
    job = await pool.fetchrow("SELECT * FROM jobs WHERE job_id = $1", jid)
    tr = await pool.fetch("SELECT * FROM transitions WHERE job_id = $1 ORDER BY seq", jid)
    calls = await pool.fetch("SELECT * FROM calls WHERE job_id = $1 ORDER BY call_id", jid)
    return job, [(t["from_status"], t["to_status"], t["cause"]) for t in tr], calls


def cancel_event(reason: str = "test") -> CancelEvent:
    return CancelEvent(str(uuid.uuid4()), reason)


# --------------------------------------------------------------------------- approval


async def test_approval_happy_path(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-030"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            j, _, _ = await rows(pool, job.job_id)
            assert j["status"] == "WAITING_EVENT" and j["approval_id"] == f"{job.job_id}:approval:1"
            assert p["approval_id"] == j["approval_id"]
            res = await approve(h, p["approval_id"])
        out, err = await result(h)
    assert err is None and out.status == "SUCCEEDED"
    assert res["outcome"] == "accepted" and res["state"] == "RUNNING"
    j, tr, _ = await rows(pool, job.job_id)
    assert [t[:2] for t in tr] == [(None, "QUEUED"), ("QUEUED", "RUNNING"), ("RUNNING", "WAITING_EVENT"),
                                   ("WAITING_EVENT", "RUNNING"), ("RUNNING", "SUCCEEDED")]
    assert (await registry_publications(http, job.job_id))["count"] == 1


async def test_high_hazard_finish_is_overridden_approval_forced(env, pool, http, settings):
    """Amendment: the agent returns finish for a high-hazard job -> the job still waits for approval."""
    s = replace(settings, sds_mode="real", sim_decide_script=("finish",))
    job = await new_job(pool, ["formaldehyde"], env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, s, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            assert p["approval_forced"] is True
            j, tr, calls = await rows(pool, job.job_id)
            assert j["status"] == "WAITING_EVENT" and j["approval_forced"]
            assert "formaldehyde" in j["approval_reason"]
            assert tr[-1] == ("RUNNING", "WAITING_EVENT", "approval_forced")
            assert [c["step"] for c in calls if c["step"] == "publish"] == []      # not published
            assert [st for st in (await pool.fetch(
                "SELECT result_json FROM step_results WHERE job_id = $1 AND step = 'agent_decide'",
                uuid.UUID(job.job_id)))][0]["result_json"]["action"] == "finish"  # the agent said finish
            await approve(h, p["approval_id"])
        out, _ = await result(h)
    assert out.status == "SUCCEEDED"


async def test_policy_list_and_agent_request():
    assert approval_policy(["ethanol"], False) is None
    assert "formaldehyde" in approval_policy(["ethanol", "formaldehyde"], False)
    assert "chloroform" in approval_policy(["chloroform"], False)
    assert approval_policy(["chem-001"], True) == "require_approval=true"


async def test_stale_approval_id_is_rejected(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-031"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            for bad in (f"{job.job_id}:approval:0", f"{job.job_id}:approval:2", "other-job:approval:1"):
                with pytest.raises(WorkflowUpdateFailedError) as ei:
                    await approve(h, bad)
                assert ei.value.cause.type == "stale_approval_id"
            assert (await h.query(SdsReportWorkflow.progress))["status"] == "WAITING_EVENT"   # unchanged
            await approve(h, p["approval_id"])
        out, _ = await result(h)
    assert out.status == "SUCCEEDED"


async def test_approval_in_wrong_state_is_rejected(env, pool, http, settings):
    s = replace(settings, sim_hold_step="draft_report")       # job stays RUNNING in draft_report
    job = await new_job(pool, ["CHEM-032"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, s, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            await wait_progress(h, lambda p: p["step"] == "draft_report")
            with pytest.raises(WorkflowUpdateFailedError) as ei:
                await approve(h, f"{job.job_id}:approval:1")     # right id, but nothing pending yet
            assert ei.value.cause.type == "wrong_state"
            await h.signal(SdsReportWorkflow.cancel, cancel_event())
            out, _ = await result(h)
    assert out.status == "CANCELLED"


async def test_reject_fails_the_job(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-033"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            res = await approve(h, p["approval_id"], kind="reject")
        out, err = await result(h)
    assert err is not None and res == {**res, "outcome": "accepted", "state": "FAILED"}
    j, tr, calls = await rows(pool, job.job_id)
    assert j["status"] == "FAILED" and j["failure_reason"] == "rejected_by_reviewer"
    assert tr[-1] == ("WAITING_EVENT", "FAILED", "reject")
    assert not [c for c in calls if c["step"] == "publish"]


async def test_duplicate_event_one_transition_one_publication(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-034"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    eid = str(uuid.uuid4())
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            # same event_id 3x concurrently (Temporal dedups by update id) ...
            res = await asyncio.gather(*[approve(h, p["approval_id"], event_id=eid) for _ in range(3)])
            # ... and once more with another update id but the same event_id (workflow-level dedup)
            from sds_agent.schemas import ApprovalEvent
            again = await h.execute_update(SdsReportWorkflow.approval, ApprovalEvent(eid, "approve", p["approval_id"]),
                                           id=f"{eid}-retry")
        out, _ = await result(h)
    assert out.status == "SUCCEEDED"
    assert all(r["outcome"] == "accepted" for r in res) and again["duplicate"] is True
    _, tr, _ = await rows(pool, job.job_id)
    assert sum(1 for t in tr if t[:2] == ("WAITING_EVENT", "RUNNING")) == 1
    assert (await registry_publications(http, job.job_id))["count"] == 1


# --------------------------------------------------------------------------- cancellation in each state


async def test_cancel_while_queued(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-035"], env=env)
    tq = f"t-{uuid.uuid4()}"
    h = await start(env, job, tq)                     # no worker yet: the job is QUEUED
    await h.signal(SdsReportWorkflow.cancel, cancel_event("queued"))
    async with worker(env, pool, http, settings, tq):
        out, _ = await result(h)
    assert out.status == "CANCELLED"
    j, tr, calls = await rows(pool, job.job_id)
    assert tr == [(None, "QUEUED", "created"), ("QUEUED", "CANCELLED", "cancel")]
    assert calls == []                                # not a single step ran


async def test_cancel_while_running_stops_the_inflight_step(env, pool, http, settings):
    s = replace(settings, sim_hold_step="draft_report")       # draft_report never completes by itself
    job = await new_job(pool, ["CHEM-036"], env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, s, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            await wait_progress(h, lambda p: p["step"] == "draft_report")
            await asyncio.sleep(0.3)                          # the attempt is running and heartbeating
            t0 = datetime.now(timezone.utc)
            await h.signal(SdsReportWorkflow.cancel, cancel_event("running"))
            out, _ = await result(h)
    assert out.status == "CANCELLED"
    j, tr, calls = await rows(pool, job.job_id)
    assert tr[-1] == ("RUNNING", "CANCELLED", "cancel")
    draft = [c for c in calls if c["step"] == "draft_report"]
    assert [c["outcome"] for c in draft] == ["cancelled"]                 # stopped, not completed
    assert (draft[0]["ended_at"] - t0).total_seconds() < 3.0             # within ~1-2 s (heartbeat)
    assert not [c for c in calls if c["step"] == "publish"]
    assert not await pool.fetch("SELECT 1 FROM step_results WHERE job_id = $1 AND step = 'draft_report'",
                                uuid.UUID(job.job_id))                    # no result recorded


async def test_cancel_while_waiting(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-037"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
            n_calls = len((await rows(pool, job.job_id))[2])
            await h.signal(SdsReportWorkflow.cancel, cancel_event("waiting"))
            out, _ = await result(h)
            # approve after cancel: late
            with pytest.raises(Exception):
                await approve(h, p["approval_id"])
    assert out.status == "CANCELLED"
    j, tr, calls = await rows(pool, job.job_id)
    assert tr[-1] == ("WAITING_EVENT", "CANCELLED", "cancel")
    assert len(calls) == n_calls                       # no activity ran while waiting or after the cancel


async def test_cancel_after_publish_started_is_late(env, pool, http, settings):
    s = replace(settings, sim_hold_step="publish")
    job = await new_job(pool, ["CHEM-038"], env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, s, tq):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            await wait_progress(h, lambda p: p["committed"])
            await h.signal(SdsReportWorkflow.cancel, cancel_event("too late"))
            await wait_progress(h, lambda p: p["late_events"] == 1)
            await pool.execute("INSERT INTO step_releases (job_id, step) VALUES ($1, 'publish')",
                               uuid.UUID(job.job_id))
            out, _ = await result(h)
    assert out.status == "SUCCEEDED"                   # commit point: the job completes
    assert (await registry_publications(http, job.job_id))["count"] == 1


# --------------------------------------------------------------------------- deadline


async def test_deadline_while_waiting_times_out(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-039"], require_approval=True, ttl=timedelta(minutes=30), env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        h = await start(env, job, tq)
        out, _ = await result(h)                       # time skipping jumps to the deadline
        with pytest.raises(Exception):                 # approval after the timeout: late
            await approve(h, f"{job.job_id}:approval:1")
    assert out.status == "TIMED_OUT"
    j, tr, _ = await rows(pool, job.job_id)
    assert tr[-1] == ("WAITING_EVENT", "TIMED_OUT", "deadline") and j["status"] == "TIMED_OUT"


async def test_deadline_counts_queue_time(env, pool, http, settings):
    """A job whose deadline passed while it was still queued never runs a step."""
    past = await env.get_current_time() - timedelta(minutes=5)
    job = await new_job(pool, ["CHEM-040"], ttl=timedelta(minutes=1), now=past, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        out, _ = await result(await start(env, job, tq))
    j, tr, calls = await rows(pool, job.job_id)
    assert out.status == "TIMED_OUT" and tr[-1] == ("QUEUED", "TIMED_OUT", "deadline") and calls == []


# --------------------------------------------------------------------------- race precedence


def test_race_precedence_rule():
    assert resolve_race({"approve", "cancel", "step_completed"}) == "cancel"
    assert resolve_race({"approve", "deadline"}) == "deadline"
    assert resolve_race({"cancel", "deadline"}) == "cancel"
    assert resolve_race({"approve", "reject"}) == "reject"
    assert resolve_race({"approve", "step_completed"}) == "approve"
    assert resolve_race(set()) is None


async def test_cancel_beats_approve_in_the_same_workflow_task(env, pool, http, settings):
    """Approve and cancel are delivered together in one workflow task: cancel wins."""
    job = await new_job(pool, ["CHEM-041"], require_approval=True, env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq, max_cached_workflows=0):
        h = await start(env, job, tq)
        with env.auto_time_skipping_disabled():
            p = await wait_progress(h, lambda p: p["approval_pending"])
    # No worker now: both events queue up for the next workflow task.
    with env.auto_time_skipping_disabled():
        await h.signal(SdsReportWorkflow.cancel, cancel_event("race"))
        upd = asyncio.create_task(approve(h, p["approval_id"]))
        await asyncio.sleep(0.5)
        async with worker(env, pool, http, settings, tq, max_cached_workflows=0):
            out, _ = await result(h)
            try:
                res = await upd
            except WorkflowUpdateFailedError as e:
                res = {"outcome": "rejected", "type": e.cause.type}
    assert out.status == "CANCELLED"
    assert res["outcome"] in ("superseded", "rejected")
    _, tr, calls = await rows(pool, job.job_id)
    assert tr[-1] == ("WAITING_EVENT", "CANCELLED", "cancel")
    assert not [c for c in calls if c["step"] == "publish"]


# --------------------------------------------------------------------------- terminal states are final


async def test_trigger_rejects_updates_of_terminal_jobs(env, pool, http, settings):
    job = await new_job(pool, ["CHEM-042"], env=env)
    tq = f"t-{uuid.uuid4()}"
    async with worker(env, pool, http, settings, tq):
        out, _ = await result(await start(env, job, tq))
    assert out.status == "SUCCEEDED"
    jid = uuid.UUID(job.job_id)
    before = await pool.fetchval("SELECT count(*) FROM invalid_transitions WHERE job_id = $1", jid)
    await pool.execute("UPDATE jobs SET status = 'RUNNING' WHERE job_id = $1", jid)   # a buggy writer
    assert await pool.fetchval("SELECT status FROM jobs WHERE job_id = $1", jid) == "SUCCEEDED"
    logged = await pool.fetch("SELECT * FROM invalid_transitions WHERE job_id = $1", jid)
    assert len(logged) == before + 1 and logged[-1]["to_status"] == "RUNNING"
    await pool.execute("DELETE FROM invalid_transitions WHERE job_id = $1", jid)       # keep the shared count 0
