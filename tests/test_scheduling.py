"""Part 3: execution slots, scheduling policies, admission control.

Policy unit tests are pure (sds_agent.slots.select_*). Integration tests run real workflows with an
in-process scheduler, in real time (auto time skipping off: the slot wait is a signal wait)."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import asyncpg
import httpx
import pytest

from sds_agent.api import app
from sds_agent.scheduler import Scheduler
from sds_agent.schemas import CancelEvent
from sds_agent.slots import FairState, Pending, effective_priority, select_fair, select_fifo
from sds_agent.workflow import SdsReportWorkflow

from .conftest import BASE_SETTINGS, approve, new_job, wait_progress
from .test_lifecycle import result, start, worker

S = replace(BASE_SETTINGS, sim_llm_delay_s=0.2, sim_tool_delay_s=0.2, sched_interval_s=0.02)
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def pend(rid: str, tenant: str, sec: float, prio: int = 5) -> Pending:
    return Pending(rid, tenant, T0 + timedelta(seconds=sec), prio)


# =========================================================================== policies (pure)


def test_fifo_respects_both_caps_and_skips_a_capped_tenant():
    pending = [pend("a1", "A", 1), pend("a2", "A", 2), pend("a3", "A", 3), pend("b1", "B", 4), pend("c1", "C", 5)]
    picks = select_fifo(pending, 0, {}, global_cap=4, tenant_cap=2)
    assert [p.request_id for p in picks] == ["a1", "a2", "b1", "c1"]      # a3 skipped: A at its cap
    assert select_fifo(pending, 3, {"A": 1, "B": 2}, 4, 2) == [pending[0]]  # one global slot left
    assert select_fifo(pending, 4, {}, 4, 2) == []


def test_fair_serves_a_light_tenant_behind_a_heavy_backlog():
    heavy = [pend(f"a{i}", "A", i) for i in range(20)]
    pending = heavy + [pend("b1", "B", 100), pend("c1", "C", 101)]
    fifo = select_fifo(pending, 0, {}, global_cap=3, tenant_cap=3)
    fair = select_fair(pending, 0, {}, 3, 3, FairState(), T0 + timedelta(seconds=200), aging_s=1e9)
    assert [p.tenant_id for p in fifo] == ["A", "A", "A"]                 # FIFO: B and C wait behind A
    assert sorted(p.tenant_id for p in fair) == ["A", "B", "C"]           # round-robin across tenants


def test_fair_no_starvation_over_many_rounds_and_weights():
    """Heavy tenant A always has 10 requests pending; B has one. Every round all slots free up."""
    st = FairState(weights={"A": 2.0})
    served: dict[str, int] = {"A": 0, "B": 0}
    b_wait_rounds = None
    seq = 0
    for rnd in range(30):
        pending = [pend(f"a{seq + i}", "A", rnd + i / 100) for i in range(10)]
        seq += 10
        pending.append(pend(f"b{rnd}", "B", rnd + 0.5))
        picks = select_fair(pending, 0, {}, global_cap=1, tenant_cap=1, state=st,
                            now=T0 + timedelta(seconds=rnd), aging_s=1e9)
        assert len(picks) == 1
        served[picks[0].tenant_id] += 1
        if picks[0].tenant_id == "B" and b_wait_rounds is None:
            b_wait_rounds = rnd
    assert b_wait_rounds is not None and b_wait_rounds <= 1               # B is served at once
    assert served == {"A": 20, "B": 10}                                   # weights 2 : 1


def test_aging_lifts_an_old_low_priority_request():
    old_low = pend("low", "A", 0, prio=0)
    new_high = pend("high", "A", 99, prio=9)
    now = T0 + timedelta(seconds=100)
    assert effective_priority(old_low, now, aging_s=10) > effective_priority(new_high, now, aging_s=10)  # 10 > 9.1
    picks = select_fair([old_low, new_high], 0, {}, 1, 1, FairState(), now, aging_s=10)
    assert picks[0].request_id == "low"
    picks = select_fair([old_low, new_high], 0, {}, 1, 1, FairState(), now, aging_s=1000)
    assert picks[0].request_id == "high"                                  # without aging: priority wins


# =========================================================================== helpers


@asynccontextmanager
async def scheduler(env, pool, s, tq):
    sch = Scheduler(pool, env.client, s, tq)
    stop = asyncio.Event()
    task = asyncio.create_task(sch.run(stop))
    try:
        yield sch
    finally:
        stop.set()
        await task


async def slot_rows(pool: asyncpg.Pool, tq: str) -> list[asyncpg.Record]:
    return await pool.fetch("SELECT * FROM slot_requests WHERE task_queue = $1 ORDER BY requested_at", tq)


def max_concurrency(rows) -> tuple[int, dict[str, int]]:
    """Max simultaneously granted slots (total and per tenant) from [granted_at, released_at)."""
    ev = []
    for r in rows:
        if r["granted_at"]:
            ev.append((r["granted_at"], 1, r["tenant_id"]))
            ev.append((r["released_at"] or datetime.max.replace(tzinfo=timezone.utc), -1, r["tenant_id"]))
    ev.sort(key=lambda e: (e[0], e[1]))           # a release before a grant at the same instant
    total, per, mx, mxt = 0, {}, 0, {}
    for _, d, t in ev:
        total += d
        per[t] = per.get(t, 0) + d
        mx, mxt[t] = max(mx, total), max(mxt.get(t, 0), per[t])
    return mx, mxt


# =========================================================================== caps


@pytest.mark.parametrize("policy", ["fifo", "fair"])
async def test_global_and_tenant_caps_are_never_exceeded(env, pool, http, policy):
    s = replace(S, global_max_active_steps=3, tenant_max_active_steps=2, sched_policy=policy)
    tq = f"t-sched-{uuid.uuid4()}"
    with env.auto_time_skipping_disabled():
        jobs = [await new_job(pool, ["CHEM-001"], env=env, tenant_id=t) for t in "AAABBBCCC"]
        async with worker(env, pool, http, s, tq), scheduler(env, pool, s, tq):
            handles = [await start(env, j, tq) for j in jobs]
            outs = [await result(h) for h in handles]
    assert all(o and o.status == "SUCCEEDED" for o, _ in outs), outs
    rows = await slot_rows(pool, tq)
    mx, per = max_concurrency(rows)
    assert mx == 3                                    # the global cap was reached ...
    assert max(per.values()) == 2                     # ... and a tenant reached its cap ...
    assert all(v <= 2 for v in per.values())          # ... and none went over
    assert any(r["grant_path"] == "scheduler" for r in rows)   # requests really queued
    assert all(r["state"] == "released" for r in rows)         # every slot freed


# =========================================================================== waiting holds no slot


async def test_waiting_for_approval_holds_no_slot(env, pool, http):
    s = replace(S, global_max_active_steps=1, tenant_max_active_steps=1)
    tq = f"t-sched-{uuid.uuid4()}"
    with env.auto_time_skipping_disabled():
        waiter = await new_job(pool, ["CHEM-002"], env=env, tenant_id="W", require_approval=True)
        other = await new_job(pool, ["CHEM-003"], env=env, tenant_id="X")
        async with worker(env, pool, http, s, tq), scheduler(env, pool, s, tq):
            hw = await start(env, waiter, tq)
            p = await wait_progress(hw, lambda p: p["approval_pending"])
            held = await pool.fetchval("SELECT count(*) FROM slot_requests WHERE job_id = $1 AND state = 'granted'",
                                       uuid.UUID(waiter.job_id))
            assert held == 0 and p["slot"] is None and p["waiting_slot"] is None
            # The only slot is free: another job runs to completion while the first one waits.
            out_other, _ = await result(await start(env, other, tq))
            assert out_other.status == "SUCCEEDED"
            assert (await hw.query(SdsReportWorkflow.progress))["status"] == "WAITING_EVENT"
            await approve(hw, p["approval_id"])
            out_w, _ = await result(hw)
    assert out_w.status == "SUCCEEDED"
    # no slot interval of the waiter overlaps its WAITING_EVENT interval
    tr = await pool.fetch("SELECT to_status, at FROM transitions WHERE job_id = $1 ORDER BY seq",
                          uuid.UUID(waiter.job_id))
    w_from = next(t["at"] for t in tr if t["to_status"] == "WAITING_EVENT")
    w_to = next(t["at"] for t in tr if t["to_status"] == "RUNNING" and t["at"] > w_from)
    for r in await pool.fetch("SELECT * FROM slot_requests WHERE job_id = $1", uuid.UUID(waiter.job_id)):
        assert r["released_at"] <= w_from or r["granted_at"] >= w_to
    assert max_concurrency(await slot_rows(pool, tq))[0] == 1


# =========================================================================== lease reclaim


async def test_lease_reclaimed_after_worker_dies_and_no_slot_is_lost(env, pool, http):
    """Worker 1 dies while its step holds the only slot. The lease is not extended any more, expires,
    and is reclaimed; the job gets a new slot on worker 2 (SlotLost -> new request) and the second job
    is not blocked forever."""
    s = replace(S, global_max_active_steps=1, tenant_max_active_steps=1, slot_lease_ttl_s=2.0)
    tq = f"t-sched-{uuid.uuid4()}"
    with env.auto_time_skipping_disabled():
        job1 = await new_job(pool, ["CHEM-004"], env=env, tenant_id="A")
        job2 = await new_job(pool, ["CHEM-005"], env=env, tenant_id="B")
        async with scheduler(env, pool, s, tq):
            # No workflow cache on worker 1: the time-skipping test server does not move a task off a dead
            # worker's sticky queue (the real server does, after WORKER_STICKY_TIMEOUT_S).
            async with worker(env, pool, http, replace(s, sim_hold_step="fetch_sds"), tq, max_cached_workflows=0):
                h1 = await start(env, job1, tq)
                for _ in range(200):     # fetch_sds of job 1 is running on the slot
                    if await pool.fetchval("SELECT 1 FROM calls WHERE job_id = $1 AND step = 'fetch_sds'",
                                           uuid.UUID(job1.job_id)):
                        break
                    await asyncio.sleep(0.05)
            # worker 1 is gone; nobody extends the lease
            first = f"{job1.job_id}:1:1"
            for _ in range(200):
                st = await pool.fetchval("SELECT state FROM slot_requests WHERE request_id = $1", first)
                if st == "expired":
                    break
                await asyncio.sleep(0.05)
            assert st == "expired"
            async with worker(env, pool, http, s, tq):
                h2 = await start(env, job2, tq)
                (o1, e1), (o2, e2) = await result(h1), await result(h2)
                lost = (await h1.query(SdsReportWorkflow.progress))["slots_lost"]
    assert o1 and o1.status == "SUCCEEDED", e1
    assert o2 and o2.status == "SUCCEEDED", e2
    assert lost == 1
    r1 = await pool.fetchrow("SELECT * FROM slot_requests WHERE request_id = $1", first)
    assert r1["end_reason"] == "lease_expired"
    assert await pool.fetchval("SELECT state FROM slot_requests WHERE request_id = $1",
                               f"{job1.job_id}:1:2") == "released"
    rows = await slot_rows(pool, tq)
    assert max_concurrency(rows)[0] == 1
    assert not [r for r in rows if r["state"] in ("granted", "pending")]   # nothing left behind


# =========================================================================== cancel / deadline while queued


async def test_cancel_and_deadline_apply_while_waiting_for_a_slot(env, pool, http):
    s = replace(S, global_max_active_steps=1, tenant_max_active_steps=1)
    tq = f"t-sched-{uuid.uuid4()}"
    with env.auto_time_skipping_disabled():
        hog = await new_job(pool, ["CHEM-006"], env=env, tenant_id="A")
        queued_cancel = await new_job(pool, ["CHEM-007"], env=env, tenant_id="B")
        queued_deadline = await new_job(pool, ["CHEM-008"], env=env, tenant_id="C", ttl=timedelta(seconds=3))
        async with worker(env, pool, http, replace(s, sim_hold_step="fetch_sds"), tq), scheduler(env, pool, s, tq):
            h0 = await start(env, hog, tq)
            await wait_progress(h0, lambda p: p["slot"] is not None)
            h1, h2 = await start(env, queued_cancel, tq), await start(env, queued_deadline, tq)
            await wait_progress(h1, lambda p: p["waiting_slot"] is not None)
            await wait_progress(h2, lambda p: p["waiting_slot"] is not None)
            assert (await h1.query(SdsReportWorkflow.progress))["status"] == "QUEUED"
            await h1.signal(SdsReportWorkflow.cancel, CancelEvent(str(uuid.uuid4()), "test"))
            (o1, _), (o2, _) = await result(h1), await result(h2)
            await pool.execute("INSERT INTO step_releases (job_id, step) VALUES ($1, 'fetch_sds')",
                               uuid.UUID(hog.job_id))
            o0, _ = await result(h0)
    assert o1.status == "CANCELLED" and o2.status == "TIMED_OUT"
    for j in (queued_cancel, queued_deadline):
        tr = await pool.fetch("SELECT from_status, to_status FROM transitions WHERE job_id = $1 ORDER BY seq",
                              uuid.UUID(j.job_id))
        assert [t["from_status"] for t in tr][-1] == "QUEUED"                 # stopped while QUEUED
        assert await pool.fetchval("SELECT state FROM slot_requests WHERE job_id = $1",
                                   uuid.UUID(j.job_id)) == "cancelled"        # request withdrawn
        assert await pool.fetchval("SELECT count(*) FROM calls WHERE job_id = $1", uuid.UUID(j.job_id)) == 0
    assert o0.status == "SUCCEEDED"


# =========================================================================== fairness, end to end


async def _light_tenant_wait(env, pool, http, policy: str) -> int:
    """Grants to other tenants between the light tenant's first request and its grant."""
    s = replace(S, global_max_active_steps=1, tenant_max_active_steps=1, sched_policy=policy,
                sim_tool_delay_s=0.15, sim_llm_delay_s=0.15)
    tq = f"t-sched-{uuid.uuid4()}"
    with env.auto_time_skipping_disabled():
        heavy = [await new_job(pool, ["CHEM-010"], env=env, tenant_id="heavy") for _ in range(4)]
        light = await new_job(pool, ["CHEM-011"], env=env, tenant_id="light")
        async with worker(env, pool, http, s, tq), scheduler(env, pool, s, tq):
            hs = [await start(env, j, tq) for j in heavy]
            await asyncio.sleep(1.5)            # the heavy tenant has a backlog of pending requests
            hl = await start(env, light, tq)
            outs = [await result(h) for h in [*hs, hl]]
    assert all(o and o.status == "SUCCEEDED" for o, _ in outs)
    rows = await slot_rows(pool, tq)
    first = next(r for r in rows if r["tenant_id"] == "light")
    return sum(1 for r in rows if r["tenant_id"] != "light" and r["granted_at"]
               and first["requested_at"] < r["granted_at"] < first["granted_at"])


async def test_fair_does_not_starve_a_light_tenant_behind_a_heavy_one(env, pool, http):
    fair = await _light_tenant_wait(env, pool, http, "fair")
    fifo = await _light_tenant_wait(env, pool, http, "fifo")
    assert fair <= 1, fair            # served at the next grant (round-robin)
    assert fifo >= fair               # FIFO: waits behind the heavy tenant's older requests


# =========================================================================== admission control


async def test_admission_control_returns_429_with_retry_after(env, pool):
    from .test_api import _client, _finish

    app.state.settings = replace(BASE_SETTINGS, max_accepted_jobs=2, tenant_max_accepted=1, admission_retry_after_s=7)
    try:
        async with await _client(pool, env) as c:
            tq = app.state.task_queue

            def post(tenant: str, key: str | None = None):
                return c.post("/jobs", json={"tenant_id": tenant, "chemicals": ["acetone"]},
                              headers={"Idempotency-Key": key or str(uuid.uuid4())})

            k1 = str(uuid.uuid4())
            r1 = await post("X", k1)
            r2 = await post("X")                       # tenant X already has 1 unfinished job
            r3 = await post("Y")
            r4 = await post("Z")                       # pool already has 2 unfinished jobs
            r5 = await post("X", k1)                   # replay of an accepted key is never refused
    finally:
        del app.state.settings
    assert r1.status_code == 201 and r3.status_code == 201 and r5.status_code == 200
    assert r2.status_code == 429 and r2.headers["Retry-After"] == "7"
    assert r2.json()["detail"]["reason"] == "tenant_max_accepted"
    assert r4.status_code == 429 and r4.json()["detail"]["reason"] == "max_accepted_jobs"
    adm = await pool.fetch("SELECT tenant_id, decision, reason FROM admissions WHERE task_queue = $1 ORDER BY id", tq)
    assert [(a["tenant_id"], a["decision"], a["reason"]) for a in adm] == [
        ("X", "accepted", None), ("X", "rejected", "tenant_max_accepted"), ("Y", "accepted", None),
        ("Z", "rejected", "max_accepted_jobs")]
    await _finish(env, pool, [r1.json()["job_id"], r3.json()["job_id"]])
