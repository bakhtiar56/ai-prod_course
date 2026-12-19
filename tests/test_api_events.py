"""Events through the HTTP API: layer-1 dedup (events table), re-delivery of an undelivered event,
409 for stale / late events, cancel as an event."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace

import httpx
from temporalio.worker import Worker

from sds_agent.activities import Activities
from sds_agent.api import app
from sds_agent.worker import WORKER_OPTIONS
from sds_agent.workflow import SdsReportWorkflow


@asynccontextmanager
async def api(pool, env, http, settings):
    app.state.pool = pool
    app.state.temporal = env.client
    app.state.task_queue = tq = f"test-api-ev-{uuid.uuid4()}"
    async with Worker(env.client, task_queue=tq, workflows=[SdsReportWorkflow],
                      activities=Activities(pool, http, replace(settings)).all(), **WORKER_OPTIONS), \
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as c:
        yield c


async def create_waiting(c: httpx.AsyncClient, env) -> dict:
    r = await c.post("/jobs", json={"tenant_id": "t-ev", "chemicals": ["CHEM-050"], "require_approval": True},
                     headers={"Idempotency-Key": str(uuid.uuid4())})
    assert r.status_code == 201, r.text
    jid = r.json()["job_id"]
    for _ in range(400):
        job = (await c.get(f"/jobs/{jid}")).json()
        if job["status"] == "WAITING_EVENT":
            return job
        await asyncio.sleep(0.05)
    raise TimeoutError(job)


async def wait_status(c, jid, statuses=("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")) -> dict:
    for _ in range(400):
        job = (await c.get(f"/jobs/{jid}")).json()
        if job["status"] in statuses and job["temporal"].get("execution_status") != "RUNNING":
            return job
        await asyncio.sleep(0.05)
    raise TimeoutError(job)


def ev(etype: str, approval_id: str | None = None, event_id: str | None = None) -> dict:
    return {"event_id": event_id or str(uuid.uuid4()), "type": etype,
            "payload": {"approval_id": approval_id} if approval_id else {}}


async def test_duplicate_event_returns_original_outcome(pool, env, http, settings):
    with env.auto_time_skipping_disabled():
        async with api(pool, env, http, settings) as c:
            job = await create_waiting(c, env)
            jid, body = job["job_id"], ev("approve", job["approval_id"])
            first = await c.post(f"/jobs/{jid}/events", json=body)
            dup = await c.post(f"/jobs/{jid}/events", json=body)
            done = await wait_status(c, jid)
    assert first.status_code == 200 and first.json()["outcome"] == "accepted" and not first.json()["duplicate"]
    assert dup.status_code == 200 and dup.json() == {**first.json(), "duplicate": True, "delivery_count": 2}
    assert done["status"] == "SUCCEEDED"
    assert sum(1 for t in done["transitions"] if t["from_status"] == "WAITING_EVENT") == 1
    row = [e for e in done["events"] if e["event_id"] == body["event_id"]][0]
    assert row["delivery_count"] == 2 and row["outcome"] == "accepted"


async def test_recorded_but_undelivered_event_is_redelivered(pool, env, http, settings):
    with env.auto_time_skipping_disabled():
        async with api(pool, env, http, settings) as c:
            job = await create_waiting(c, env)
            jid, body = job["job_id"], ev("approve", job["approval_id"])
            # Simulate an API crash between INSERT and delivery: the row exists, delivered_at IS NULL.
            await pool.execute("INSERT INTO events (event_id, job_id, type, payload) VALUES ($1, $2, 'approve', $3)",
                               uuid.UUID(body["event_id"]), uuid.UUID(jid), body["payload"])
            r = await c.post(f"/jobs/{jid}/events", json=body)
            done = await wait_status(c, jid)
    assert r.status_code == 200 and r.json()["duplicate"] is True and r.json()["outcome"] == "accepted"
    assert done["status"] == "SUCCEEDED"


async def test_stale_approval_id_is_409_with_state(pool, env, http, settings):
    with env.auto_time_skipping_disabled():
        async with api(pool, env, http, settings) as c:
            job = await create_waiting(c, env)
            jid = job["job_id"]
            r = await c.post(f"/jobs/{jid}/events", json=ev("approve", f"{jid}:approval:7"))
            await c.post(f"/jobs/{jid}/cancel", json={"event_id": str(uuid.uuid4())})
            await wait_status(c, jid)
    assert r.status_code == 409
    d = r.json()["detail"]
    assert d["outcome"] == "rejected" and d["state"] == "WAITING_EVENT" and "stale_approval_id" in d["reason"]


async def test_events_after_terminal_state_are_late(pool, env, http, settings):
    with env.auto_time_skipping_disabled():
        async with api(pool, env, http, settings) as c:
            job = await create_waiting(c, env)
            jid = job["job_id"]
            cancel_id = str(uuid.uuid4())
            r1 = await c.post(f"/jobs/{jid}/cancel", json={"event_id": cancel_id, "reason": "test"})
            done = await wait_status(c, jid)
            late = await c.post(f"/jobs/{jid}/events", json=ev("approve", job["approval_id"]))
            late_cancel = await c.post(f"/jobs/{jid}/cancel", json={"event_id": str(uuid.uuid4())})
            dup_cancel = await c.post(f"/jobs/{jid}/cancel", json={"event_id": cancel_id})
            after = (await c.get(f"/jobs/{jid}")).json()
    assert r1.status_code == 202 and done["status"] == "CANCELLED"
    assert late.status_code == 409 and late.json()["detail"]["outcome"] == "late"
    assert late.json()["detail"]["state"] == "CANCELLED"
    assert late_cancel.status_code == 409 and late_cancel.json()["detail"]["outcome"] == "late"
    assert dup_cancel.status_code == 200 and dup_cancel.json()["duplicate"] is True
    assert after["status"] == "CANCELLED" and len(after["transitions"]) == len(done["transitions"])  # unchanged
    applied = [e for e in after["events"] if e["event_id"] == cancel_id][0]
    assert applied["outcome"] == "accepted" and applied["applied_at"] is not None


async def test_event_id_is_required_for_every_event(pool, env, http, settings):
    """Every event (cancel included) must carry a sender-chosen event_id: missing -> 400, nothing stored."""
    jid = str(uuid.uuid4())
    async with api(pool, env, http, settings) as c:
        before = await pool.fetchval("SELECT count(*) FROM events")
        no_id_event = await c.post(f"/jobs/{jid}/events", json={"type": "approve", "payload": {"approval_id": "x"}})
        no_id_cancel = await c.post(f"/jobs/{jid}/cancel", json={"reason": "no id"})
        empty_cancel = await c.post(f"/jobs/{jid}/cancel", json={})
        no_body_cancel = await c.post(f"/jobs/{jid}/cancel")
        bad_type = await c.post(f"/jobs/{jid}/events", json={"event_id": str(uuid.uuid4()), "type": "nope"})
        after = await pool.fetchval("SELECT count(*) FROM events")
    for r in (no_id_event, no_id_cancel, empty_cancel, no_body_cancel):
        assert r.status_code == 400, r.text
        assert "event_id is required" in r.json()["detail"]
    assert bad_type.status_code == 422          # other validation errors are unchanged
    assert after == before
