"""API-level idempotent job creation (POST /jobs with Idempotency-Key)."""

from __future__ import annotations

import asyncio
import uuid

import httpx

from sds_agent.api import app


async def _finish(env, pool, job_ids) -> None:
    """Run the jobs these tests started to completion. A workflow whose first workflow task is never
    picked up keeps the time-skipping test server from skipping time in later tests, even after
    terminate; completing it through a worker does not."""
    from dataclasses import replace

    from temporalio.client import WorkflowFailureError
    from temporalio.worker import Worker

    from sds_agent.activities import Activities
    from sds_agent.workflow import SdsReportWorkflow

    from .conftest import BASE_SETTINGS

    async with httpx.AsyncClient(timeout=10) as http, Worker(
            env.client, task_queue=app.state.task_queue, workflows=[SdsReportWorkflow],
            activities=Activities(pool, http, replace(BASE_SETTINGS)).all()):
        for jid in set(job_ids):
            try:
                await env.client.get_workflow_handle(jid).result()
            except WorkflowFailureError:
                pass  # "acetone" is not in the sim SDS store: sds_not_found, that is fine here


async def _client(pool, env) -> httpx.AsyncClient:
    # ASGITransport does not run the lifespan; inject its state directly. Workflows start on the
    # time-skipping test server (no worker is needed for this test).
    app.state.pool = pool
    app.state.temporal = env.client
    app.state.task_queue = f"test-api-{uuid.uuid4()}"
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api")


async def test_same_idempotency_key_creates_one_job(pool, env):
    key = f"idem-{uuid.uuid4()}"
    body = {"tenant_id": "tenant-a", "chemicals": ["acetone"]}
    async with await _client(pool, env) as c:
        r1 = await c.post("/jobs", json=body, headers={"Idempotency-Key": key})
        r2 = await c.post("/jobs", json=body, headers={"Idempotency-Key": key})
        r3 = await c.post("/jobs", json={**body, "chemicals": ["sodium-hydroxide"]}, headers={"Idempotency-Key": key})

    assert r1.status_code == 201, r1.text
    assert r2.status_code == 200 and r2.headers["Idempotent-Replayed"] == "true"
    assert r1.json()["job_id"] == r2.json()["job_id"]
    assert r3.status_code == 422                                   # same key, different body
    n_keys = await pool.fetchval("SELECT count(*) FROM idempotency_keys WHERE idempotency_key = $1", key)
    n_jobs = await pool.fetchval(
        "SELECT count(*) FROM jobs j JOIN idempotency_keys k USING (job_id) WHERE k.idempotency_key = $1", key)
    assert n_keys == 1 and n_jobs == 1
    wf = await env.client.get_workflow_handle(r1.json()["job_id"]).describe()
    assert wf.id == r1.json()["job_id"]                            # exactly one workflow, id = job_id
    await _finish(env, pool, [r1.json()["job_id"]])


async def test_concurrent_duplicate_creates_one_job(pool, env):
    key = f"idem-{uuid.uuid4()}"
    body = {"tenant_id": "tenant-a", "chemicals": ["acetone"]}
    async with await _client(pool, env) as c:
        rs = await asyncio.gather(*[c.post("/jobs", json=body, headers={"Idempotency-Key": key}) for _ in range(5)])

    assert sorted(r.status_code for r in rs) == [200, 200, 200, 200, 201]
    assert len({r.json()["job_id"] for r in rs}) == 1
    await _finish(env, pool, [r.json()["job_id"] for r in rs])


async def test_same_key_different_tenants_are_different_jobs(pool, env):
    key = f"idem-{uuid.uuid4()}"
    async with await _client(pool, env) as c:
        a = await c.post("/jobs", json={"tenant_id": "tenant-a", "chemicals": ["acetone"]},
                         headers={"Idempotency-Key": key})
        b = await c.post("/jobs", json={"tenant_id": "tenant-b", "chemicals": ["acetone"]},
                         headers={"Idempotency-Key": key})
    assert a.status_code == b.status_code == 201
    assert a.json()["job_id"] != b.json()["job_id"]
    await _finish(env, pool, [a.json()["job_id"], b.json()["job_id"]])
