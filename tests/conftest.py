"""Test harness.

* Temporal: `WorkflowEnvironment.start_time_skipping()` (no dependency on the docker Temporal);
  retry backoff timers are skipped, so retry tests run fast.
* Activities are the real ones, against the docker Postgres and mock registry (`make up`),
  with fast simulators. Each test uses its own job ids and task queue.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
import httpx
import pytest
import pytest_asyncio
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from sds_agent import db
from sds_agent.activities import Activities
from sds_agent.config import DEFAULT_MAX_DECISION_STEPS, DEFAULT_MAX_TOKENS, Settings
from sds_agent.log import setup_logging
from sds_agent.schemas import ApprovalEvent, JobInput
from sds_agent.worker import WORKER_OPTIONS
from sds_agent.workflow import SdsReportWorkflow

# Built from code defaults, NOT from the environment: a developer's .env (e.g. LLM_MODE=real or
# CRASH_* variables) must never leak into the tests. Only the service URLs are taken from env.
BASE_SETTINGS = Settings(
    database_url=os.environ.get("DATABASE_URL", Settings.database_url),
    registry_url=os.environ.get("REGISTRY_URL", Settings.registry_url),
    llm_mode="sim",
    sim_llm_delay_s=0.05,
    sim_tool_delay_s=0.01,
)


@pytest.fixture
def settings() -> Settings:
    return BASE_SETTINGS


@pytest_asyncio.fixture(scope="session")
async def pool() -> asyncpg.Pool:
    setup_logging("test")
    try:
        p = await db.create_pool()
    except (OSError, asyncpg.PostgresError) as e:
        pytest.exit(f"Postgres not reachable ({e}). Run `make up` first.", returncode=2)
    await db.ensure_schema(p)
    yield p
    await p.close()


@pytest_asyncio.fixture(scope="session")
async def http() -> httpx.AsyncClient:
    async with httpx.AsyncClient(timeout=10) as c:
        try:
            (await c.get(f"{BASE_SETTINGS.registry_url}/healthz")).raise_for_status()
        except httpx.HTTPError as e:
            pytest.exit(f"Registry not reachable ({e!r}). Run `make up` first.", returncode=2)
        yield c


@pytest_asyncio.fixture(scope="session")
async def env() -> WorkflowEnvironment:
    e = await WorkflowEnvironment.start_time_skipping()
    yield e
    await e.shutdown()


@dataclass
class JobRun:
    job_id: str
    outcome: Any
    error: WorkflowFailureError | None
    job: asyncpg.Record
    calls: list[asyncpg.Record]
    steps: list[asyncpg.Record]
    transitions: list[asyncpg.Record]
    approval: dict | None = None        # Update result of the auto-approval (approve=True)

    def calls_for(self, step: str) -> list[asyncpg.Record]:
        return [c for c in self.calls if c["step"] == step]


async def new_job(pool: asyncpg.Pool, chemicals: list[str], *, max_decision_steps: int = DEFAULT_MAX_DECISION_STEPS,
                  max_tokens: int = DEFAULT_MAX_TOKENS, require_approval: bool = False,
                  ttl: timedelta = timedelta(hours=1), now: datetime | None = None,
                  env: WorkflowEnvironment | None = None, tenant_id: str = "test-tenant",
                  job_class: str | None = None, priority: int = 5) -> JobInput:
    # The time-skipping server's clock runs ahead of the wall clock once a test has skipped time, so
    # created_at/deadline come from the environment's clock when one is given.
    now = now or (await env.get_current_time() if env else datetime.now(timezone.utc))
    job_id, _ = await db.create_job(
        pool, tenant_id=tenant_id, idempotency_key=f"test-{uuid.uuid4()}", request_hash="test",
        chemicals=chemicals, priority=priority, created_at=now, deadline=now + ttl,
        max_decision_steps=max_decision_steps, max_tokens=max_tokens, require_approval=require_approval,
        job_class=job_class)
    return JobInput(job_id=str(job_id), tenant_id=tenant_id, chemicals=chemicals, priority=priority,
                    created_at=now.isoformat(), deadline=(now + ttl).isoformat(),
                    max_decision_steps=max_decision_steps, max_tokens=max_tokens, require_approval=require_approval,
                    job_class=job_class)


async def wait_progress(handle, pred, timeout: float = 20.0) -> dict:
    """Poll the workflow's `progress` query until pred(progress) is true (real time)."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        p = await handle.query(SdsReportWorkflow.progress)
        if pred(p):
            return p
        if asyncio.get_running_loop().time() > deadline:
            raise TimeoutError(f"progress condition not reached: {p}")
        await asyncio.sleep(0.05)


async def approve(handle, approval_id: str, *, event_id: str | None = None, kind: str = "approve") -> dict:
    eid = event_id or str(uuid.uuid4())
    return await handle.execute_update(SdsReportWorkflow.approval, ApprovalEvent(eid, kind, approval_id), id=eid)


@pytest_asyncio.fixture
async def run_job(env: WorkflowEnvironment, pool: asyncpg.Pool, http: httpx.AsyncClient):
    """run_job(settings, chemicals, **budgets) -> JobRun. Runs one workflow to completion."""

    async def _run(settings: Settings, chemicals: list[str] | None = None, *, approve: bool = False,
                   require_approval: bool = False, **budgets: int) -> JobRun:
        """approve=True: when the job waits for approval, approve it (time skipping is off meanwhile,
        otherwise the test server would jump straight to the deadline)."""
        job = await new_job(pool, chemicals or ["CHEM-001", "CHEM-002", "CHEM-003"],
                            require_approval=require_approval, env=env, **budgets)
        task_queue = f"test-{uuid.uuid4()}"
        acts = Activities(pool, http, replace(settings))
        approval = None
        async with Worker(env.client, task_queue=task_queue, workflows=[SdsReportWorkflow], activities=acts.all(),
                          **WORKER_OPTIONS):
            handle = await env.client.start_workflow(SdsReportWorkflow.run, job, id=job.job_id, task_queue=task_queue)
            outcome, error = None, None
            try:
                if approve:
                    with env.auto_time_skipping_disabled():
                        p = await wait_progress(handle, lambda p: p["approval_pending"])
                        approval = await globals()["approve"](handle, p["approval_id"])
                outcome = await handle.result()
            except WorkflowFailureError as e:
                error = e
        jid = uuid.UUID(job.job_id)
        return JobRun(
            job_id=job.job_id, outcome=outcome, error=error,
            job=await pool.fetchrow("SELECT * FROM jobs WHERE job_id = $1", jid),
            calls=await pool.fetch("SELECT * FROM calls WHERE job_id = $1 ORDER BY call_id", jid),
            steps=await pool.fetch("SELECT * FROM step_results WHERE job_id = $1 ORDER BY seq", jid),
            transitions=await pool.fetch("SELECT * FROM transitions WHERE job_id = $1 ORDER BY seq", jid),
            approval=approval,
        )

    return _run


async def registry_publications(http: httpx.AsyncClient, job_id: str) -> dict:
    r = await http.get(f"{BASE_SETTINGS.registry_url}/publications", params={"job_id": job_id})
    r.raise_for_status()
    return r.json()
