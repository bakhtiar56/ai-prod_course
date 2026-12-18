"""HTTP API: create jobs, read status, submit external events, cancel.

    make api       (or: uv run python -m sds_agent.api)  -> http://localhost:8000/docs
"""

from __future__ import annotations

import hashlib
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request, Response
from temporalio.client import Client, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from . import db
from .config import DEFAULT_MAX_DECISION_STEPS, DEFAULT_MAX_TOKENS, settings
from .log import setup_logging
from .tools.names import normalize_chemical
from .schemas import (
    TERMINAL_STATUSES,
    CancelIn,
    Event,
    EventAck,
    EventIn,
    ExternalEvent,
    Job,
    JobCreate,
    JobInput,
    JobStatus,
)
from .workflow import SdsReportWorkflow

log = logging.getLogger("sds_agent.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging("api")
    app.state.pool = await db.create_pool()
    await db.ensure_schema(app.state.pool)
    app.state.temporal = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    log.info("api started")
    yield
    await app.state.pool.close()


app = FastAPI(title="SDS report agent harness", lifespan=lifespan)


def _pool(req: Request) -> asyncpg.Pool:
    return req.app.state.pool


def _temporal(req: Request) -> Client:
    return req.app.state.temporal


def workflow_id(job_id: uuid.UUID | str) -> str:
    return str(job_id)  # job_id is the workflow id: one logical job == one workflow


def _chemicals(row: asyncpg.Record) -> list[str]:
    inp = row["input"]
    return inp.get("chemicals") or inp.get("sds_ids") or []  # sds_ids: rows from the skeleton version


def _job(row: asyncpg.Record) -> Job:
    return Job(
        job_id=row["job_id"], tenant_id=row["tenant_id"], status=row["status"], priority=row["priority"],
        created_at=row["created_at"], deadline=row["deadline"], updated_at=row["updated_at"],
        current_step=row["current_step"], chemicals=_chemicals(row),
        max_decision_steps=row["max_decision_steps"], max_tokens=row["max_tokens"],
        decision_steps=row["decision_steps"], tokens_used=row["tokens_used"],
        scope_violations=row["scope_violations"], failure_reason=row["failure_reason"], error=row["error"],
        result=row["result"], cancel_requested_at=row["cancel_requested_at"],
    )


async def _load_job(pool: asyncpg.Pool, job_id: uuid.UUID) -> asyncpg.Record:
    row = await pool.fetchrow("SELECT * FROM jobs WHERE job_id = $1", job_id)
    if row is None:
        raise HTTPException(404, f"job {job_id} not found")
    return row


def _task_queue(req: Request) -> str:
    return getattr(req.app.state, "task_queue", None) or settings.task_queue


async def _start_workflow(client: Client, row: asyncpg.Record, task_queue: str) -> None:
    """Start the job's workflow. Safe to call repeatedly: the workflow id is the job id,
    a running workflow is reused and a closed one is never started again."""
    inp = JobInput(
        job_id=str(row["job_id"]), tenant_id=row["tenant_id"], chemicals=_chemicals(row),
        priority=row["priority"], created_at=row["created_at"].isoformat(), deadline=row["deadline"].isoformat(),
        max_decision_steps=row["max_decision_steps"], max_tokens=row["max_tokens"],
        llm_timeout_s=settings.llm_timeout_s if settings.llm_mode == "real" else None,
    )
    try:
        await client.start_workflow(
            SdsReportWorkflow.run, inp,
            id=workflow_id(row["job_id"]), task_queue=task_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
    except WorkflowAlreadyStartedError:
        pass


# --------------------------------------------------------------------------- POST /jobs


@app.post("/jobs", response_model=Job, status_code=201,
          responses={200: {"description": "Idempotent replay: the job created earlier with this key"},
                     422: {"description": "Invalid body, or key reused with a different body"}})
async def create_job(
    body: JobCreate, request: Request, response: Response,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=200),
) -> Job:
    pool, client = _pool(request), _temporal(request)
    req_hash = hashlib.sha256(body.model_dump_json().encode()).hexdigest()
    now = datetime.now(timezone.utc)
    priority = body.priority if body.priority is not None else settings.default_priority
    deadline = now + timedelta(seconds=body.deadline_s or settings.default_deadline_s)
    # Same normalization as the SDS store and the workflow scope rule; the job stores normalized names.
    chemicals = list(dict.fromkeys(normalize_chemical(c) for c in body.chemicals))
    try:
        job_id, replayed = await db.create_job(
            pool, tenant_id=body.tenant_id, idempotency_key=idempotency_key, request_hash=req_hash,
            chemicals=chemicals, priority=priority, created_at=now, deadline=deadline,
            max_decision_steps=body.max_decision_steps or DEFAULT_MAX_DECISION_STEPS,
            max_tokens=body.max_tokens or DEFAULT_MAX_TOKENS)
    except db.KeyReuseError:
        raise HTTPException(422, "Idempotency-Key already used with a different request body") from None

    row = await _load_job(pool, job_id)
    # Also on replay: if the process died after commit but before start, the retry repairs it.
    await _start_workflow(client, row, _task_queue(request))
    log.info("job replayed (idempotency key)" if replayed else "job created",
             extra={"job_id": str(job_id), "tenant_id": body.tenant_id, "idempotency_key": idempotency_key})
    response.status_code = 200 if replayed else 201
    response.headers["Idempotent-Replayed"] = str(replayed).lower()
    return _job(await _load_job(pool, job_id))


# --------------------------------------------------------------------------- GET /jobs/{id}


@app.get("/jobs/{job_id}")
async def get_job(job_id: uuid.UUID, request: Request) -> dict[str, Any]:
    pool, client = _pool(request), _temporal(request)
    row = await _load_job(pool, job_id)
    events = await pool.fetch("SELECT * FROM job_events WHERE job_id = $1 ORDER BY received_at", job_id)
    temporal: dict[str, Any] = {"workflow_id": workflow_id(job_id)}
    try:
        desc = await client.get_workflow_handle(workflow_id(job_id)).describe()
        temporal.update(run_id=desc.run_id, execution_status=desc.status.name if desc.status else None)
    except RPCError as e:
        temporal["error"] = e.message
    steps = await pool.fetch(
        "SELECT seq, step, attempt, finished_at FROM step_results WHERE job_id = $1 ORDER BY seq", job_id)
    calls = await pool.fetch(
        """SELECT kind, outcome, count(*) AS n, sum(tokens_in) AS tokens_in, sum(tokens_out) AS tokens_out
             FROM calls WHERE job_id = $1 GROUP BY kind, outcome ORDER BY kind, outcome""", job_id)
    return {
        **_job(row).model_dump(mode="json"),
        "steps": [{**dict(s), "finished_at": s["finished_at"].isoformat()} for s in steps],
        "calls": [dict(c) for c in calls],
        "events": [Event(event_id=e["event_id"], job_id=e["job_id"], type=e["type"], payload=e["payload"],
                         received_at=e["received_at"], delivery_count=e["delivery_count"],
                         outcome=e["outcome"]).model_dump(mode="json") for e in events],
        "temporal": temporal,
    }


# --------------------------------------------------------------------------- POST /jobs/{id}/events


@app.post("/jobs/{job_id}/events", response_model=EventAck, status_code=202,
          responses={409: {"description": "event_id belongs to another job, or the job is terminal"}})
async def post_event(job_id: uuid.UUID, ev: EventIn, request: Request, response: Response) -> EventAck:
    pool, client = _pool(request), _temporal(request)
    ctx = {"job_id": str(job_id), "event_id": str(ev.event_id)}
    async with pool.acquire() as conn, conn.transaction():
        job = await conn.fetchrow("SELECT status FROM jobs WHERE job_id = $1 FOR SHARE", job_id)
        if job is None:
            raise HTTPException(404, f"job {job_id} not found")
        rec = await conn.fetchrow(
            """INSERT INTO job_events (event_id, job_id, type, payload) VALUES ($1, $2, $3, $4)
               ON CONFLICT (event_id) DO UPDATE SET delivery_count = job_events.delivery_count + 1
               RETURNING job_id, delivery_count, outcome""",
            ev.event_id, job_id, ev.type.value, ev.payload)
        if rec["job_id"] != job_id:
            raise HTTPException(409, f"event_id {ev.event_id} already belongs to job {rec['job_id']}")
    duplicate = rec["delivery_count"] > 1

    outcome = "delivered"
    if JobStatus(job["status"]) in TERMINAL_STATUSES:
        outcome = "ignored_terminal_state"
    else:
        # Re-signal duplicates too: if an earlier delivery died between INSERT and signal, this
        # repairs it. The workflow deduplicates by event_id, so a second signal is harmless.
        try:
            await client.get_workflow_handle(workflow_id(job_id)).signal(
                SdsReportWorkflow.external_event,
                ExternalEvent(event_id=str(ev.event_id), job_id=str(job_id), type=ev.type.value, payload=ev.payload))
        except RPCError as e:
            if e.status != RPCStatusCode.NOT_FOUND:
                raise
            outcome = "ignored_terminal_state"  # workflow already closed
    if not duplicate or rec["outcome"] == "received":
        await pool.execute("UPDATE job_events SET outcome = $2 WHERE event_id = $1", ev.event_id, outcome)

    log.info("event duplicate" if duplicate else "event accepted",
             extra={**ctx, "event_type": ev.type.value, "outcome": outcome, "delivery_count": rec["delivery_count"]})
    ack = EventAck(event_id=ev.event_id, job_id=job_id, duplicate=duplicate,
                   delivery_count=rec["delivery_count"], outcome=outcome)
    if outcome == "ignored_terminal_state":
        raise HTTPException(409, ack.model_dump(mode="json"))
    response.status_code = 200 if duplicate else 202
    return ack


# --------------------------------------------------------------------------- POST /jobs/{id}/cancel


@app.post("/jobs/{job_id}/cancel", status_code=202,
          responses={409: {"description": "job already in a terminal state"}})
async def cancel_job(job_id: uuid.UUID, request: Request, body: CancelIn | None = None) -> dict[str, Any]:
    pool, client = _pool(request), _temporal(request)
    row = await pool.fetchrow(
        """UPDATE jobs SET cancel_requested_at = COALESCE(cancel_requested_at, now()), updated_at = now()
           WHERE job_id = $1 RETURNING status, cancel_requested_at""", job_id)
    if row is None:
        raise HTTPException(404, f"job {job_id} not found")
    if JobStatus(row["status"]) in TERMINAL_STATUSES:
        raise HTTPException(409, f"job is already {row['status']}")
    handle: WorkflowHandle = client.get_workflow_handle(workflow_id(job_id))
    try:
        await handle.cancel()  # idempotent in Temporal; the workflow records CANCELLED itself
    except RPCError as e:
        if e.status != RPCStatusCode.NOT_FOUND:
            raise
    log.info("cancel requested", extra={"job_id": str(job_id), "reason": body.reason if body else None})
    return {"job_id": str(job_id), "cancel_requested_at": row["cancel_requested_at"].isoformat(),
            "status": row["status"]}


@app.get("/healthz")
async def healthz() -> dict[str, bool]:
    return {"ok": True}


if __name__ == "__main__":
    # log_config=None: uvicorn's own logs go through our JSON formatter.
    setup_logging("api")
    uvicorn.run(app, host="127.0.0.1", port=int(settings.api_url.rsplit(":", 1)[-1]), log_config=None)
