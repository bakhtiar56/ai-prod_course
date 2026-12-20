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
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowUpdateFailedError
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from . import db
from .config import DEFAULT_MAX_DECISION_STEPS, DEFAULT_MAX_TOKENS, EXECUTION_TIMEOUT_MARGIN, settings
from .log import setup_logging
from .tools.names import normalize_chemical
from .schemas import (
    APPROVAL_EVENT_TYPES,
    TERMINAL_STATUS_VALUES,
    ApprovalEvent,
    CancelEvent,
    CancelIn,
    EventAck,
    EventIn,
    EventType,
    ExternalEvent,
    Job,
    JobCreate,
    JobInput,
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

_EVENT_ROUTES = ("/events", "/cancel")


@app.exception_handler(RequestValidationError)
async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Every event carries a sender-chosen unique event_id (the dedup key). An event without one
    (missing field, or no body at all) is a 400; other validation errors keep FastAPI's 422."""
    errors = exc.errors()
    if request.url.path.endswith(_EVENT_ROUTES) and any(
            e.get("type") == "missing" and tuple(e.get("loc", ()))[-1:] in (("event_id",), ("body",))
            for e in errors):
        return JSONResponse(status_code=400, content={"detail": "event_id is required for every event "
                                                                "(unique, chosen by the sender; dedup key)"})
    return JSONResponse(status_code=422, content={"detail": jsonable_encoder(errors)})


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
        require_approval=row["require_approval"], approval_id=row["approval_id"],
        approval_reason=row["approval_reason"], approval_forced=row["approval_forced"],
        job_class=row["job_class"], task_queue=row["task_queue"],
    )


async def _load_job(pool: asyncpg.Pool, job_id: uuid.UUID) -> asyncpg.Record:
    row = await pool.fetchrow("SELECT * FROM jobs WHERE job_id = $1", job_id)
    if row is None:
        raise HTTPException(404, f"job {job_id} not found")
    return row


def _admission(req: Request) -> db.Admission:
    s = getattr(req.app.state, "settings", None) or settings
    return db.Admission(s.max_accepted_jobs, s.tenant_max_accepted, s.admission_retry_after_s)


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
        require_approval=row["require_approval"], job_class=row["job_class"],
    )
    # Backstop only: the workflow's own deadline timer ends the job (TIMED_OUT) first.
    remaining = row["deadline"] - datetime.now(timezone.utc)
    try:
        await client.start_workflow(
            SdsReportWorkflow.run, inp,
            id=workflow_id(row["job_id"]), task_queue=task_queue,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            execution_timeout=max(remaining, timedelta(0)) + EXECUTION_TIMEOUT_MARGIN,
        )
    except WorkflowAlreadyStartedError:
        pass


# --------------------------------------------------------------------------- POST /jobs


@app.post("/jobs", response_model=Job, status_code=201,
          responses={200: {"description": "Idempotent replay: the job created earlier with this key"},
                     422: {"description": "Invalid body, or key reused with a different body"},
                     429: {"description": "Admission control: the pool or the tenant has too many accepted, "
                                          "unfinished jobs. Retry-After says when to try again"}})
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
            max_tokens=body.max_tokens or DEFAULT_MAX_TOKENS, require_approval=body.require_approval,
            task_queue=_task_queue(request), job_class=body.job_class.value if body.job_class else None,
            admission=_admission(request))
    except db.KeyReuseError:
        raise HTTPException(422, "Idempotency-Key already used with a different request body") from None
    except db.AdmissionRejected as e:
        log.warning("job rejected by admission control", extra={
            "event": "admission_rejected", "tenant_id": body.tenant_id, "reason": e.reason,
            "active_total": e.active_total, "active_tenant": e.active_tenant})
        raise HTTPException(429, {"reason": e.reason, "active_total": e.active_total,
                                  "active_tenant": e.active_tenant, "retry_after_s": e.retry_after_s},
                            headers={"Retry-After": str(e.retry_after_s)}) from None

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
    events = await pool.fetch("SELECT * FROM events WHERE job_id = $1 ORDER BY received_at", job_id)
    transitions = await pool.fetch("SELECT * FROM transitions WHERE job_id = $1 ORDER BY seq", job_id)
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

    def js(r: asyncpg.Record) -> dict[str, Any]:
        return {k: (v.isoformat() if isinstance(v, datetime) else str(v) if isinstance(v, uuid.UUID) else v)
                for k, v in dict(r).items()}

    return {
        **_job(row).model_dump(mode="json"),
        "steps": [js(s) for s in steps],
        "calls": [dict(c) for c in calls],
        "transitions": [js(t) for t in transitions],
        "events": [js(e) for e in events],
        "temporal": temporal,
    }


# --------------------------------------------------------------------------- events
#
# Layer 1 (here): `events` has UNIQUE(event_id). A repeated event_id is counted (delivery_count)
# and answered with the original outcome (200, duplicate=true) - unless the first request died
# before delivering it (delivered_at IS NULL), in which case this request delivers it.
# Layer 2 (workflow): processed event_ids are kept in workflow state; approve/reject also use
# event_id as the Temporal Update id, which Temporal deduplicates itself.


async def _current_state(pool: asyncpg.Pool, client: Client, job_id: uuid.UUID) -> str:
    try:
        return (await client.get_workflow_handle(workflow_id(job_id)).query("progress"))["status"]
    except Exception:  # noqa: BLE001 - closed workflow without a worker, etc.: the DB has the final state
        return await pool.fetchval("SELECT status FROM jobs WHERE job_id = $1", job_id)


async def _workflow_closed(client: Client, job_id: uuid.UUID) -> bool:
    try:
        desc = await client.get_workflow_handle(workflow_id(job_id)).describe()
    except RPCError as e:
        return e.status == RPCStatusCode.NOT_FOUND
    return desc.status not in (None, WorkflowExecutionStatus.RUNNING)


async def _deliver(pool: asyncpg.Pool, client: Client, job_id: uuid.UUID, event_id: uuid.UUID, etype: str,
                   payload: dict[str, Any]) -> tuple[str, str | None, str | None, int]:
    """Hand the event to the workflow. Returns (outcome, reason, state, http_status)."""
    status = await pool.fetchval("SELECT status FROM jobs WHERE job_id = $1", job_id)
    if status in TERMINAL_STATUS_VALUES:
        return "late", f"job is already {status}", status, 409
    handle = client.get_workflow_handle(workflow_id(job_id))
    try:
        if etype in APPROVAL_EVENT_TYPES:
            res = await handle.execute_update(
                SdsReportWorkflow.approval, ApprovalEvent(str(event_id), etype, str(payload["approval_id"])),
                id=str(event_id))
            return res["outcome"], res.get("reason"), res["state"], 200 if res["outcome"] == "accepted" else 409
        if etype == EventType.CANCEL.value:
            await handle.signal(SdsReportWorkflow.cancel, CancelEvent(str(event_id), payload.get("reason")))
        else:
            await handle.signal(SdsReportWorkflow.external_event,
                                ExternalEvent(str(event_id), str(job_id), etype, payload))
        return "delivered", None, None, 202
    except WorkflowUpdateFailedError as e:
        cause = e.cause
        typ = cause.type if isinstance(cause, ApplicationError) else None
        msg = cause.message if isinstance(cause, ApplicationError) else str(cause or e)
        return ("late" if typ == "late" else "rejected"), msg, await _current_state(pool, client, job_id), 409
    except RPCError as e:
        if await _workflow_closed(client, job_id):
            state = await pool.fetchval("SELECT status FROM jobs WHERE job_id = $1", job_id)
            return "late", f"workflow already closed ({e.message})", state, 409
        raise


async def _handle_event(request: Request, response: Response, job_id: uuid.UUID, event_id: uuid.UUID,
                        etype: str, payload: dict[str, Any]) -> EventAck:
    pool, client = _pool(request), _temporal(request)
    ctx = {"job_id": str(job_id), "event_id": str(event_id), "event_type": etype}
    if etype in APPROVAL_EVENT_TYPES and not payload.get("approval_id"):
        raise HTTPException(422, f"{etype} needs payload.approval_id")
    async with pool.acquire() as conn:
        if await conn.fetchval("SELECT 1 FROM jobs WHERE job_id = $1", job_id) is None:
            raise HTTPException(404, f"job {job_id} not found")
        rec = await conn.fetchrow(
            """INSERT INTO events (event_id, job_id, type, payload) VALUES ($1, $2, $3, $4)
               ON CONFLICT (event_id) DO UPDATE SET delivery_count = events.delivery_count + 1
               RETURNING job_id, type, delivery_count, delivered_at, outcome, reason, state""",
            event_id, job_id, etype, payload)
    if rec["job_id"] != job_id or rec["type"] != etype:
        raise HTTPException(409, f"event_id {event_id} was already used for a {rec['type']} event of job "
                                 f"{rec['job_id']}")
    duplicate = rec["delivery_count"] > 1
    if duplicate and rec["delivered_at"] is not None:
        log.info("duplicate event: original outcome returned",
                 extra={**ctx, "outcome": rec["outcome"], "delivery_count": rec["delivery_count"]})
        response.status_code = 200
        return EventAck(event_id=event_id, job_id=job_id, type=etype, duplicate=True,
                        delivery_count=rec["delivery_count"], outcome=rec["outcome"], reason=rec["reason"],
                        state=rec["state"])

    # New event, or a duplicate of one that was recorded but never delivered: deliver it now.
    outcome, reason, state, code = await _deliver(pool, client, job_id, event_id, etype, payload)
    await pool.execute(
        """UPDATE events SET delivered_at = COALESCE(delivered_at, clock_timestamp()), http_status = $5,
                  outcome = CASE WHEN outcome IN ('received', 'delivered') THEN $2 ELSE outcome END,
                  reason = COALESCE(reason, $3), state = COALESCE($4, state)
            WHERE event_id = $1""", event_id, outcome, reason, state, code)
    log.log(logging.WARNING if code == 409 else logging.INFO, f"event {outcome}",
            extra={**ctx, "outcome": outcome, "reason": reason, "job_status": state,
                   "delivery_count": rec["delivery_count"], "redelivered": duplicate})
    ack = EventAck(event_id=event_id, job_id=job_id, type=etype, duplicate=duplicate,
                   delivery_count=rec["delivery_count"], outcome=outcome, reason=reason, state=state)
    if code == 409:
        raise HTTPException(409, ack.model_dump(mode="json"))
    response.status_code = code
    return ack


@app.post("/jobs/{job_id}/events", response_model=EventAck, status_code=202,
          responses={200: {"description": "approve/reject applied, or a duplicate event_id (original outcome)"},
                     400: {"description": "event_id missing"},
                     409: {"description": "late (job terminal / past its commit point), stale approval_id, "
                                          "wrong state, or event_id already used for another job/type"}})
async def post_event(job_id: uuid.UUID, ev: EventIn, request: Request, response: Response) -> EventAck:
    return await _handle_event(request, response, job_id, ev.event_id, ev.type.value, ev.payload)


# --------------------------------------------------------------------------- POST /jobs/{id}/cancel


@app.post("/jobs/{job_id}/cancel", response_model=EventAck, status_code=202,
          responses={200: {"description": "duplicate event_id: original outcome"},
                     400: {"description": "event_id missing"},
                     409: {"description": "late: the job is already terminal"}})
async def cancel_job(job_id: uuid.UUID, body: CancelIn, request: Request, response: Response) -> EventAck:
    """Cancel = an event of type `cancel` (deduplicated by event_id), delivered to the workflow as a
    signal. The workflow decides: QUEUED/WAITING_EVENT -> CANCELLED at once; RUNNING -> the in-flight
    step is cancelled and no new step starts; after publish started (commit point) -> late, job succeeds."""
    event_id = body.event_id
    await _pool(request).execute(
        """UPDATE jobs SET cancel_requested_at = COALESCE(cancel_requested_at, now()), updated_at = now()
            WHERE job_id = $1 AND status <> ALL($2::text[])""", job_id, TERMINAL_STATUS_VALUES)
    return await _handle_event(request, response, job_id, event_id, EventType.CANCEL.value,
                               {"reason": body.reason} if body.reason else {})


@app.get("/healthz")
async def healthz() -> dict[str, bool]:
    return {"ok": True}


if __name__ == "__main__":
    # log_config=None: uvicorn's own logs go through our JSON formatter.
    setup_logging("api")
    uvicorn.run(app, host="127.0.0.1", port=int(settings.api_url.rsplit(":", 1)[-1]), log_config=None)
