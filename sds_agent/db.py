"""Postgres access (asyncpg). asyncpg is used because it works on Windows' default
Proactor event loop, which psycopg's async mode does not support."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from pathlib import Path

import asyncpg

from .config import settings

_SCHEMA_SQL = (Path(__file__).parent / "schema.sql").read_text(encoding="utf-8")
_SCHEMA_LOCK_ID = 7_233_001


async def _init_conn(conn: asyncpg.Connection) -> None:
    for t in ("json", "jsonb"):
        await conn.set_type_codec(t, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(settings.database_url, min_size=min_size, max_size=max_size, init=_init_conn)


async def ensure_schema(pool: asyncpg.Pool) -> None:
    """Apply schema.sql under an advisory lock so API and worker can start concurrently."""
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", _SCHEMA_LOCK_ID)
        try:
            await conn.execute(_SCHEMA_SQL)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _SCHEMA_LOCK_ID)


async def create_job(
    pool: asyncpg.Pool, *, tenant_id: str, idempotency_key: str, request_hash: str, chemicals: list[str],
    priority: int, created_at, deadline, max_decision_steps: int, max_tokens: int,
    require_approval: bool = False, task_queue: str | None = None, job_class: str | None = None,
    admission: "Admission | None" = None,
) -> tuple["uuid.UUID", bool]:
    """Create a job, or return the job already created with this (tenant, key).

    Returns (job_id, replayed). Raises KeyReuseError if the key was used with another body.
    The PK on (tenant_id, idempotency_key) serializes concurrent duplicates: the loser
    blocks until the winner commits, then sees the conflict.

    Admission control (Part 3, if `admission` and `task_queue` are given): a NEW job is refused with
    AdmissionRejected when the pool (task_queue) already has `max_total` non-terminal jobs, or the
    tenant has `max_tenant`. Count and insert happen under the pool's advisory lock, so concurrent
    requests cannot overshoot. Every decision is written to `admissions` (a rejection is committed
    before the error is raised). A replay of an existing key is never refused.
    """
    new_id = uuid.uuid4()
    rejection: AdmissionRejected | None = None
    async with pool.acquire() as conn, conn.transaction():
        counts = None
        if admission is not None and task_queue:
            known = await conn.fetchval(
                "SELECT 1 FROM idempotency_keys WHERE tenant_id = $1 AND idempotency_key = $2",
                tenant_id, idempotency_key)
            if known is None:
                await conn.execute("SELECT pg_advisory_xact_lock($1, hashtext($2))", ADMISSION_LOCK, task_queue)
                counts = await conn.fetchrow(
                    """SELECT count(*) AS total, count(*) FILTER (WHERE tenant_id = $2) AS tenant FROM jobs
                        WHERE task_queue = $1 AND status IN ('QUEUED','RUNNING','WAITING_EVENT')""",
                    task_queue, tenant_id)
                reason = ("max_accepted_jobs" if counts["total"] >= admission.max_total else
                          "tenant_max_accepted" if counts["tenant"] >= admission.max_tenant else None)
                if reason:
                    await _admission_row(conn, task_queue, tenant_id, "rejected", reason, None, counts, admission,
                                         job_class)
                    rejection = AdmissionRejected(reason, admission.retry_after_s, counts["total"], counts["tenant"])
        if rejection is None:
            claimed = await conn.fetchval(
                """INSERT INTO idempotency_keys (tenant_id, idempotency_key, request_hash, job_id)
                   VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING job_id""",
                tenant_id, idempotency_key, request_hash, new_id)
            if claimed is not None:
                await conn.execute(
                    """INSERT INTO jobs (job_id, tenant_id, status, priority, created_at, deadline, input,
                                         max_decision_steps, max_tokens, require_approval, task_queue, job_class)
                       VALUES ($1, $2, 'QUEUED', $3, $4, $5, $6, $7, $8, $9, $10, $11)""",
                    new_id, tenant_id, priority, created_at, deadline,
                    {"chemicals": chemicals, "require_approval": require_approval, "job_class": job_class},
                    max_decision_steps, max_tokens, require_approval, task_queue, job_class)
                # Transition 0: created -> QUEUED. All later transitions are written by the workflow.
                await conn.execute(
                    """INSERT INTO transitions (job_id, seq, from_status, to_status, cause, at)
                       VALUES ($1, 0, NULL, 'QUEUED', 'created', $2)""", new_id, created_at)
                if counts is not None:
                    await _admission_row(conn, task_queue, tenant_id, "accepted", None, new_id, counts, admission,
                                         job_class)
                return new_id, False
            prev = await conn.fetchrow(
                "SELECT job_id, request_hash FROM idempotency_keys WHERE tenant_id = $1 AND idempotency_key = $2",
                tenant_id, idempotency_key)
            if prev["request_hash"] != request_hash:
                raise KeyReuseError(idempotency_key)
            return prev["job_id"], True
    raise rejection


async def _admission_row(conn, task_queue, tenant_id, decision, reason, job_id, counts, adm, job_class) -> None:
    await conn.execute(
        """INSERT INTO admissions (task_queue, tenant_id, decision, reason, job_id, active_total, active_tenant,
                                   limit_total, limit_tenant, retry_after_s, job_class)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)""",
        task_queue, tenant_id, decision, reason, job_id, counts["total"], counts["tenant"], adm.max_total,
        adm.max_tenant, adm.retry_after_s if reason else None, job_class)


ADMISSION_LOCK = 7_233_102


@dataclass(frozen=True)
class Admission:
    max_total: int
    max_tenant: int
    retry_after_s: int


class AdmissionRejected(Exception):
    def __init__(self, reason: str, retry_after_s: int, active_total: int, active_tenant: int) -> None:
        super().__init__(reason)
        self.reason, self.retry_after_s = reason, retry_after_s
        self.active_total, self.active_tenant = active_total, active_tenant


class KeyReuseError(Exception):
    """Idempotency-Key already used with a different request body."""
