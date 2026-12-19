"""Postgres access (asyncpg). asyncpg is used because it works on Windows' default
Proactor event loop, which psycopg's async mode does not support."""

from __future__ import annotations

import json
import uuid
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
    require_approval: bool = False,
) -> tuple["uuid.UUID", bool]:
    """Create a job, or return the job already created with this (tenant, key).

    Returns (job_id, replayed). Raises KeyReuseError if the key was used with another body.
    The PK on (tenant_id, idempotency_key) serializes concurrent duplicates: the loser
    blocks until the winner commits, then sees the conflict.
    """
    new_id = uuid.uuid4()
    async with pool.acquire() as conn, conn.transaction():
        claimed = await conn.fetchval(
            """INSERT INTO idempotency_keys (tenant_id, idempotency_key, request_hash, job_id)
               VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING job_id""",
            tenant_id, idempotency_key, request_hash, new_id)
        if claimed is not None:
            await conn.execute(
                """INSERT INTO jobs (job_id, tenant_id, status, priority, created_at, deadline, input,
                                     max_decision_steps, max_tokens, require_approval)
                   VALUES ($1, $2, 'QUEUED', $3, $4, $5, $6, $7, $8, $9)""",
                new_id, tenant_id, priority, created_at, deadline,
                {"chemicals": chemicals, "require_approval": require_approval},
                max_decision_steps, max_tokens, require_approval)
            # Transition 0: created -> QUEUED. All later transitions are written by the workflow.
            await conn.execute(
                """INSERT INTO transitions (job_id, seq, from_status, to_status, cause, at)
                   VALUES ($1, 0, NULL, 'QUEUED', 'created', $2)""", new_id, created_at)
            return new_id, False
        prev = await conn.fetchrow(
            "SELECT job_id, request_hash FROM idempotency_keys WHERE tenant_id = $1 AND idempotency_key = $2",
            tenant_id, idempotency_key)
        if prev["request_hash"] != request_hash:
            raise KeyReuseError(idempotency_key)
        return prev["job_id"], True


class KeyReuseError(Exception):
    """Idempotency-Key already used with a different request body."""
