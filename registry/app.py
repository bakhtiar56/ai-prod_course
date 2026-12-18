"""Mock "safety registry": the external publication service.

It is the system boundary at which the side effect is observable. Its contract:
  * POST /publications requires an `Idempotency-Key` header.
  * The first request with a key inserts one publication row -> 201.
  * Any later request with the same key and the same body returns the original
    publication (same publication_id) -> 200, header `Idempotent-Replay: true`,
    body `replayed: true`. No second row is created.
  * The same key with a different body -> 422 (key reuse is a client bug).
Deduplication is enforced by a UNIQUE constraint in Postgres, so it holds across
concurrent requests and service restarts.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://harness:harness@localhost:55432/registry")

SCHEMA = """
CREATE TABLE IF NOT EXISTS publications (
    publication_id   uuid        PRIMARY KEY,
    idempotency_key  text        NOT NULL UNIQUE,
    request_hash     text        NOT NULL,
    job_id           uuid        NOT NULL,
    tenant_id        text        NOT NULL,
    title            text        NOT NULL,
    report_sha256    text        NOT NULL,
    report_md        text        NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS publications_job_idx ON publications (job_id);
-- Every request is recorded, including replays, so duplicates are countable.
CREATE TABLE IF NOT EXISTS publication_requests (
    id               bigserial   PRIMARY KEY,
    idempotency_key  text        NOT NULL,
    job_id           uuid        NOT NULL,
    outcome          text        NOT NULL,   -- created | replayed | conflict
    received_at      timestamptz NOT NULL DEFAULT now()
);
"""


class _Json(logging.Formatter):
    def format(self, r: logging.LogRecord) -> str:
        out = {
            "ts": datetime.fromtimestamp(r.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": r.levelname,
            "logger": r.name,
            "msg": r.getMessage(),
        }
        for k in ("job_id", "idempotency_key", "publication_id", "outcome"):
            if hasattr(r, k):
                out[k] = getattr(r, k)
        return json.dumps(out, default=str)


_h = logging.StreamHandler(sys.stdout)
_h.setFormatter(_Json())
logging.basicConfig(level=logging.INFO, handlers=[_h], force=True)
log = logging.getLogger("registry")


class PublicationIn(BaseModel):
    job_id: uuid.UUID
    tenant_id: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1, max_length=500)
    report_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    report_md: str = Field(min_length=1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    async with app.state.pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock(42)")
        try:
            await conn.execute(SCHEMA)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(42)")
    yield
    await app.state.pool.close()


app = FastAPI(title="Mock Safety Registry", lifespan=lifespan)


def _row(r: asyncpg.Record) -> dict:
    return {
        "publication_id": str(r["publication_id"]),
        "job_id": str(r["job_id"]),
        "tenant_id": r["tenant_id"],
        "title": r["title"],
        "report_sha256": r["report_sha256"],
        "created_at": r["created_at"].isoformat(),
    }


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}


@app.post("/publications")
async def publish(
    body: PublicationIn,
    request: Request,
    response: Response,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=256),
) -> dict:
    req_hash = hashlib.sha256(body.model_dump_json().encode()).hexdigest()
    pool: asyncpg.Pool = request.app.state.pool
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            """INSERT INTO publications
                 (publication_id, idempotency_key, request_hash, job_id, tenant_id, title, report_sha256, report_md)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
               ON CONFLICT (idempotency_key) DO NOTHING
               RETURNING *""",
            uuid.uuid4(), idempotency_key, req_hash, body.job_id, body.tenant_id,
            body.title, body.report_sha256, body.report_md,
        )
        if row is not None:
            outcome = "created"
            response.status_code = 201
        else:
            row = await conn.fetchrow("SELECT * FROM publications WHERE idempotency_key = $1", idempotency_key)
            outcome = "replayed" if row["request_hash"] == req_hash else "conflict"
        await conn.execute(
            "INSERT INTO publication_requests (idempotency_key, job_id, outcome) VALUES ($1,$2,$3)",
            idempotency_key, body.job_id, outcome,
        )
    extra = {"job_id": str(body.job_id), "idempotency_key": idempotency_key,
             "publication_id": str(row["publication_id"]), "outcome": outcome}
    log.info("publication request", extra=extra)
    if outcome == "conflict":
        raise HTTPException(422, "Idempotency-Key was already used with a different request body")
    response.headers["Idempotent-Replay"] = "true" if outcome == "replayed" else "false"
    return {**_row(row), "replayed": outcome == "replayed"}


@app.get("/publications")
async def list_publications(request: Request, job_id: uuid.UUID | None = None) -> dict:
    pool: asyncpg.Pool = request.app.state.pool
    async with pool.acquire() as conn:
        if job_id is None:
            rows = await conn.fetch("SELECT * FROM publications ORDER BY created_at")
            reqs = await conn.fetch("SELECT outcome, count(*) AS n FROM publication_requests GROUP BY outcome")
        else:
            rows = await conn.fetch("SELECT * FROM publications WHERE job_id=$1 ORDER BY created_at", job_id)
            reqs = await conn.fetch(
                "SELECT outcome, count(*) AS n FROM publication_requests WHERE job_id=$1 GROUP BY outcome", job_id)
    return {
        "count": len(rows),
        "requests_by_outcome": {r["outcome"]: r["n"] for r in reqs},
        "publications": [_row(r) for r in rows],
    }
