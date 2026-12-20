"""Execution slots (Part 3): Postgres-backed admission of steps under a global and a per-tenant cap.

Every LLM/tool step of a job needs a slot. The workflow
  1. inserts a slot request with the `request_slot` activity. That activity grants the slot inline
     only if nothing else is queued in the pool and both caps have room, so it never jumps the queue;
  2. otherwise waits (in workflow code, no activity running) for the `slot_granted` signal that the
     scheduler process sends after granting the request in Postgres;
  3. runs the step; the step activity claims the slot and extends its lease while it heartbeats;
  4. frees it with `release_slot` (idempotent by request_id).

Caps are exact: both grant paths count and grant inside one transaction holding the pool's advisory
lock. A slot whose lease expired (worker died, nobody extends it) is reclaimed (state 'expired') by
the next grant pass, so a slot is never lost. A step that starts on a reclaimed slot fails with
SlotLost and the workflow requests a new slot.

Policies (scheduler only; inline grants happen only when the queue is empty, where both agree):
  fifo  one queue ordered by request time; requests of a tenant at its cap are skipped, not blocking.
  fair  round-robin across tenants with pending requests, weighted by TENANT_WEIGHTS (stride
        scheduling: a grant advances the tenant's pass by 1/weight; the lowest pass goes next; a
        tenant that becomes backlogged starts at the current virtual time, so idling earns no credit).
        Within a tenant: highest effective_priority = priority + age / AGING_S first, then oldest.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Iterable

import asyncpg

from .config import Settings, parse_weights
from .schemas import SlotRequest

log = logging.getLogger("sds_agent.slots")

LOCK_NAMESPACE = 7_233_100          # pg_advisory_xact_lock(LOCK_NAMESPACE, hashtext(task_queue))
SCHEDULER_LOCK_NAMESPACE = 7_233_101  # session lock: one active scheduler per pool


@dataclass(frozen=True)
class Pending:
    request_id: str
    tenant_id: str
    requested_at: datetime
    priority: int = 5


def effective_priority(p: Pending, now: datetime, aging_s: float) -> float:
    return p.priority + max(0.0, (now - p.requested_at).total_seconds()) / aging_s


def select_fifo(pending: Iterable[Pending], active_total: int, active_by_tenant: dict[str, int],
                global_cap: int, tenant_cap: int) -> list[Pending]:
    """Oldest request first; a request whose tenant is at its cap is skipped (no head-of-line blocking)."""
    picks: list[Pending] = []
    active = dict(active_by_tenant)
    total = active_total
    for p in sorted(pending, key=lambda p: (p.requested_at, p.request_id)):
        if total >= global_cap:
            break
        if active.get(p.tenant_id, 0) >= tenant_cap:
            continue
        picks.append(p)
        total += 1
        active[p.tenant_id] = active.get(p.tenant_id, 0) + 1
    return picks


@dataclass
class FairState:
    """Stride-scheduling state of the fair policy (kept by the scheduler process; a restart resets it,
    which only forgets past usage)."""
    weights: dict[str, float] = field(default_factory=dict)
    passes: dict[str, float] = field(default_factory=dict)
    vtime: float = 0.0
    backlogged: set[str] = field(default_factory=set)

    def weight(self, tenant: str) -> float:
        return self.weights.get(tenant, 1.0)


def select_fair(pending: Iterable[Pending], active_total: int, active_by_tenant: dict[str, int],
                global_cap: int, tenant_cap: int, state: FairState, now: datetime,
                aging_s: float) -> list[Pending]:
    queues: dict[str, list[Pending]] = {}
    for p in pending:
        queues.setdefault(p.tenant_id, []).append(p)
    for q in queues.values():
        q.sort(key=lambda p: (-effective_priority(p, now, aging_s), p.requested_at, p.request_id))
    # A tenant that (re)enters the backlog starts at the current virtual time: no credit for idling.
    for t in queues:
        if t not in state.backlogged:
            state.passes[t] = max(state.passes.get(t, 0.0), state.vtime)
    state.backlogged = set(queues)

    picks: list[Pending] = []
    active = dict(active_by_tenant)
    total = active_total
    while total < global_cap:
        eligible = [t for t, q in queues.items() if q and active.get(t, 0) < tenant_cap]
        if not eligible:
            break
        t = min(eligible, key=lambda t: (state.passes[t], queues[t][0].requested_at, t))
        p = queues[t].pop(0)
        picks.append(p)
        state.vtime = state.passes[t]
        state.passes[t] += 1.0 / state.weight(t)
        total += 1
        active[t] = active.get(t, 0) + 1
    return picks


# =========================================================================== SQL


async def _lock(conn: asyncpg.Connection, task_queue: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock($1, hashtext($2))", LOCK_NAMESPACE, task_queue)


async def reclaim_expired(conn: asyncpg.Connection, task_queue: str) -> list[asyncpg.Record]:
    rows = await conn.fetch(
        """UPDATE slot_requests SET state = 'expired', released_at = clock_timestamp(), end_reason = 'lease_expired'
            WHERE task_queue = $1 AND state = 'granted' AND lease_expires_at < clock_timestamp()
        RETURNING request_id, job_id, tenant_id, step, lease_expires_at""", task_queue)
    for r in rows:
        log.warning("slot lease expired: slot reclaimed", extra={
            "event": "slot_reclaimed", "request_id": r["request_id"], "job_id": str(r["job_id"]),
            "tenant_id": r["tenant_id"], "step": r["step"], "lease_expires_at": r["lease_expires_at"].isoformat()})
    return rows


async def _active(conn: asyncpg.Connection, task_queue: str) -> dict[str, int]:
    rows = await conn.fetch("""SELECT tenant_id, count(*) AS n FROM slot_requests
                                WHERE task_queue = $1 AND state = 'granted' GROUP BY tenant_id""", task_queue)
    return {r["tenant_id"]: r["n"] for r in rows}


async def request(pool: asyncpg.Pool, r: SlotRequest, s: Settings) -> str:
    """Insert the request; grant it inline if nothing else is pending and both caps have room.
    Returns 'granted' | 'pending' | 'lost' (a retried request whose row already ended: use a new id)."""
    async with pool.acquire() as conn, conn.transaction():
        await _lock(conn, r.task_queue)
        inserted = await conn.fetchval(
            """INSERT INTO slot_requests (request_id, task_queue, job_id, tenant_id, step, seq, job_class, priority)
               VALUES ($1, $2, $3::uuid, $4, $5, $6, $7, $8) ON CONFLICT (request_id) DO NOTHING
            RETURNING request_id""",
            r.request_id, r.task_queue, r.job_id, r.tenant_id, r.step, r.seq, r.job_class, r.priority)
        if inserted is None:   # activity retry: answer from the existing row
            state = await conn.fetchval("SELECT state FROM slot_requests WHERE request_id = $1", r.request_id)
            return state if state in ("granted", "pending") else "lost"
        await reclaim_expired(conn, r.task_queue)
        others = await conn.fetchval(
            "SELECT count(*) FROM slot_requests WHERE task_queue = $1 AND state = 'pending' AND request_id <> $2",
            r.task_queue, r.request_id)
        if others == 0:
            active = await _active(conn, r.task_queue)
            if sum(active.values()) < s.global_max_active_steps and active.get(r.tenant_id, 0) < s.tenant_max_active_steps:
                await conn.execute(
                    """UPDATE slot_requests SET state = 'granted', granted_at = clock_timestamp(), grant_path = 'inline',
                              signaled_at = clock_timestamp(),
                              lease_expires_at = clock_timestamp() + make_interval(secs => $2)
                        WHERE request_id = $1""", r.request_id, s.slot_lease_ttl_s)
                return "granted"
        return "pending"


async def grant(pool: asyncpg.Pool, task_queue: str, s: Settings, fair: FairState | None,
                now: datetime) -> list[asyncpg.Record]:
    """One scheduler pass: reclaim expired leases, pick pending requests by policy, grant them.
    Returns the granted rows (request_id, job_id) that still need a slot_granted signal."""
    async with pool.acquire() as conn, conn.transaction():
        await _lock(conn, task_queue)
        await reclaim_expired(conn, task_queue)
        rows = await conn.fetch(
            """SELECT request_id, tenant_id, requested_at, priority FROM slot_requests
                WHERE task_queue = $1 AND state = 'pending' ORDER BY requested_at LIMIT 5000""", task_queue)
        if rows:
            active = await _active(conn, task_queue)
            pending = [Pending(r["request_id"], r["tenant_id"], r["requested_at"], r["priority"]) for r in rows]
            if s.sched_policy == "fifo":
                picks = select_fifo(pending, sum(active.values()), active, s.global_max_active_steps,
                                    s.tenant_max_active_steps)
            else:
                picks = select_fair(pending, sum(active.values()), active, s.global_max_active_steps,
                                    s.tenant_max_active_steps, fair or FairState(), now, s.sched_aging_s)
            if picks:
                await conn.execute(
                    """UPDATE slot_requests SET state = 'granted', granted_at = clock_timestamp(),
                              grant_path = 'scheduler', policy = $2,
                              lease_expires_at = clock_timestamp() + make_interval(secs => $3)
                        WHERE request_id = ANY($1::text[]) AND state = 'pending'""",
                    [p.request_id for p in picks], s.sched_policy, s.slot_lease_ttl_s)
        elif fair is not None:
            fair.backlogged = set()
        return await conn.fetch(
            """SELECT request_id, job_id FROM slot_requests
                WHERE task_queue = $1 AND state = 'granted' AND signaled_at IS NULL ORDER BY granted_at""",
            task_queue)


async def mark_signaled(pool: asyncpg.Pool, request_id: str) -> None:
    await pool.execute("UPDATE slot_requests SET signaled_at = clock_timestamp() WHERE request_id = $1 "
                       "AND signaled_at IS NULL", request_id)


async def release(pool: asyncpg.Pool, request_id: str, reason: str) -> str | None:
    """Free the slot (granted -> released) or withdraw the request (pending -> cancelled). Idempotent."""
    return await pool.fetchval(
        """UPDATE slot_requests SET state = CASE WHEN state = 'pending' THEN 'cancelled' ELSE 'released' END,
                  released_at = clock_timestamp(), end_reason = $2
            WHERE request_id = $1 AND state IN ('pending', 'granted') RETURNING state""", request_id, reason)


async def claim_for_step(pool: asyncpg.Pool, job_id: str, seq: int, ttl_s: float) -> str | None:
    """Called by the step activity before it works: the request_id of the job's granted slot for this
    step (its lease extended), or None if there is none (lease expired and reclaimed)."""
    return await pool.fetchval(
        """UPDATE slot_requests SET lease_expires_at = clock_timestamp() + make_interval(secs => $3),
                  started_at = COALESCE(started_at, clock_timestamp())
            WHERE job_id = $1::uuid AND seq = $2 AND state = 'granted' RETURNING request_id""", job_id, seq, ttl_s)


async def extend(pool: asyncpg.Pool, request_id: str, ttl_s: float) -> bool:
    return bool(await pool.fetchval(
        """UPDATE slot_requests SET lease_expires_at = clock_timestamp() + make_interval(secs => $2)
            WHERE request_id = $1 AND state = 'granted' RETURNING 1""", request_id, ttl_s))


def fair_state(s: Settings) -> FairState:
    return FairState(weights=parse_weights(s.tenant_weights))
