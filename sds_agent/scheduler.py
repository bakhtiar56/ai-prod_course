"""Slot scheduler process (Part 3): `python -m sds_agent.scheduler`.

Every SCHED_INTERVAL_S (50 ms) for its pool (TASK_QUEUE):
  1. reclaims granted slots whose lease expired;
  2. grants pending slot requests under GLOBAL_MAX_ACTIVE_STEPS and TENANT_MAX_ACTIVE_STEPS with
     SCHED_POLICY (fifo | fair), in Postgres, under the pool's advisory lock;
  3. sends `slot_granted(request_id)` to each workflow with a granted, not yet signaled slot. A failed
     signal is retried on the next pass; a workflow that no longer exists gets its slot released.

Only one scheduler per pool is active (session advisory lock); a second instance waits as standby.
All state is in Postgres except the fair policy's stride counters (a restart only forgets history).
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone

import asyncpg
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from . import db, slots
from .config import SCHED_POLICIES, Settings, settings
from .log import setup_logging

log = logging.getLogger("sds_agent.scheduler")


class Scheduler:
    def __init__(self, pool: asyncpg.Pool, client: Client, s: Settings, task_queue: str | None = None) -> None:
        if s.sched_policy not in SCHED_POLICIES:
            raise ValueError(f"SCHED_POLICY must be one of {SCHED_POLICIES}, got {s.sched_policy!r}")
        self.pool, self.client, self.s = pool, client, s
        self.task_queue = task_queue or s.task_queue
        self.fair = slots.fair_state(s)
        self.granted = 0
        self.ticks = 0

    async def _signal(self, request_id: str, job_id) -> None:
        try:
            await self.client.get_workflow_handle(str(job_id)).signal("slot_granted", request_id)
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND or "already completed" in (e.message or "").lower():
                await slots.release(self.pool, request_id, "workflow_closed")
                log.warning("slot granted to a closed workflow: released",
                            extra={"request_id": request_id, "job_id": str(job_id)})
                return
            log.warning("slot_granted signal failed; retried next pass",
                        extra={"request_id": request_id, "job_id": str(job_id), "error": e.message})
            return
        await slots.mark_signaled(self.pool, request_id)
        self.granted += 1
        log.info("slot granted", extra={"event": "slot_granted", "request_id": request_id, "job_id": str(job_id),
                                        "policy": self.s.sched_policy})

    async def tick(self) -> int:
        self.ticks += 1
        to_signal = await slots.grant(self.pool, self.task_queue, self.s,
                                      self.fair if self.s.sched_policy == "fair" else None,
                                      datetime.now(timezone.utc))
        if to_signal:
            await asyncio.gather(*(self._signal(r["request_id"], r["job_id"]) for r in to_signal))
        return len(to_signal)

    async def run(self, stop: asyncio.Event | None = None) -> None:
        stop = stop or asyncio.Event()
        while not stop.is_set():
            t0 = time.monotonic()
            try:
                await self.tick()
            except (asyncpg.PostgresError, OSError) as e:   # DB blip: keep going, state is in Postgres
                log.warning("scheduler pass failed", extra={"error": repr(e)})
                await asyncio.sleep(1.0)
            delay = self.s.sched_interval_s - (time.monotonic() - t0)
            if delay > 0:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass


async def main() -> None:
    setup_logging("scheduler")
    pool = await db.create_pool()
    await db.ensure_schema(pool)
    client = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    lock_conn = await pool.acquire()
    while not await lock_conn.fetchval("SELECT pg_try_advisory_lock($1, hashtext($2))",
                                       slots.SCHEDULER_LOCK_NAMESPACE, settings.task_queue):
        log.info("another scheduler is active for this pool; standing by", extra={"task_queue": settings.task_queue})
        await asyncio.sleep(1.0)
    sched = Scheduler(pool, client, settings)
    log.info("scheduler_ready", extra={
        "event": "scheduler_ready", "task_queue": settings.task_queue, "policy": settings.sched_policy,
        "global_max_active_steps": settings.global_max_active_steps,
        "tenant_max_active_steps": settings.tenant_max_active_steps, "tenant_weights": settings.tenant_weights,
        "interval_s": settings.sched_interval_s, "aging_s": settings.sched_aging_s,
        "lease_ttl_s": settings.slot_lease_ttl_s})
    try:
        await sched.run()
    finally:
        await pool.release(lock_conn)
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
