"""Crash injection for recovery experiments (worker side).

    CRASH_AFTER_STEP=<step>   os._exit(1) right after <step> completed and Temporal durably
                              recorded its result (fires inside record_step for that step).
    CRASH_DURING_STEP=<step>  os._exit(1) halfway through <step>'s simulated delay
                              (fetch_sds, agent_decide, draft_report). With LLM_MODE=real the
                              LLM steps crash after the response arrives and before it is
                              returned: tokens are spent, the result is lost.

Each crash fires at most once per (job, kind, step): a row in `crash_markers` is inserted
before exiting, so the restarted worker lets the job finish.
"""

from __future__ import annotations

import asyncio
import logging
import os
from contextvars import ContextVar

import asyncpg

from .config import Settings

log = logging.getLogger("sds_agent.chaos")

# calls.call_id of the activity attempt running in this task (set by the step wrapper).
CURRENT_CALL_ID: ContextVar[int | None] = ContextVar("CURRENT_CALL_ID", default=None)


class Chaos:
    def __init__(self, settings: Settings, pool: asyncpg.Pool) -> None:
        self.s = settings
        self.pool = pool

    def armed(self, kind: str, step: str) -> bool:
        target = self.s.crash_after_step if kind == "after" else self.s.crash_during_step
        return bool(target) and target == step

    async def crash_once(self, kind: str, job_id: str, step: str, *, attempt: int | None = None) -> None:
        if not self.armed(kind, step):
            return
        first = await self.pool.fetchval(
            """INSERT INTO crash_markers (job_id, kind, step) VALUES ($1::uuid, $2, $3)
               ON CONFLICT DO NOTHING RETURNING 1""", job_id, kind, step)
        if not first:
            return
        call_id = CURRENT_CALL_ID.get()
        if call_id is not None:
            await self.pool.execute(
                "UPDATE calls SET outcome = 'crashed', ended_at = clock_timestamp() WHERE call_id = $1", call_id)
        log.critical("CRASH INJECTION: worker exits now", extra={
            "job_id": job_id, "step": step, "attempt": attempt, "crash_kind": kind, "pid": os.getpid()})
        for h in logging.getLogger().handlers:
            h.flush()
        os._exit(1)

    async def hold(self, job_id: str, step: str) -> None:
        """SIM_HOLD_STEP: block until `step_releases` has (job_id, step). Polls every 50 ms with
        asyncio.sleep, so cancellation (delivered via heartbeat) interrupts it."""
        log.info("step held until released", extra={"job_id": job_id, "step": step})
        while not await self.pool.fetchval(
                "SELECT 1 FROM step_releases WHERE job_id = $1::uuid AND step = $2", job_id, step):
            await asyncio.sleep(0.05)
        log.info("step released", extra={"job_id": job_id, "step": step})

    async def delay(self, job_id: str, step: str, seconds: float, *, attempt: int | None = None) -> None:
        """Sleep in small slices (so heartbeats and cancellation keep flowing); crash at the halfway point."""
        half, slept = seconds / 2, 0.0
        if seconds <= 0:
            await self.crash_once("during", job_id, step, attempt=attempt)
            return
        checked = False
        while slept < seconds:
            chunk = min(0.1, seconds - slept)
            await asyncio.sleep(chunk)
            slept += chunk
            if not checked and slept >= half:
                checked = True
                await self.crash_once("during", job_id, step, attempt=attempt)
