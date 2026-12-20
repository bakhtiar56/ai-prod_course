"""Temporal worker: hosts SdsReportWorkflow and its Activities.

    make worker     (or: uv run python -m sds_agent.worker)

On startup it logs a `worker_ready` event (with timestamp, pid and crash/fault settings);
recovery experiments measure "worker ready -> job resumed" from it.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import httpx
from temporalio import activity
from temporalio.client import Client
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    Interceptor,
    Worker,
)

from . import db
from .activities import WORKER_ID, Activities
from .config import HEARTBEAT_THROTTLE, Settings
from .log import setup_logging
from .workflow import SdsReportWorkflow

log = logging.getLogger("sds_agent.worker")

# Heartbeats reach the server at most every min(0.8 x heartbeat_timeout, throttle); cancellation of a
# running activity is delivered in the heartbeat response, so this bounds cancel -> stop at ~1-2 s.
WORKER_OPTIONS = dict(max_heartbeat_throttle_interval=HEARTBEAT_THROTTLE,
                      default_heartbeat_throttle_interval=HEARTBEAT_THROTTLE)


class _LogActivityStart(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput):
        # One line per attempt of EVERY activity (incl. bookkeeping), with job_id/step/attempt filled
        # in from activity info. Recovery metrics use it: worker_ready -> first activity started.
        activity.logger.info("activity started")
        return await self.next.execute_activity(input)


class ActivityStartLogger(Interceptor):
    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _LogActivityStart(next)


async def main() -> None:
    setup_logging("worker")
    s = Settings.from_env()
    t0 = time.monotonic()
    pool = await db.create_pool()
    await db.ensure_schema(pool)
    client = await Client.connect(s.temporal_address, namespace=s.temporal_namespace)
    async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as http:
        acts = Activities(pool, http, s)
        # Part 3: the scheduler's slots are the real limit on steps, so the worker must never be the
        # bottleneck: it runs at least GLOBAL_MAX_ACTIVE_STEPS activities (plus bookkeeping) at once.
        max_acts = max(s.worker_max_concurrent_activities, s.global_max_active_steps * 2 + 8)
        worker = Worker(client, task_queue=s.task_queue, workflows=[SdsReportWorkflow], activities=acts.all(),
                        interceptors=[ActivityStartLogger()], **WORKER_OPTIONS,
                        max_concurrent_activities=max_acts,
                        sticky_queue_schedule_to_start_timeout=timedelta(seconds=s.worker_sticky_timeout_s))
        log.info("worker_ready", extra={
            "event": "worker_ready", "ready_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "startup_s": round(time.monotonic() - t0, 3), "worker": WORKER_ID, "pid": os.getpid(),
            "task_queue": s.task_queue, "llm_mode": s.llm_mode,
            "crash_after_step": s.crash_after_step or None, "crash_during_step": s.crash_during_step or None,
            "fault_drop_ack": s.fault_drop_ack, "sticky_timeout_s": s.worker_sticky_timeout_s,
            "max_concurrent_activities": max_acts, "global_max_active_steps": s.global_max_active_steps})
        try:
            await worker.run()
        finally:
            await pool.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
