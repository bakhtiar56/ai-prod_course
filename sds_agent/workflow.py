"""SdsReportWorkflow.

    fetch_sds(first) -> extract -> [agent_decide -> (fetch_sds -> extract)?]* -> draft_report -> publish

Durability: each activity result is recorded in Temporal's event history before the workflow
sees it. After a worker restart the workflow is replayed from history and completed steps
are NOT executed again. Each completed step is also mirrored to `step_results`.

Agent guard (deterministic, runs in workflow code, not in the LLM activity):
  * fetch_more is executed only for chemicals listed in the job request. Anything else is
    blocked (never executed), logged and counted; MAX_SCOPE_VIOLATIONS -> FAILED scope_violation.
  * max_decision_steps and max_tokens are hard budgets -> FAILED budget_exceeded.
  * request_approval is a stub (logged, loop continues); Part 2 implements the wait.

Determinism rules: no I/O, no wall clock (workflow.now() only), no randomness here.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    RetryState,
    is_cancelled_exception,
)
from temporalio.exceptions import TimeoutError as TemporalTimeoutError

with workflow.unsafe.imports_passed_through():
    from .activities import Activities
    from .config import (
        BOOKKEEPING_TIMEOUT,
        HEARTBEAT_TIMEOUT,
        LLM_STEP_TIMEOUT,
        MAX_SCOPE_VIOLATIONS,
        NON_RETRYABLE_ERROR_TYPES,
        REPORT_VERSION,
        RETRY_BACKOFF_COEFFICIENT,
        RETRY_INITIAL_INTERVAL,
        RETRY_MAXIMUM_ATTEMPTS,
        RETRY_MAXIMUM_INTERVAL,
        TOOL_STEP_TIMEOUT,
    )
    from .errors import BudgetExceeded, PermanentError, ScopeViolation
    from .tools.names import normalize_chemical
    from .schemas import (
        LLM_STEPS,
        STEP_DECIDE,
        STEP_DRAFT,
        STEP_EXTRACT,
        STEP_FETCH,
        STEP_PUBLISH,
        ChemicalHazards,
        Counters,
        DecideInput,
        Decision,
        DraftInput,
        DraftOutput,
        ExternalEvent,
        ExtractInput,
        ExtractResult,
        FailureReason,
        FetchSdsInput,
        FetchSdsResult,
        JobInput,
        JobOutcome,
        JobStatus,
        PublishInput,
        PublishOutput,
        StatusUpdate,
        StepRecord,
    )

STEP_RETRY = RetryPolicy(
    initial_interval=RETRY_INITIAL_INTERVAL,
    backoff_coefficient=RETRY_BACKOFF_COEFFICIENT,
    maximum_interval=RETRY_MAXIMUM_INTERVAL,
    maximum_attempts=RETRY_MAXIMUM_ATTEMPTS,
    non_retryable_error_types=NON_RETRYABLE_ERROR_TYPES,
)
# Bookkeeping writes are idempotent; retry them longer so a DB blip does not fail a job.
BOOKKEEPING_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10),
                                maximum_attempts=30)

# Logs even during replay (workflow.logger is silent then). `run()` executes during a replay only
# when a worker without this workflow in its cache rebuilds it from the full event history, so one
# "full history replay" line == one full replay (e.g. after a worker crash or a sticky-queue timeout).
_replay_log = workflow.LoggerAdapter(logging.getLogger("sds_agent.replay"), None)
_replay_log.log_during_replay = True
_replay_log.workflow_info_on_message = False

STEP_METHODS = {
    STEP_FETCH: Activities.fetch_sds,
    STEP_EXTRACT: Activities.extract,
    STEP_DECIDE: Activities.agent_decide,
    STEP_DRAFT: Activities.draft_report,
    STEP_PUBLISH: Activities.publish,
}


@workflow.defn(name="SdsReportWorkflow")
class SdsReportWorkflow:
    def __init__(self) -> None:
        self._job: JobInput | None = None
        self._status = JobStatus.QUEUED.value
        self._step: str | None = None
        self._seq = 0
        self._c = Counters()
        self._blocked: list[str] = []
        self._seen_event_ids: set[str] = set()
        self._events: list[ExternalEvent] = []

    # ================================================================== main

    @workflow.run
    async def run(self, job: JobInput) -> JobOutcome:
        self._job = job
        if workflow.unsafe.is_replaying_history_events():
            _replay_log.info("full history replay", extra={"event": "workflow_replay",
                             "history_events": workflow.info().get_current_history_length()})
        try:
            await self._set_status(JobStatus.RUNNING)
            result = await self._agent_loop(job)
        except asyncio.CancelledError as e:
            await self._cancelled(e)
            raise
        except ActivityError as e:
            if is_cancelled_exception(e):
                await self._cancelled(e)
                raise asyncio.CancelledError("job cancelled") from e
            await self._fail(FailureReason.STEP_FAILED, activity_failure_reason(self._step, e))
        except (ScopeViolation, BudgetExceeded) as e:
            code = FailureReason.SCOPE_VIOLATION if isinstance(e, ScopeViolation) else FailureReason.BUDGET_EXCEEDED
            await self._fail(code, f"{code.value}: {e.message}")
        except ApplicationError as e:  # any other error raised by workflow code itself
            await self._fail(FailureReason.STEP_FAILED, f"{self._step}: {e.type}: {e.message}")

        await self._set_status(JobStatus.SUCCEEDED, result=result)
        workflow.logger.info("job succeeded", extra={"step": self._step, "publication_id": result["publication_id"]})
        return JobOutcome(job_id=job.job_id, status=JobStatus.SUCCEEDED.value, publication_id=result["publication_id"])

    async def _agent_loop(self, job: JobInput) -> dict[str, Any]:
        # Scope = chemicals in the job request, normalized exactly like the SDS store and the API do.
        allowed = list(dict.fromkeys(n for n in (normalize_chemical(c) for c in job.chemicals) if n))
        hazards: dict[str, ChemicalHazards] = {}
        history: list[str] = []

        await self._fetch_and_extract(allowed[0], hazards)

        while True:
            if self._c.decision_steps >= job.max_decision_steps:
                raise BudgetExceeded(f"max_decision_steps={job.max_decision_steps} reached without 'finish'")
            d: Decision = await self._run_step(STEP_DECIDE, DecideInput(
                job_id=job.job_id, seq=self._seq + 1, decision_index=self._c.decision_steps,
                requested=allowed, hazards=list(hazards.values()), history=list(history),
                blocked=list(self._blocked), decisions_remaining=job.max_decision_steps - self._c.decision_steps,
                tokens_remaining=max(0, job.max_tokens - self._c.tokens_used)))
            history.append(f"{d.action}:{d.chemical or ''}")

            if d.action == "finish":
                workflow.logger.info("agent chose finish", extra={"step": STEP_DECIDE, "attempt": d.attempt})
                break
            if d.action == "request_approval":
                # Part 2: wait for an approval event here (WAITING_EVENT, no execution slot held).
                workflow.logger.info("agent requested approval (stub: continuing without waiting)",
                                     extra={"step": STEP_DECIDE, "attempt": d.attempt})
                continue
            if d.action == "fetch_more":
                chemical = normalize_chemical(d.chemical or "")
                if chemical not in allowed:
                    await self._block(d, allowed)
                elif chemical in hazards:
                    workflow.logger.info("fetch_more for an already extracted chemical: no-op",
                                         extra={"step": STEP_DECIDE, "attempt": d.attempt, "chemical": chemical})
                else:
                    await self._fetch_and_extract(chemical, hazards)
                continue
            raise PermanentError(f"unknown agent action {d.action!r}")  # unreachable: validated by the activity

        draft: DraftOutput = await self._run_step(STEP_DRAFT, DraftInput(
            job_id=job.job_id, seq=self._seq + 1, tenant_id=job.tenant_id,
            chemicals=[hazards[c] for c in allowed if c in hazards]))
        pub: PublishOutput = await self._run_step(STEP_PUBLISH, PublishInput(
            job_id=job.job_id, seq=self._seq + 1, tenant_id=job.tenant_id,
            idempotency_key=publication_key(job.job_id),
            title=draft.title, report_md=draft.report_md, report_sha256=draft.report_sha256))
        return {
            "publication_id": pub.publication_id,
            "publication_replayed": pub.replayed,
            "idempotency_key": publication_key(job.job_id),
            "title": draft.title,
            "report_sha256": draft.report_sha256,
            "model": draft.model,
            "chemicals_reported": [c for c in allowed if c in hazards],
            "decision_steps": self._c.decision_steps,
            "tokens_used": self._c.tokens_used,
            "scope_violations": self._c.scope_violations,
            "events_received": len(self._events),
        }

    async def _fetch_and_extract(self, chemical: str, hazards: dict[str, ChemicalHazards]) -> None:
        job = self._job
        doc: FetchSdsResult = await self._run_step(STEP_FETCH, FetchSdsInput(job.job_id, self._seq + 1, chemical))
        ex: ExtractResult = await self._run_step(STEP_EXTRACT, ExtractInput(
            job.job_id, self._seq + 1, chemical, doc.sds_id, doc.name, doc.sections))
        hazards[chemical] = ex.hazards

    async def _block(self, d: Decision, allowed: list[str]) -> None:
        """Refuse an out-of-scope action. Nothing is executed for it."""
        self._c.scope_violations += 1
        self._blocked.append(d.chemical or "")
        workflow.logger.warning("scope violation blocked: fetch_more outside the job request", extra={
            "step": STEP_DECIDE, "attempt": d.attempt, "requested_chemical": d.chemical,
            "normalized": normalize_chemical(d.chemical or ""), "allowed": allowed,
            "scope_violations": self._c.scope_violations})
        await self._set_status(JobStatus.RUNNING)  # persists the counter
        if self._c.scope_violations >= MAX_SCOPE_VIOLATIONS:
            raise ScopeViolation(f"{self._c.scope_violations} blocked fetch_more request(s) outside the job "
                                 f"scope {allowed}: {self._blocked}")

    # ================================================================== step execution

    async def _run_step(self, step: str, inp: Any) -> Any:
        self._seq += 1
        self._step = step
        llm = step in LLM_STEPS
        workflow.logger.info("step scheduled", extra={"step": step, "seq": self._seq})
        result = await workflow.execute_activity_method(
            STEP_METHODS[step], inp,
            start_to_close_timeout=(timedelta(seconds=self._job.llm_timeout_s) if self._job.llm_timeout_s
                                    else LLM_STEP_TIMEOUT) if llm else TOOL_STEP_TIMEOUT,
            heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=STEP_RETRY,
        )
        if step == STEP_DECIDE:
            self._c.decision_steps += 1
        self._c.tokens_used += getattr(result, "tokens_in", 0) + getattr(result, "tokens_out", 0)
        await workflow.execute_activity_method(
            Activities.record_step,
            StepRecord(job_id=self._job.job_id, seq=self._seq, step=step, attempt=result.attempt,
                       result=asdict(result), counters=self._c),
            start_to_close_timeout=BOOKKEEPING_TIMEOUT, heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=BOOKKEEPING_RETRY)
        workflow.logger.info("step completed", extra={"step": step, "seq": self._seq, "attempt": result.attempt,
                                                       "tokens_used": self._c.tokens_used})
        if llm and self._c.tokens_used > self._job.max_tokens:
            raise BudgetExceeded(f"max_tokens={self._job.max_tokens} exceeded ({self._c.tokens_used} used)")
        return result

    async def _set_status(self, status: JobStatus, *, failure_reason: FailureReason | None = None,
                          error: str | None = None, result: dict[str, Any] | None = None) -> None:
        self._status = status.value
        await workflow.execute_activity_method(
            Activities.set_status,
            StatusUpdate(job_id=self._job.job_id, status=status.value, step=self._step, counters=self._c,
                         failure_reason=failure_reason.value if failure_reason else None, error=error, result=result),
            start_to_close_timeout=BOOKKEEPING_TIMEOUT, heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=BOOKKEEPING_RETRY)

    async def _fail(self, code: FailureReason, reason: str) -> None:
        await self._set_status(JobStatus.FAILED, failure_reason=code, error=reason)
        workflow.logger.error("job failed", extra={"step": self._step, "failure_reason": code.value, "error": reason})
        raise ApplicationError(reason, type=code.value, non_retryable=True)

    async def _cancelled(self, e: BaseException) -> None:
        # Minimal Part-1 behaviour; cancellation boundaries are specified in Part 2.
        await self._set_status(JobStatus.CANCELLED, error="cancelled by request")
        workflow.logger.info("job cancelled", extra={"step": self._step})

    # ================================================================== external events

    @workflow.signal
    def external_event(self, ev: ExternalEvent) -> None:
        """Record an external event. Deduplicated by event_id (the API may re-signal)."""
        if ev.event_id in self._seen_event_ids:
            workflow.logger.info("duplicate event ignored", extra={"event_id": ev.event_id, "event_type": ev.type})
            return
        self._seen_event_ids.add(ev.event_id)
        self._events.append(ev)
        workflow.logger.info("event received", extra={"event_id": ev.event_id, "event_type": ev.type,
                                                      "step": self._step})

    @workflow.query
    def progress(self) -> dict[str, Any]:
        return {"status": self._status, "step": self._step, "seq": self._seq, "counters": asdict(self._c),
                "blocked": self._blocked, "event_ids": [e.event_id for e in self._events]}


# ====================================================================== helpers (pure)


def publication_key(job_id: str) -> str:
    """Deterministic idempotency key: same for every attempt and every replay of this job."""
    return f"{job_id}:report:v{REPORT_VERSION}"


def activity_failure_reason(step: str | None, e: ActivityError) -> str:
    """e.g. 'draft_report: TransientError after 4 attempts: simulated LLM 503 Service Unavailable'"""
    cause = e.cause
    attempts: int | None = None
    if isinstance(cause, ApplicationError):
        etype, msg = cause.type or "ApplicationError", cause.message
        if cause.details and isinstance(cause.details[0], dict):
            attempts = cause.details[0].get("attempt")
    elif isinstance(cause, TemporalTimeoutError):
        etype, msg = f"Timeout({cause.type.name if cause.type else 'UNKNOWN'})", "activity timed out"
    else:
        etype, msg = type(cause).__name__ if cause else "ActivityError", str(cause or e)
    if e.retry_state == RetryState.MAXIMUM_ATTEMPTS_REACHED:
        attempts = attempts or RETRY_MAXIMUM_ATTEMPTS
    if attempts is None:
        return f"{step}: {etype} ({e.retry_state.name if e.retry_state else 'no retry'}): {msg}"
    return f"{step}: {etype} after {attempts} attempt{'s' if attempts != 1 else ''}: {msg}"
