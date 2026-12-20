"""SdsReportWorkflow: the job's lifecycle. The workflow is the source of truth for job state.

    QUEUED -> RUNNING: fetch_sds(first) -> extract -> [agent_decide -> (fetch_sds -> extract)?]*
                       -> draft_report -> [WAITING_EVENT: approval] -> publish -> SUCCEEDED
    any non-terminal state -> CANCELLED (cancel) | TIMED_OUT (deadline) | FAILED (error, reject)

Durability: each activity result is recorded in Temporal's event history before the workflow sees
it. After a worker restart the workflow is replayed from history; completed steps are NOT executed
again. Every state change goes through `_transition`, which records it in `transitions` (and
`jobs`) via the set_status activity.

Agent guard (deterministic, in workflow code, not in the LLM activity):
  * fetch_more only for chemicals in the job request; otherwise blocked and counted
    (MAX_SCOPE_VIOLATIONS -> FAILED scope_violation).
  * max_decision_steps and max_tokens are hard budgets -> FAILED budget_exceeded.
  * Approval before publish is enforced HERE: if a requested chemical is in HIGH_HAZARD_CHEMICALS
    or job.require_approval is set, the job waits for approval even if the agent chose "finish"
    (logged and counted as approval_forced). The agent may also request approval for other jobs.

Events (see README, "Events"):
  * approve / reject: Temporal Update `approval` (update id = event_id). The validator rejects a
    wrong/stale approval_id or a wrong state, so a rejected event leaves no trace in history.
  * cancel: Signal `cancel`. Deduplicated by event_id here as well as in the API.
  * Waiting (WAITING_EVENT) is a workflow condition plus the deadline timer: no activity runs.

Deadline = created_at + ttl, enforced by one durable timer. Every wait and every step (except the
commit point) races against it and against cancellation.

Commit point: publish. Once the publish activity has been scheduled, cancel and deadline no
longer interrupt the job (a cancel is recorded as late); nothing before publish has external side
effects, so a cancelled or timed-out job needs no compensation.

Race rule: events are applied in workflow-history order and the first committed transition wins;
terminal states are final. Within one workflow task: cancel > deadline > reject > approve >
step completion (RACE_PRECEDENCE). The SDK applies all signals/updates of a workflow task before
resuming the main coroutine, so the main code always sees everything that arrived together.

Execution slots (Part 3, see sds_agent/slots.py): before every LLM/tool step the workflow requests a
slot (request_slot activity) and, unless it was granted inline, waits for the scheduler's
`slot_granted` signal. That wait is a workflow condition, not an activity, and cancel and deadline
apply during it. The job stays QUEUED until its first slot is granted. After the step, release_slot
frees the slot, so a job WAITING_EVENT never holds one. publish (the commit point) needs no slot.

Determinism rules: no I/O, no wall clock (workflow.now() only), no randomness here.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict
from datetime import datetime, timedelta
from typing import Any, Iterable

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
        CANCEL_DRAIN_TIMEOUT,
        HEARTBEAT_TIMEOUT,
        HIGH_HAZARD_CHEMICALS,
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
        APPROVAL_EVENT_TYPES,
        LLM_STEPS,
        RACE_PRECEDENCE,
        STEP_DECIDE,
        STEP_DRAFT,
        STEP_EXTRACT,
        STEP_FETCH,
        STEP_PUBLISH,
        TERMINAL_STATUS_VALUES,
        ApprovalEvent,
        CancelEvent,
        ChemicalHazards,
        Counters,
        DecideInput,
        Decision,
        DraftInput,
        DraftOutput,
        EventOutcome,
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
        SlotRequest,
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


class _Stop(Exception):
    """Cancel or deadline won: end the job in CANCELLED / TIMED_OUT."""

    def __init__(self, kind: str) -> None:
        super().__init__(kind)
        self.kind = kind


class _Rejected(Exception):
    def __init__(self, ev: ApprovalEvent) -> None:
        super().__init__(ev.event_id)
        self.ev = ev


def resolve_race(pending: Iterable[str]) -> str | None:
    """The winner among things that are pending in the same workflow task (RACE_PRECEDENCE)."""
    p = set(pending)
    return next((k for k in RACE_PRECEDENCE if k in p), None)


def approval_policy(chemicals: Iterable[str], require_approval: bool) -> str | None:
    """Why the workflow requires approval before publish, or None. Pure, deterministic."""
    if require_approval:
        return "require_approval=true"
    hh = [c for c in chemicals if c in HIGH_HAZARD_CHEMICALS]
    if hh:
        return "high hazard: " + ", ".join(f"{c} ({HIGH_HAZARD_CHEMICALS[c]})" for c in hh)
    return None


@workflow.defn(name="SdsReportWorkflow")
class SdsReportWorkflow:
    def __init__(self) -> None:
        self._job: JobInput | None = None
        self._status = JobStatus.QUEUED.value
        self._tseq = 0                                # transition counter; 0 = "created" (written by the API)
        self._step: str | None = None
        self._seq = 0
        self._c = Counters()
        self._blocked: list[str] = []
        self._notes: list[ExternalEvent] = []
        # events
        self._seen: set[str] = set()                  # processed event_ids (all types): layer-2 dedup
        self._duplicate_events = 0
        self._late_events = 0
        self._cancel: CancelEvent | None = None
        self._decision: ApprovalEvent | None = None   # approve/reject for the pending approval
        self._event_results: dict[str, dict[str, Any]] = {}   # update handlers return these
        self._to_record: list[EventOutcome] = []     # outcomes decided without a transition
        # deadline
        self._deadline: datetime | None = None
        self._deadline_fired = False
        self._deadline_task: asyncio.Task | None = None
        # approval
        self._approval_n = 0
        self._approval_id: str | None = None
        self._approval_pending = False
        self._approval_reason: str | None = None
        self._approval_forced = False
        self._agent_requested_approval = False
        self._committed = False                       # publish scheduled: the commit point
        # slots (Part 3)
        self._granted: set[str] = set()               # request_ids the scheduler granted (signal)
        self._waiting_slot: str | None = None         # request_id this job is queued on
        self._slot: str | None = None                 # request_id of the slot held now
        self._slots_lost = 0

    # ================================================================== main

    @workflow.run
    async def run(self, job: JobInput) -> JobOutcome:
        self._job = job
        self._deadline = datetime.fromisoformat(job.deadline)
        if workflow.unsafe.is_replaying_history_events():
            _replay_log.info("full history replay", extra={"event": "workflow_replay",
                             "history_events": workflow.info().get_current_history_length()})
        self._deadline_task = asyncio.create_task(self._deadline_timer())
        try:
            result = await self._lifecycle(job)
        except _Stop as s:
            await self._stopped(s.kind)
            await self._finish()
            return JobOutcome(job_id=job.job_id, status=self._status)
        except _Rejected as r:
            await self._fail(FailureReason.REJECTED_BY_REVIEWER,
                             f"rejected_by_reviewer: approval {r.ev.approval_id} rejected (event {r.ev.event_id})",
                             cause="reject", event_id=r.ev.event_id)
        except asyncio.CancelledError:
            # Temporal-level cancellation (not used by the API, which sends a `cancel` signal).
            if self._status not in TERMINAL_STATUS_VALUES:
                await self._transition(JobStatus.CANCELLED, "workflow_cancel", error="workflow cancelled")
            await self._finish()
            raise
        except ActivityError as e:
            await self._fail(FailureReason.STEP_FAILED, activity_failure_reason(self._step, e))
        except (ScopeViolation, BudgetExceeded) as e:
            code = FailureReason.SCOPE_VIOLATION if isinstance(e, ScopeViolation) else FailureReason.BUDGET_EXCEEDED
            await self._fail(code, f"{code.value}: {e.message}")
        except ApplicationError as e:  # any other error raised by workflow code itself
            await self._fail(FailureReason.STEP_FAILED, f"{self._step}: {e.type}: {e.message}")

        await self._transition(JobStatus.SUCCEEDED, "published", result=result)
        await self._finish()
        workflow.logger.info("job succeeded", extra={"step": self._step, "publication_id": result["publication_id"]})
        return JobOutcome(job_id=job.job_id, status=JobStatus.SUCCEEDED.value, publication_id=result["publication_id"])

    async def _lifecycle(self, job: JobInput) -> dict[str, Any]:
        # Still QUEUED: a cancel or an expired deadline that arrived before the first workflow task wins.
        # QUEUED -> RUNNING happens when the first slot is granted (in _run_step).
        self._check_stop()
        return await self._agent_loop(job)

    async def _agent_loop(self, job: JobInput) -> dict[str, Any]:
        # Scope = chemicals in the job request, normalized exactly like the SDS store and the API do.
        allowed = list(dict.fromkeys(n for n in (normalize_chemical(c) for c in job.chemicals) if n))
        hazards: dict[str, ChemicalHazards] = {}

        def policy_now() -> str | None:
            # Requested names AND the canonical SDS ids found for them, so an alias of a high-hazard
            # chemical ("Methylene chloride" -> dichloromethane) cannot skip approval.
            ids = [h.sds_id for h in hazards.values() if h.sds_id]
            return approval_policy(list(dict.fromkeys([*allowed, *ids])), job.require_approval)

        history: list[str] = []

        await self._fetch_and_extract(allowed[0], hazards)

        while True:
            if self._c.decision_steps >= job.max_decision_steps:
                raise BudgetExceeded(f"max_decision_steps={job.max_decision_steps} reached without 'finish'")
            d: Decision = await self._run_step(STEP_DECIDE, DecideInput(
                job_id=job.job_id, seq=self._seq + 1, decision_index=self._c.decision_steps,
                requested=allowed, hazards=list(hazards.values()), history=list(history),
                blocked=list(self._blocked), decisions_remaining=job.max_decision_steps - self._c.decision_steps,
                tokens_remaining=max(0, job.max_tokens - self._c.tokens_used),
                approval_required=policy_now() is not None, approval_requested=self._agent_requested_approval))
            history.append(f"{d.action}:{d.chemical or ''}")

            if d.action == "finish":
                workflow.logger.info("agent chose finish", extra={"step": STEP_DECIDE, "attempt": d.attempt})
                break
            if d.action == "request_approval":
                # Recorded here; the wait itself happens after the draft (the reviewer approves the report).
                if not self._agent_requested_approval:
                    self._agent_requested_approval = True
                    workflow.logger.info("agent requested approval (wait happens before publish)",
                                         extra={"step": STEP_DECIDE, "attempt": d.attempt, "policy": policy_now()})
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

        # Approval gate. Enforced by the workflow: the agent cannot skip a required approval.
        policy = policy_now()
        if policy is not None and not self._agent_requested_approval:
            workflow.logger.warning("approval_forced: policy requires approval but the agent chose finish; "
                                    "the workflow overrides it", extra={"step": STEP_DECIDE, "policy": policy,
                                                                        "event": "approval_forced"})
            await self._await_approval(policy, forced=True)
        elif policy is not None or self._agent_requested_approval:
            await self._await_approval(policy or "requested by the agent", forced=False)

        # Commit point: from here on cancel/deadline do not interrupt the job.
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
            "approval_id": self._approval_id,
            "approval_reason": self._approval_reason,
            "approval_forced": self._approval_forced,
            "events_received": len(self._seen),
            "duplicate_events": self._duplicate_events,
            "late_events": self._late_events,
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
        await self._transition(JobStatus.RUNNING, "scope_violation")  # same state: persists the counter
        if self._c.scope_violations >= MAX_SCOPE_VIOLATIONS:
            raise ScopeViolation(f"{self._c.scope_violations} blocked fetch_more request(s) outside the job "
                                 f"scope {allowed}: {self._blocked}")

    # ================================================================== approval (WAITING_EVENT)

    async def _await_approval(self, reason: str, *, forced: bool) -> None:
        self._check_stop()
        self._approval_n += 1
        self._approval_id = f"{self._job.job_id}:approval:{self._approval_n}"
        self._approval_reason = reason
        self._approval_forced = self._approval_forced or forced
        self._decision = None
        await self._transition(JobStatus.WAITING_EVENT, "approval_forced" if forced else "approval_requested")
        # The approval opens once WAITING_EVENT (with its approval_id) is recorded, i.e. when GET /jobs shows it.
        self._approval_pending = True
        workflow.logger.info("waiting for approval", extra={"approval_id": self._approval_id, "reason": reason,
                                                            "deadline": self._deadline.isoformat()})
        # No activity runs while waiting: in Temporal this is only a condition and the deadline timer,
        # so no worker slot is held and a worker restart loses nothing (state is rebuilt from history).
        await workflow.wait_condition(lambda: self._decision is not None or self._stop_kind() is not None)
        self._approval_pending = False
        pending = {k for k in ("cancel", "deadline") if self._is_pending(k)}
        d = self._decision
        if d is not None:
            pending.add(d.type)
        winner = resolve_race(pending)
        if winner in ("cancel", "deadline"):
            if d is not None:
                self._settle(d.event_id, "superseded", self._final_status_for(winner),
                             f"{winner} arrived in the same workflow task and has precedence over {d.type}")
            raise _Stop(winner)
        if winner == "reject":
            raise _Rejected(d)
        await self._transition(JobStatus.RUNNING, "approved", event_id=d.event_id)
        self._settle(d.event_id, "accepted", self._status)

    @workflow.update
    async def approval(self, ev: ApprovalEvent) -> dict[str, Any]:
        if ev.event_id in self._seen:          # same event_id again with another update id: no second effect
            self._duplicate_events += 1
            workflow.logger.info("duplicate event ignored", extra={"event_id": ev.event_id, "event_type": ev.type})
            await workflow.wait_condition(lambda: ev.event_id in self._event_results)
            return {**self._event_results[ev.event_id], "duplicate": True}
        self._seen.add(ev.event_id)
        self._decision = ev
        workflow.logger.info("approval event received", extra={"event_id": ev.event_id, "event_type": ev.type,
                                                               "approval_id": ev.approval_id})
        await workflow.wait_condition(lambda: ev.event_id in self._event_results)
        return self._event_results[ev.event_id]

    @approval.validator
    def _validate_approval(self, ev: ApprovalEvent) -> None:
        """Rejecting here leaves no trace in history; the API answers 409 with the current state.
        Logs the history length of the workflow task it runs in (E5b: same value as the cancel's
        "cancel requested" line = both events were processed in the same workflow task)."""
        if ev.event_id in self._seen:
            return
        workflow.logger.info("approval event validating", extra={
            "event_id": ev.event_id, "event_type": ev.type, "job_status": self._status,
            "cancel_pending": self._cancel is not None, "history_length": workflow.info().get_current_history_length()})
        if ev.type not in APPROVAL_EVENT_TYPES:
            raise ApplicationError(f"unsupported event type {ev.type!r}", type="bad_event")
        if self._status in TERMINAL_STATUS_VALUES or self._committed:
            raise ApplicationError(f"late: job is {self._status}" + (" (publish started)" if self._committed else ""),
                                   type="late")
        if self._cancel is not None or self._deadline_passed():
            raise ApplicationError("late: cancellation or deadline is being applied", type="late")
        if self._status != JobStatus.WAITING_EVENT.value or not self._approval_pending or self._decision is not None:
            raise ApplicationError(f"wrong_state: job is {self._status}, no approval pending", type="wrong_state")
        if ev.approval_id != self._approval_id:
            raise ApplicationError(f"stale_approval_id: {ev.approval_id!r} is not the pending approval "
                                   f"{self._approval_id!r}", type="stale_approval_id")

    # ================================================================== cancel / deadline

    @workflow.signal
    def cancel(self, ev: CancelEvent) -> None:
        if ev.event_id in self._seen:
            self._duplicate_events += 1
            workflow.logger.info("duplicate event ignored", extra={"event_id": ev.event_id, "event_type": "cancel"})
            return
        self._seen.add(ev.event_id)
        if self._status in TERMINAL_STATUS_VALUES or self._committed:
            self._late_events += 1
            why = f"job is {self._status}" if self._status in TERMINAL_STATUS_VALUES else \
                "publish (commit point) already started; the job completes"
            workflow.logger.warning("late cancel ignored", extra={"event_id": ev.event_id, "reason": why,
                                                                  "event": "late_event"})
            self._to_record.append(EventOutcome(ev.event_id, "late", self._status, why))
            return
        if self._cancel is not None:
            self._to_record.append(EventOutcome(ev.event_id, "superseded", self._status,
                                                f"cancel {self._cancel.event_id} is already being applied"))
            return
        self._cancel = ev
        workflow.logger.info("cancel requested", extra={"event_id": ev.event_id, "step": self._step,
                                                        "job_status": self._status, "reason": ev.reason,
                                                        "history_length": workflow.info().get_current_history_length()})

    async def _deadline_timer(self) -> None:
        remaining = (self._deadline - workflow.now()).total_seconds()
        if remaining > 0:
            await workflow.sleep(remaining)
        self._deadline_fired = True

    def _deadline_passed(self) -> bool:
        return self._deadline_fired or workflow.now() >= self._deadline

    def _is_pending(self, kind: str) -> bool:
        return self._cancel is not None if kind == "cancel" else self._deadline_passed()

    def _stop_kind(self) -> str | None:
        return resolve_race(k for k in ("cancel", "deadline") if self._is_pending(k))

    def _check_stop(self) -> None:
        """Cancellation boundary: no new step or wait starts once cancel/deadline is pending."""
        kind = self._stop_kind()
        if kind:
            raise _Stop(kind)

    @staticmethod
    def _final_status_for(kind: str) -> str:
        return JobStatus.CANCELLED.value if kind == "cancel" else JobStatus.TIMED_OUT.value

    async def _stopped(self, kind: str) -> None:
        if kind == "cancel":
            reason = self._cancel.reason or "no reason given"
            await self._transition(JobStatus.CANCELLED, "cancel", event_id=self._cancel.event_id,
                                   error=f"cancelled by request in state {self._status}: {reason}")
        else:
            await self._transition(JobStatus.TIMED_OUT, "deadline",
                                   error=f"deadline {self._deadline.isoformat()} reached in state {self._status}"
                                         + (f" (step {self._step})" if self._status == "RUNNING" else ""))

    # ================================================================== step execution

    async def _run_step(self, step: str, inp: Any) -> Any:
        self._check_stop()
        self._seq += 1
        self._step = step
        llm = step in LLM_STEPS
        commit = step == STEP_PUBLISH
        if commit:
            self._committed = True   # decided in the same workflow task that schedules publish

        def start() -> asyncio.Task:
            workflow.logger.info("step scheduled", extra={"step": step, "seq": self._seq, "slot": self._slot})
            return workflow.start_activity_method(
                STEP_METHODS[step], inp,
                start_to_close_timeout=(timedelta(seconds=self._job.llm_timeout_s) if self._job.llm_timeout_s
                                        else LLM_STEP_TIMEOUT) if llm else TOOL_STEP_TIMEOUT,
                heartbeat_timeout=HEARTBEAT_TIMEOUT,
                retry_policy=STEP_RETRY,
                cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            )

        if commit:
            result = await start()
        else:
            n = 0
            while True:
                n += 1
                self._slot = await self._acquire_slot(step, n)
                try:
                    handle = start()
                    if self._status == JobStatus.QUEUED.value:
                        # first slot granted: QUEUED -> RUNNING, recorded while the step already runs
                        await self._transition(JobStatus.RUNNING, "started")
                    result = await self._race(step, handle)
                except ActivityError as e:
                    if _error_type(e) != "SlotLost":
                        raise
                    self._slots_lost += 1
                    workflow.logger.warning("slot lost (lease expired): requesting a new one",
                                            extra={"step": step, "seq": self._seq, "slot": self._slot})
                    continue
                finally:
                    await self._release_slot()
                break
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

    # ================================================================== slots (Part 3)

    async def _acquire_slot(self, step: str, n: int) -> str:
        """Request a slot and wait for it (QUEUED, or between steps). Cancel and deadline win over a
        grant in the same workflow task; the request is then withdrawn and the job stops."""
        while True:
            rid = f"{self._job.job_id}:{self._seq}:{n}"
            state = await workflow.execute_activity_method(
                Activities.request_slot,
                SlotRequest(request_id=rid, task_queue=workflow.info().task_queue, job_id=self._job.job_id,
                            tenant_id=self._job.tenant_id, step=step, seq=self._seq, priority=self._job.priority,
                            job_class=self._job.job_class),
                start_to_close_timeout=BOOKKEEPING_TIMEOUT, retry_policy=BOOKKEEPING_RETRY)
            if state == "lost":
                n += 1
                continue
            if state == "granted" or rid in self._granted:
                if self._stop_kind() is None:
                    return rid
            else:
                self._waiting_slot = rid
                workflow.logger.info("waiting for a slot", extra={"step": step, "seq": self._seq, "slot": rid})
                await workflow.wait_condition(lambda: rid in self._granted or self._stop_kind() is not None)
                self._waiting_slot = None
                if self._stop_kind() is None:
                    return rid
            self._slot = rid
            await self._release_slot()
            raise _Stop(self._stop_kind())

    async def _release_slot(self) -> None:
        rid, self._slot = self._slot, None
        if rid is None:
            return
        try:
            await workflow.execute_activity_method(
                Activities.release_slot, rid, start_to_close_timeout=BOOKKEEPING_TIMEOUT,
                retry_policy=BOOKKEEPING_RETRY)
        except asyncio.CancelledError:
            # Temporal-level cancellation of the workflow: the lease expires and the slot is reclaimed.
            workflow.logger.warning("slot not released (workflow cancelled); its lease will expire",
                                    extra={"slot": rid})
            raise

    @workflow.signal
    def slot_granted(self, request_id: str) -> None:
        self._granted.add(request_id)

    async def _race(self, step: str, handle: asyncio.Task) -> Any:
        """Step completion vs cancel vs deadline. A stop that is pending in the same workflow task as
        the completion wins (cancel > deadline > step completion); the step's result is then discarded."""
        stop = asyncio.ensure_future(workflow.wait_condition(lambda: self._stop_kind() is not None))
        await workflow.wait([handle, stop], return_when=asyncio.FIRST_COMPLETED)
        kind = self._stop_kind()
        if not stop.done():
            stop.cancel()
        if kind is None:
            return handle.result()   # raises ActivityError if the step failed
        await self._drain(step, handle, kind)
        raise _Stop(kind)

    async def _drain(self, step: str, handle: asyncio.Task, kind: str) -> None:
        """Stop the in-flight step: request cancellation (delivered with the next heartbeat, ~1 s) and wait
        up to CANCEL_DRAIN_TIMEOUT for the activity to stop. A result that still arrives is discarded."""
        ctx = {"step": step, "seq": self._seq, "stop": kind}
        if not handle.done():
            handle.cancel()
            workflow.logger.info("cancellation requested for in-flight step", extra=ctx)
            await workflow.wait([handle], timeout=CANCEL_DRAIN_TIMEOUT.total_seconds())
        if not handle.done():
            workflow.logger.warning("in-flight step did not stop in time; its result will be ignored", extra=ctx)
            return
        try:
            handle.result()
            workflow.logger.warning("late step result discarded", extra={**ctx, "event": "late_result_discarded"})
        except ActivityError as e:
            if is_cancelled_exception(e):
                workflow.logger.info("in-flight step stopped", extra={**ctx, "event": "step_cancelled"})
            else:
                workflow.logger.info("in-flight step failed after the stop; ignored", extra=ctx)
        except asyncio.CancelledError:
            workflow.logger.info("in-flight step stopped", extra={**ctx, "event": "step_cancelled"})

    # ================================================================== transitions and bookkeeping

    async def _transition(self, to: JobStatus, cause: str, *, event_id: str | None = None,
                          failure_reason: FailureReason | None = None, error: str | None = None,
                          result: dict[str, Any] | None = None) -> None:
        frm = self._status
        if frm in TERMINAL_STATUS_VALUES:   # terminal states are final (never reached: callers stop first)
            workflow.logger.error("transition out of a terminal state refused", extra={"from": frm, "to": to.value})
            return
        self._status = to.value
        if frm != to.value:
            self._tseq += 1
            workflow.logger.info("transition", extra={"from_status": frm, "to_status": to.value, "cause": cause,
                                                      "event_id": event_id, "step": self._step})
        await workflow.execute_activity_method(
            Activities.set_status,
            StatusUpdate(job_id=self._job.job_id, status=to.value, step=self._step, counters=self._c,
                         failure_reason=failure_reason.value if failure_reason else None, error=error, result=result,
                         from_status=frm, cause=cause, event_id=event_id, transition_seq=self._tseq,
                         at=workflow.now().isoformat(), approval_id=self._approval_id,
                         approval_reason=self._approval_reason, approval_forced=self._approval_forced),
            start_to_close_timeout=BOOKKEEPING_TIMEOUT, heartbeat_timeout=HEARTBEAT_TIMEOUT,
            retry_policy=BOOKKEEPING_RETRY)

    def _settle(self, event_id: str, outcome: str, state: str, reason: str | None = None) -> None:
        """Result returned to the Update caller of an approve/reject event."""
        self._event_results[event_id] = {"outcome": outcome, "state": state, "reason": reason,
                                         "approval_id": self._approval_id}

    async def _fail(self, code: FailureReason, reason: str, *, cause: str = "error",
                    event_id: str | None = None) -> None:
        await self._transition(JobStatus.FAILED, cause, event_id=event_id, failure_reason=code, error=reason)
        if event_id:
            self._settle(event_id, "accepted", self._status)
        await self._finish()
        workflow.logger.error("job failed", extra={"step": self._step, "failure_reason": code.value, "error": reason})
        raise ApplicationError(reason, type=code.value, non_retryable=True)

    async def _finish(self) -> None:
        """After the terminal transition: answer every waiting Update, write the outcomes of late or
        superseded events, and complete only when all handlers are done."""
        if self._deadline_task and not self._deadline_task.done():
            self._deadline_task.cancel()
        d = self._decision
        if d is not None and d.event_id not in self._event_results:
            self._settle(d.event_id, "superseded", self._status, f"job ended {self._status} first")
        while True:
            if self._to_record:
                batch, self._to_record = self._to_record, []
                await workflow.execute_activity_method(
                    Activities.record_event_outcomes, batch,
                    start_to_close_timeout=BOOKKEEPING_TIMEOUT, retry_policy=BOOKKEEPING_RETRY)
            await workflow.wait_condition(workflow.all_handlers_finished)
            if not self._to_record:
                return

    # ================================================================== other events and queries

    @workflow.signal
    def external_event(self, ev: ExternalEvent) -> None:
        """A note: recorded, deduplicated by event_id, no state change."""
        if ev.event_id in self._seen:
            self._duplicate_events += 1
            workflow.logger.info("duplicate event ignored", extra={"event_id": ev.event_id, "event_type": ev.type})
            return
        self._seen.add(ev.event_id)
        self._notes.append(ev)
        workflow.logger.info("event received", extra={"event_id": ev.event_id, "event_type": ev.type,
                                                      "step": self._step})

    @workflow.query
    def progress(self) -> dict[str, Any]:
        return {"status": self._status, "step": self._step, "seq": self._seq, "counters": asdict(self._c),
                "blocked": self._blocked, "deadline": self._deadline.isoformat() if self._deadline else None,
                "approval_id": self._approval_id, "approval_pending": self._approval_pending,
                "approval_forced": self._approval_forced, "cancel_requested": self._cancel is not None,
                "committed": self._committed, "event_ids": sorted(self._seen),
                "duplicate_events": self._duplicate_events, "late_events": self._late_events,
                "waiting_slot": self._waiting_slot, "slot": self._slot, "slots_lost": self._slots_lost}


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


def _error_type(e: ActivityError) -> str | None:
    cause = e.cause
    return cause.type if isinstance(cause, ApplicationError) else None
