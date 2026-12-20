"""Activities: every side effect and every non-deterministic call lives here.

Step activities (fetch_sds, extract, agent_decide, draft_report, publish) are wrapped by
`step_activity`, which for every physical attempt:
  * inserts a `calls` row (outcome 'started') and closes it with ok/transient/permanent/cancelled;
  * heartbeats every HEARTBEAT_INTERVAL_S, so a dead worker is detected after HEARTBEAT_TIMEOUT;
  * re-raises failures as ApplicationError(type=<original type>, details=[{"attempt": n}]) so the
    workflow can write "draft_report: TransientError after 4 attempts: ...".
Bookkeeping activities (record_step, set_status, record_event_outcomes) write the job record,
the transition log and event outcomes; all are idempotent.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import random
import socket
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, TypeVar

import asyncpg
import httpx
from temporalio import activity
from temporalio.exceptions import ApplicationError

from . import slots
from .chaos import CURRENT_CALL_ID, Chaos
from .config import (HEARTBEAT_INTERVAL_S, JOB_CLASS_STEP_S, NON_RETRYABLE_ERROR_TYPES, RETRY_MAXIMUM_ATTEMPTS,
                     Settings)
from .errors import PermanentError, TransientError
from .llm import LLMClient, make_llm
from .tools import sds_extract as X
from .tools.sds_store import SdsStore, make_store
from .schemas import (
    STEP_DECIDE,
    STEP_DRAFT,
    STEP_EXTRACT,
    STEP_FETCH,
    STEP_KIND,
    STEP_PUBLISH,
    TERMINAL_STATUS_VALUES,
    ChemicalHazards,
    Decision,
    DecideInput,
    DraftInput,
    DraftOutput,
    EventOutcome,
    ExtractInput,
    ExtractResult,
    FetchSdsInput,
    FetchSdsResult,
    PublishInput,
    PublishOutput,
    SlotRequest,
    StatusUpdate,
    StepRecord,
)

WORKER_ID = f"{socket.gethostname()}:{os.getpid()}"
log = activity.logger

T = TypeVar("T")


def _classify(e: BaseException) -> str:
    if isinstance(e, asyncio.CancelledError):
        return "cancelled"
    if isinstance(e, ApplicationError) and (e.non_retryable or e.type in NON_RETRYABLE_ERROR_TYPES):
        return "permanent"
    return "transient"


def _with_attempt(e: Exception, attempt: int) -> ApplicationError:
    """Same type / retryability / message, plus the attempt number in details."""
    delay = None
    if isinstance(e, ApplicationError):
        etype, non_retryable, msg = e.type or type(e).__name__, e.non_retryable, e.message
        delay = e.next_retry_delay
    else:
        etype, non_retryable, msg = type(e).__name__, False, str(e) or type(e).__name__
    return ApplicationError(msg, {"attempt": attempt}, type=etype, non_retryable=non_retryable,
                            next_retry_delay=delay)


async def _heartbeat_forever(lease: Callable[[], Awaitable[bool]] | None = None, every_s: float = 10.0,
                             on_lost: Callable[[], None] | None = None) -> None:
    """Temporal heartbeat every HEARTBEAT_INTERVAL_S; if the step holds a slot, also extend its lease
    every `every_s`. A lease that can no longer be extended (reclaimed) stops the step via `on_lost`."""
    last = asyncio.get_running_loop().time()
    while True:
        activity.heartbeat()
        await asyncio.sleep(HEARTBEAT_INTERVAL_S)
        if lease is not None and asyncio.get_running_loop().time() - last >= every_s:
            last = asyncio.get_running_loop().time()
            if not await lease():
                if on_lost:
                    on_lost()
                return


class SlotLost(ApplicationError):
    """The step's slot lease expired and was reclaimed; the workflow requests a new slot."""

    def __init__(self, msg: str) -> None:
        super().__init__(msg, type="SlotLost", non_retryable=True)


def step_activity(name: str) -> Callable:
    kind = STEP_KIND[name]

    def deco(fn: Callable[[Any, Any], Awaitable[T]]) -> Callable:
        @functools.wraps(fn)
        async def wrapper(self: "Activities", inp: Any) -> T:
            attempt = activity.info().attempt
            # Part 3: every LLM/tool step runs on a granted slot (publish, the commit point, does not).
            slot_id = None
            if name != STEP_PUBLISH:
                slot_id = await slots.claim_for_step(self.pool, inp.job_id, inp.seq, self.s.slot_lease_ttl_s)
                if slot_id is None:
                    log.warning("no granted slot for this step (lease expired and reclaimed)",
                                extra={"seq": inp.seq, "event": "slot_lost"})
                    raise SlotLost(f"{name}: slot for step {inp.seq} was reclaimed (lease expired)")
            t_start = asyncio.get_running_loop().time()
            call_id = await self.pool.fetchval(
                """INSERT INTO calls (job_id, step, seq, attempt, kind, worker)
                   VALUES ($1::uuid, $2, $3, $4, $5, $6) RETURNING call_id""",
                inp.job_id, name, inp.seq, attempt, kind, WORKER_ID)
            token = CURRENT_CALL_ID.set(call_id)
            lost: list[bool] = []
            me = asyncio.current_task()
            ttl = self.s.slot_lease_ttl_s
            hb = asyncio.create_task(_heartbeat_forever(
                (lambda: slots.extend(self.pool, slot_id, ttl)) if slot_id else None, every_s=max(1.0, ttl / 3),
                on_lost=lambda: (lost.append(True), me.cancel())))
            log.info("attempt started", extra={"seq": inp.seq, "call_id": call_id, "slot": slot_id})
            try:
                result = await fn(self, inp)
                await self._pad_to_class(inp, name, attempt, t_start)
                if self.s.sim_hold_step == name:
                    # Part 2 race hook: the step's work is done; its completion is "fired" externally.
                    await self.chaos.hold(inp.job_id, name)
            except BaseException as e:
                outcome = _classify(e)
                await self.pool.execute(
                    "UPDATE calls SET ended_at = clock_timestamp(), outcome = $2, error = $3 WHERE call_id = $1",
                    call_id, outcome, f"{type(e).__name__}: {e}"[:500])
                log.warning("attempt failed", extra={"seq": inp.seq, "outcome": outcome,
                                                     "error_type": getattr(e, "type", None) or type(e).__name__,
                                                     "error": str(e)[:300]})
                if lost:
                    raise SlotLost(f"{name}: slot lease lost during the step") from None
                if slot_id and (outcome == "permanent" or (outcome == "transient" and attempt >= RETRY_MAXIMUM_ATTEMPTS)):
                    # Final failure: no retry will use the slot. (Cancelled: the workflow releases it.)
                    await slots.release(self.pool, slot_id, f"step_{outcome}")
                if isinstance(e, Exception):
                    raise _with_attempt(e, attempt) from None
                raise
            finally:
                hb.cancel()
                CURRENT_CALL_ID.reset(token)
            tin, tout = getattr(result, "tokens_in", 0), getattr(result, "tokens_out", 0)
            await self.pool.execute(
                """UPDATE calls SET ended_at = clock_timestamp(), outcome = 'ok', tokens_in = $2, tokens_out = $3,
                                    model = $4, tokens_estimated = $5
                   WHERE call_id = $1""", call_id, tin, tout, getattr(result, "model", None),
                bool(getattr(result, "tokens_estimated", False)))
            if slot_id:
                # Free the slot as soon as the step's work is done, without waiting for the workflow's
                # release_slot (an idempotent backstop). If this worker dies before Temporal records the
                # result, the retried attempt finds no slot (SlotLost) and the workflow requests a new one.
                await slots.release(self.pool, slot_id, "step_done")
            log.info("attempt succeeded", extra={"seq": inp.seq, "tokens_in": tin, "tokens_out": tout})
            return result

        return activity.defn(name=name)(wrapper)

    return deco


class Activities:
    def __init__(self, pool: asyncpg.Pool, http: httpx.AsyncClient, settings: Settings,
                 llm: LLMClient | None = None) -> None:
        self.pool = pool
        self.http = http
        self.s = settings
        self.chaos = Chaos(settings, pool)
        self.llm = llm or make_llm(settings, http)
        # Real backend: chunks.jsonl is read here, once, at worker startup (cached per process).
        self.sds: SdsStore = make_store(settings.sds_mode, real_path=settings.sds_real_path, seed=settings.sim_seed)

        self._job_class: dict[str, str | None] = {}

    def all(self) -> list[Callable]:
        return [self.fetch_sds, self.extract, self.agent_decide, self.draft_report, self.publish,
                self.record_step, self.set_status, self.record_event_outcomes, self.request_slot,
                self.release_slot]

    async def _pad_to_class(self, inp: Any, step: str, attempt: int, t_start: float) -> None:
        """SIM mode + job_class: stretch the step to JOB_CLASS_STEP_S[class] x U[0.8, 1.2] (seeded)."""
        if self.s.llm_mode != "sim" or step == STEP_PUBLISH:
            return
        if inp.job_id not in self._job_class:
            if len(self._job_class) > 50_000:
                self._job_class.clear()
            self._job_class[inp.job_id] = await self.pool.fetchval(
                "SELECT job_class FROM jobs WHERE job_id = $1::uuid", inp.job_id)
        cls = self._job_class[inp.job_id]
        if cls not in JOB_CLASS_STEP_S:
            return
        rng = random.Random(f"{self.s.sim_seed}:{inp.job_id}:{step}:{inp.seq}:{attempt}:class")
        target = JOB_CLASS_STEP_S[cls] * rng.uniform(0.8, 1.2)
        remaining = target - (asyncio.get_running_loop().time() - t_start)
        if remaining > 0:
            await asyncio.sleep(remaining)

    # ------------------------------------------------------------------ slots (Part 3)

    @activity.defn(name="request_slot")
    async def request_slot(self, r: SlotRequest) -> str:
        """Insert a slot request; 'granted' inline if the pool's queue is empty and both caps have room,
        else 'pending' (the scheduler grants it later and signals the workflow), or 'lost'."""
        state = await slots.request(self.pool, r, self.s)
        log.info("slot requested", extra={"request_id": r.request_id, "job_step": r.step, "slot_state": state})
        return state

    @activity.defn(name="release_slot")
    async def release_slot(self, request_id: str) -> None:
        """Free the slot after the step (or withdraw a pending request). Idempotent by request_id."""
        state = await slots.release(self.pool, request_id, "released_by_workflow")
        log.info("slot released", extra={"request_id": request_id, "slot_state": state or "already_ended"})

    def _delay(self, job_id: str) -> Callable[[str, float], Awaitable[None]]:
        attempt = activity.info().attempt
        return lambda step, secs: self.chaos.delay(job_id, step, secs, attempt=attempt)

    # ------------------------------------------------------------------ tool: fetch SDS

    @step_activity(STEP_FETCH)
    async def fetch_sds(self, inp: FetchSdsInput) -> FetchSdsResult:
        """Tool call: look the chemical up in the SDS store (SDS_MODE=real|sim).
        Simulated latency (crash-during point) and transient errors apply to both backends."""
        attempt = activity.info().attempt
        rng = random.Random(f"{self.s.sim_seed}:{inp.job_id}:{STEP_FETCH}:{inp.seq}:{attempt}")
        await self._delay(inp.job_id)(STEP_FETCH, self.s.sim_tool_delay_s)
        if rng.random() < self.s.sim_tool_transient_rate:
            raise TransientError("simulated SDS repository timeout")
        sds = self.sds.get_sds(inp.chemical)  # PermanentError("sds_not_found: ...") if unknown
        log.info("SDS fetched", extra={"seq": inp.seq, "chemical": inp.chemical, "sds_id": sds["chemical"],
                                       "source": sds["source"], "sds_mode": self.sds.mode})
        return FetchSdsResult(chemical=inp.chemical, sds_id=sds["chemical"], name=sds["name"], source=sds["source"],
                              sections=sds["sections"], attempt=attempt)

    # ------------------------------------------------------------------ tool: extract

    @step_activity(STEP_EXTRACT)
    async def extract(self, inp: ExtractInput) -> ExtractResult:
        sec = {k: inp.sections.get(k, "") for k in ("2", "7", "8", "10")}
        hazards = ChemicalHazards(
            chemical=inp.chemical,
            product_name=inp.name,
            cas_number=None,
            signal_word=X.signal_word(sec["2"]),
            hazard_statements=X.hazard_statements(sec["2"]),
            ppe=X.ppe(sec["8"]),
            incompatibilities=X.incompatibilities(sec["10"], sec["7"]),
            sds_id=inp.sds_id,
            hazard_classes=X.hazard_classes(sec["2"]),
            handling_storage=X.handling_storage(sec["7"]),
        )
        if not hazards.signal_word and not hazards.hazard_statements:
            log.warning("no hazard data extracted from section 2", extra={"seq": inp.seq, "sds_id": inp.sds_id})
        return ExtractResult(hazards=hazards, attempt=activity.info().attempt)

    # ------------------------------------------------------------------ LLM: agent decision

    @step_activity(STEP_DECIDE)
    async def agent_decide(self, inp: DecideInput) -> Decision:
        attempt = activity.info().attempt
        d = await self.llm.decide(inp, attempt, self._delay(inp.job_id))
        await self.chaos.crash_once("during", inp.job_id, STEP_DECIDE, attempt=attempt)  # real-LLM crash point
        log.info("agent decision", extra={"seq": inp.seq, "action": d.action, "chemical": d.chemical,
                                          "rationale": d.rationale[:200]})
        return d

    # ------------------------------------------------------------------ LLM: draft

    @step_activity(STEP_DRAFT)
    async def draft_report(self, inp: DraftInput) -> DraftOutput:
        attempt = activity.info().attempt
        out = await self.llm.draft(inp, attempt, self._delay(inp.job_id))
        await self.chaos.crash_once("during", inp.job_id, STEP_DRAFT, attempt=attempt)  # real-LLM crash point
        return out

    # ------------------------------------------------------------------ side effect: publish

    @step_activity(STEP_PUBLISH)
    async def publish(self, inp: PublishInput) -> PublishOutput:
        """Register the report in the safety registry with the workflow-computed idempotency key.
        Every attempt (retry, crash, lost response) sends the same key -> one logical publication."""
        attempt = activity.info().attempt
        body = {"job_id": inp.job_id, "tenant_id": inp.tenant_id, "title": inp.title,
                "report_sha256": inp.report_sha256, "report_md": inp.report_md}
        try:
            r = await self.http.post(f"{self.s.registry_url}/publications", json=body,
                                     headers={"Idempotency-Key": inp.idempotency_key})
        except httpx.TransportError as e:
            raise TransientError(f"registry unreachable: {e!r}") from e
        if r.status_code >= 500 or r.status_code == 429:
            raise TransientError(f"registry returned HTTP {r.status_code}")
        if r.status_code not in (200, 201):
            raise PermanentError(f"registry rejected publication: HTTP {r.status_code} {r.text[:200]}")
        pub_id = r.json()["publication_id"]
        replayed = r.headers.get("Idempotent-Replay", "false").lower() == "true"
        log.info("registry acknowledged publication", extra={
            "seq": inp.seq, "publication_id": pub_id, "replayed": replayed, "idempotency_key": inp.idempotency_key})
        if self.s.fault_drop_ack and attempt <= self.s.fault_drop_ack_times:
            raise TransientError(f"FAULT_DROP_ACK: publication {pub_id} was stored but the acknowledgement "
                                 f"is treated as lost (attempt {attempt})")
        return PublishOutput(publication_id=pub_id, replayed=replayed, attempt=attempt)

    # ------------------------------------------------------------------ bookkeeping (idempotent)

    @activity.defn(name="record_step")
    async def record_step(self, rec: StepRecord) -> None:
        """Persist a completed step result. Called by the workflow only after Temporal has
        durably recorded the activity completion. ON CONFLICT makes retries/replays no-ops."""
        c = rec.counters
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute(
                """INSERT INTO step_results (job_id, seq, step, attempt, result_json)
                   VALUES ($1::uuid, $2, $3, $4, $5) ON CONFLICT (job_id, seq) DO NOTHING""",
                rec.job_id, rec.seq, rec.step, rec.attempt, rec.result)
            await conn.execute(
                """UPDATE jobs SET current_step = $2, decision_steps = $3, tokens_used = $4,
                                   scope_violations = $5, updated_at = now()
                    WHERE job_id = $1::uuid AND status <> ALL($6::text[])""",
                rec.job_id, rec.step, c.decision_steps, c.tokens_used, c.scope_violations, TERMINAL_STATUS_VALUES)
        log.info("step result recorded", extra={"seq": rec.seq, "job_step": rec.step, "step_attempt": rec.attempt})
        await self.chaos.crash_once("after", rec.job_id, rec.step, attempt=rec.attempt)

    @activity.defn(name="set_status")
    async def set_status(self, upd: StatusUpdate) -> bool:
        """Idempotent status write + transition log, in one transaction.

        The workflow decides every transition; this only records it. `transitions` (job_id, seq) makes a
        retried write a no-op. A terminal job is never updated: the WHERE clause skips it, and the
        `jobs_terminal_guard` trigger rejects (and logs to invalid_transitions) anything that gets past."""
        c = upd.counters
        transition = upd.from_status is not None and upd.from_status != upd.status
        async with self.pool.acquire() as conn, conn.transaction():
            if transition:
                await conn.execute(
                    """INSERT INTO transitions (job_id, seq, from_status, to_status, cause, event_id, at)
                       VALUES ($1::uuid, $2, $3, $4, $5, $6::uuid, $7::timestamptz)
                       ON CONFLICT (job_id, seq) DO NOTHING""",
                    upd.job_id, upd.transition_seq, upd.from_status, upd.status, upd.cause or "", upd.event_id,
                    datetime.fromisoformat(upd.at) if upd.at else datetime.now(timezone.utc))
                if upd.event_id:
                    await conn.execute(
                        """UPDATE events SET outcome = 'accepted', state = $2, applied_at = clock_timestamp()
                            WHERE event_id = $1::uuid AND applied_at IS NULL""", upd.event_id, upd.status)
            row = await conn.fetchrow(
                """UPDATE jobs
                      SET status = $2, current_step = COALESCE($3, current_step), failure_reason = $4, error = $5,
                          result = COALESCE($6::jsonb, result), decision_steps = $7, tokens_used = $8,
                          scope_violations = $9, approval_id = COALESCE($11, approval_id),
                          approval_reason = COALESCE($12, approval_reason),
                          approval_forced = approval_forced OR $13, updated_at = now()
                    WHERE job_id = $1::uuid AND status <> ALL($10::text[])
                RETURNING status""",
                upd.job_id, upd.status, upd.step, upd.failure_reason, upd.error, upd.result,
                c.decision_steps, c.tokens_used, c.scope_violations, TERMINAL_STATUS_VALUES,
                upd.approval_id, upd.approval_reason, upd.approval_forced)
        if row is None:
            log.warning("status update skipped: job missing or already terminal", extra={"job_status": upd.status})
            return False
        log.info("job status recorded", extra={"job_status": upd.status, "from_status": upd.from_status,
                                               "cause": upd.cause, "event_id": upd.event_id,
                                               "failure_reason": upd.failure_reason})
        return True

    @activity.defn(name="record_event_outcomes")
    async def record_event_outcomes(self, outcomes: list[EventOutcome]) -> None:
        """Outcome of events the workflow handled without a transition (late, superseded, duplicate).
        Idempotent: it only sets fields; a terminal job row is not touched."""
        for o in outcomes:
            await self.pool.execute(
                """UPDATE events SET outcome = $2, state = $3, reason = COALESCE($4, reason)
                    WHERE event_id = $1::uuid AND outcome NOT IN ('accepted', 'rejected')""",
                o.event_id, o.outcome, o.state, o.reason)
            log.info("event outcome recorded", extra={"event_id": o.event_id, "outcome": o.outcome,
                                                      "job_status": o.state, "reason": o.reason})
