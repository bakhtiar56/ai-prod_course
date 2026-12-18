"""Job and event schemas.

Two layers:
  * Pydantic models: the HTTP API contract (validation, OpenAPI docs).
  * Dataclasses: Workflow/Activity inputs and outputs. They are stored in the Temporal
    event history, so they must stay small, plain and backwards compatible.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Annotated, Any

from pydantic import BaseModel, Field, StringConstraints

from .config import DEFAULT_MAX_DECISION_STEPS, DEFAULT_MAX_TOKENS

# --------------------------------------------------------------------------- states


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    WAITING_EVENT = "WAITING_EVENT"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"


TERMINAL_STATUSES = frozenset(
    {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.TIMED_OUT}
)
TERMINAL_STATUS_VALUES = [s.value for s in TERMINAL_STATUSES]


class EventType(str, Enum):
    # Accepted and recorded; the approval flow that acts on them comes in Part 2.
    APPROVAL_GRANTED = "approval.granted"
    APPROVAL_REJECTED = "approval.rejected"
    NOTE = "note"


class FailureReason(str, Enum):
    STEP_FAILED = "step_failed"            # an activity failed permanently or ran out of retries
    SCOPE_VIOLATION = "scope_violation"
    BUDGET_EXCEEDED = "budget_exceeded"


AGENT_ACTIONS = ("fetch_more", "request_approval", "finish")

# Activity (step) names. Also the `step` log field.
STEP_FETCH = "fetch_sds"
STEP_EXTRACT = "extract"
STEP_DECIDE = "agent_decide"
STEP_DRAFT = "draft_report"
STEP_PUBLISH = "publish"
LLM_STEPS = (STEP_DECIDE, STEP_DRAFT)
STEP_KIND = {STEP_FETCH: "tool", STEP_EXTRACT: "tool", STEP_DECIDE: "llm", STEP_DRAFT: "llm", STEP_PUBLISH: "publish"}

# Human-readable chemical names are accepted ("Methylene chloride", "2-Propanol"); the API stores
# them normalized (tools.names.normalize_chemical), the same normalization the store and the
# workflow scope rule use.
Chemical = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9 ,.+%()/'_-]{0,99}$")]

# --------------------------------------------------------------------------- HTTP API


class JobCreate(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.-]+$")
    chemicals: list[Chemical] = Field(min_length=1, max_length=20,
                                      description="Chemicals (SDS ids) in scope for this job")
    priority: int | None = Field(default=None, ge=0, le=9, description="0 = lowest, 9 = highest; default 5")
    deadline_s: int | None = Field(default=None, ge=10, le=7 * 24 * 3600,
                                   description="Seconds from creation until the deadline; default 3600")
    max_decision_steps: int | None = Field(default=None, ge=1, le=50,
                                           description=f"default {DEFAULT_MAX_DECISION_STEPS}")
    max_tokens: int | None = Field(default=None, ge=1, le=2_000_000, description=f"default {DEFAULT_MAX_TOKENS}")


class Job(BaseModel):
    job_id: uuid.UUID
    tenant_id: str
    status: JobStatus
    priority: int
    created_at: datetime
    deadline: datetime
    updated_at: datetime
    current_step: str | None
    chemicals: list[str]
    max_decision_steps: int
    max_tokens: int
    decision_steps: int
    tokens_used: int
    scope_violations: int
    failure_reason: str | None
    error: str | None
    result: dict[str, Any] | None
    cancel_requested_at: datetime | None


class EventIn(BaseModel):
    """External event. `event_id` is chosen by the sender and is the deduplication key."""

    event_id: uuid.UUID
    type: EventType
    payload: dict[str, Any] = Field(default_factory=dict)


class Event(EventIn):
    job_id: uuid.UUID
    received_at: datetime
    delivery_count: int
    outcome: str


class EventAck(BaseModel):
    event_id: uuid.UUID
    job_id: uuid.UUID
    duplicate: bool
    delivery_count: int
    outcome: str  # delivered | ignored_terminal_state


class CancelIn(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


# --------------------------------------------------------------------------- Workflow I/O


@dataclass
class JobInput:
    job_id: str
    tenant_id: str
    chemicals: list[str]
    priority: int
    created_at: str   # ISO-8601 UTC
    deadline: str     # ISO-8601 UTC; stored only, enforced in Part 2
    max_decision_steps: int = DEFAULT_MAX_DECISION_STEPS
    max_tokens: int = DEFAULT_MAX_TOKENS
    # start_to_close for LLM steps; None = LLM_STEP_TIMEOUT (30 s, simulator). Set by the API from
    # LLM_TIMEOUT_S when LLM_MODE=real: fixed per job, so replays use the same value.
    llm_timeout_s: float | None = None


@dataclass
class JobOutcome:
    job_id: str
    status: str
    publication_id: str | None = None


@dataclass
class ExternalEvent:
    event_id: str
    job_id: str
    type: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass
class Counters:
    decision_steps: int = 0
    tokens_used: int = 0
    scope_violations: int = 0


# --------------------------------------------------------------------------- Activity I/O
# Every step input carries job_id and seq (the workflow's step sequence number) so the
# step can be correlated in logs, `calls` and `step_results`. Every step result carries
# the attempt that produced it.


@dataclass
class FetchSdsInput:
    job_id: str
    seq: int
    chemical: str


@dataclass
class FetchSdsResult:
    chemical: str                  # normalized name as requested (the scope key)
    sds_id: str                    # canonical id in the store
    name: str                      # product name on the SDS
    source: str                    # e.g. "acetone_fisher.pdf" or "synthetic(seed=42)"
    sections: dict[str, str]       # "2", "7", "8", "10" -> text
    attempt: int = 1


@dataclass
class ExtractInput:
    job_id: str
    seq: int
    chemical: str
    sds_id: str
    name: str
    sections: dict[str, str]


@dataclass
class ChemicalHazards:
    chemical: str                  # normalized requested name (what the agent and scope rule use)
    product_name: str
    cas_number: str | None         # not in sections 2/7/8/10; kept for other sources
    signal_word: str | None
    hazard_statements: list[str]
    ppe: str | None
    incompatibilities: str | None
    sds_id: str | None = None
    hazard_classes: list[str] = field(default_factory=list)
    handling_storage: str | None = None


@dataclass
class ExtractResult:
    hazards: ChemicalHazards
    attempt: int = 1


@dataclass
class DecideInput:
    job_id: str
    seq: int
    decision_index: int            # 0-based number of this decision within the job
    requested: list[str]           # chemicals in scope (from the job request)
    hazards: list[ChemicalHazards]  # what has been extracted so far
    history: list[str]             # previous decisions, e.g. "fetch_more:acetone"
    blocked: list[str]             # chemicals whose fetch_more was refused
    decisions_remaining: int
    tokens_remaining: int


@dataclass
class Decision:
    action: str                    # one of AGENT_ACTIONS
    chemical: str | None
    rationale: str
    model: str
    tokens_in: int
    tokens_out: int
    attempt: int = 1
    parse_failures: int = 0        # invalid model outputs that were re-asked within this attempt (real LLM)
    tokens_estimated: bool = False  # True if the API returned no usage and tokens were estimated (len/4)


@dataclass
class DraftInput:
    job_id: str
    seq: int
    tenant_id: str
    chemicals: list[ChemicalHazards]


@dataclass
class DraftOutput:
    title: str
    report_md: str
    report_sha256: str
    model: str
    tokens_in: int
    tokens_out: int
    attempt: int = 1
    tokens_estimated: bool = False


@dataclass
class PublishInput:
    job_id: str
    seq: int
    tenant_id: str
    idempotency_key: str           # computed by the workflow; never depends on the attempt
    title: str
    report_md: str
    report_sha256: str


@dataclass
class PublishOutput:
    publication_id: str
    replayed: bool
    attempt: int = 1


@dataclass
class StepRecord:
    job_id: str
    seq: int
    step: str
    attempt: int
    result: dict[str, Any]
    counters: Counters


@dataclass
class StatusUpdate:
    job_id: str
    status: str
    step: str | None
    counters: Counters
    failure_reason: str | None = None
    error: str | None = None
    result: dict[str, Any] | None = None
