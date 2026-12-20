"""Configuration.

Two kinds of settings:
  * Code constants (retry policy, timeouts, budget defaults). They are used by Workflow code,
    so they are fixed in code, not read from the environment: every worker must replay
    history with the same values. They are documented in the README.
  * Runtime settings from environment variables (`Settings.from_env()`); see .env.example.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

# --------------------------------------------------------------------------- retry policy
RETRY_INITIAL_INTERVAL = timedelta(seconds=1)
RETRY_BACKOFF_COEFFICIENT = 2.0
RETRY_MAXIMUM_INTERVAL = timedelta(seconds=10)
RETRY_MAXIMUM_ATTEMPTS = 4          # total attempts, including the first
# Error types that are never retried (matched against ApplicationError.type).
NON_RETRYABLE_ERROR_TYPES = ["PermanentError", "ScopeViolation", "BudgetExceeded"]

# --------------------------------------------------------------------------- timeouts
LLM_STEP_TIMEOUT = timedelta(seconds=30)     # start_to_close for agent_decide, draft_report
TOOL_STEP_TIMEOUT = timedelta(seconds=15)    # start_to_close for fetch_sds, extract, publish
BOOKKEEPING_TIMEOUT = timedelta(seconds=10)  # start_to_close for record_step, set_status
HEARTBEAT_INTERVAL_S = 1.0                   # every step activity heartbeats this often...
HEARTBEAT_TIMEOUT = timedelta(seconds=5)     # ...so a dead worker is detected after ~5 s
# The SDK sends heartbeats to the server at most every min(0.8 x heartbeat_timeout, this); a
# cancellation request reaches a running activity with the next heartbeat response, so 1 s here
# bounds "cancel requested -> activity stops" at ~1-2 s.
HEARTBEAT_THROTTLE = timedelta(seconds=1)
# After cancelling an in-flight step the workflow waits at most this long for the activity to
# acknowledge (WAIT_CANCELLATION_COMPLETED), then moves on; a later result is discarded.
CANCEL_DRAIN_TIMEOUT = timedelta(seconds=10)

# --------------------------------------------------------------------------- deadlines (Part 2)
# deadline = created_at + ttl. Counts queue time, running time and time spent WAITING_EVENT.
DEFAULT_TTL_S = 3600                         # POST /jobs `deadline_s` default (10 s .. 7 days)
# Backstop: workflow execution timeout = (deadline - start) + this margin. The workflow's own
# deadline timer normally ends the job first (TIMED_OUT); the execution timeout only fires if
# the workflow is stuck, e.g. no worker at all.
EXECUTION_TIMEOUT_MARGIN = timedelta(seconds=60)

# --------------------------------------------------------------------------- approval policy (Part 2)
# The WORKFLOW (not the agent) requires reviewer approval before publish if any requested chemical
# is listed here (normalized names) or the job has require_approval=true. The list holds the
# chemicals of the real SDS store whose section 2 classifies them as carcinogenic.
HIGH_HAZARD_CHEMICALS: dict[str, str] = {
    "formaldehyde": "Carcinogenicity Category 1A",
    "acrylamide": "Carcinogenicity Category 1B",
    "dichloromethane": "Carcinogenicity Category 1B",
    "chloroform": "Carcinogenicity Category 2",
}

# --------------------------------------------------------------------------- scheduling (Part 3)
# Simulated step duration per job class (SIM mode only): every slot-holding step of a job of this
# class takes this long x U[0.8, 1.2] (seeded). Jobs without a class use the SIM_* delays.
JOB_CLASS_STEP_S: dict[str, float] = {"short": 1.0, "long": 10.0}
SCHED_POLICIES = ("fifo", "fair")

# --------------------------------------------------------------------------- job budgets (defaults)
DEFAULT_MAX_DECISION_STEPS = 5      # agent_decide calls per job
DEFAULT_MAX_TOKENS = 20_000         # tokens_in + tokens_out over all LLM calls of a job
MAX_SCOPE_VIOLATIONS = 2            # blocked out-of-scope actions before the job fails

DEFAULT_SDS_REAL_PATH = str(Path(__file__).resolve().parent.parent / "data" / "sds_real" / "chunks.jsonl")

# Version of the published report format; part of the publication idempotency key.
REPORT_VERSION = 1


# OpenAI-compatible LLM providers: name -> (base URL, API-key env var, default model).
# LLM_BASE_URL / LLM_API_KEY / LLM_MODEL override the preset; LLM_PROVIDER=custom uses only those.
LLM_PROVIDERS = {
    "groq": ("https://api.groq.com/openai/v1", "GROQ_API_KEY", "openai/gpt-oss-120b"),
    "cerebras": ("https://api.cerebras.ai/v1", "CEREBRAS_API_KEY", "qwen-3.8-27b"),
}


def _env(name: str, default: str) -> str:
    # strip(): .env files saved with CRLF line endings leave a trailing '\r' in values.
    return os.environ.get(name, default).strip()


def _flag(name: str, default: bool = False) -> bool:
    return _env(name, "1" if default else "0").strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Settings:
    database_url: str = "postgresql://harness:harness@localhost:55432/harness"
    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"
    task_queue: str = "sds-report"
    registry_url: str = "http://localhost:8001"
    api_url: str = "http://localhost:8000"

    default_priority: int = 5
    default_deadline_s: int = DEFAULT_TTL_S

    # LLM: "sim" (deterministic simulator) or "real" (OpenAI-compatible endpoint)
    llm_mode: str = "sim"
    llm_provider: str = "groq"
    llm_base_url: str = LLM_PROVIDERS["groq"][0]
    llm_api_key: str = ""
    llm_model: str = LLM_PROVIDERS["groq"][2]
    llm_timeout_s: float = 120.0          # real mode: start_to_close of LLM steps (HTTP timeout 5 s less)
    llm_reasoning_effort: str = "low"     # sent as `reasoning_effort` if non-empty (gpt-oss, qwen)
    llm_decide_max_tokens: int = 1024     # max_completion_tokens; includes reasoning tokens
    llm_draft_max_tokens: int = 3000

    # SDS data layer: "sim" (synthetic CHEM-001..CHEM-500) or "real" (data/sds_real/chunks.jsonl)
    sds_mode: str = "sim"
    sds_real_path: str = DEFAULT_SDS_REAL_PATH

    # Simulators: same seed + job + step + attempt -> same behaviour
    sim_seed: int = 42
    sim_llm_delay_s: float = 2.0
    sim_llm_transient_rate: float = 0.0
    sim_llm_permanent_rate: float = 0.0
    sim_llm_fail_first_n: int = 0          # first N attempts of each LLM call fail with TransientError
    sim_fail_steps: tuple[str, ...] = ("agent_decide", "draft_report")  # where the LLM error knobs apply
    sim_decide_script: tuple[str, ...] = ()  # forced decisions, e.g. ("fetch_more:mercury", "finish")
    sim_tool_delay_s: float = 0.2
    sim_tool_transient_rate: float = 0.0
    # Test hook (Part 2 race experiment): this step's activity, after doing its work, waits until a row
    # for (job_id, step) appears in `step_releases`, so the experiment can "fire" its completion.
    sim_hold_step: str = ""

    # Worker: how long the server holds a workflow task on this worker's sticky queue before giving it to
    # any worker. If the worker died, every workflow task of its in-flight jobs waits this long once.
    worker_sticky_timeout_s: float = 10.0   # Temporal Python SDK default

    # Scheduler (Part 3). Slots are per worker pool (task queue); caps are enforced under one
    # Postgres advisory lock per pool by both grant paths (inline in request_slot, and the scheduler).
    sched_policy: str = "fair"              # fifo | fair
    global_max_active_steps: int = 4        # granted slots in the pool
    tenant_max_active_steps: int = 2        # granted slots per tenant in the pool
    tenant_weights: str = ""                # fair policy: "A=2,B=1" (missing tenants: 1)
    sched_interval_s: float = 0.05          # scheduler loop period
    sched_aging_s: float = 30.0             # fair: effective_priority = priority + age / AGING_S
    slot_lease_ttl_s: float = 30.0          # > max retry backoff (10 s) + heartbeat timeout (5 s)
    worker_max_concurrent_activities: int = 100   # must be >= global cap: the scheduler is the limit
    # Admission control (per pool): POST /jobs -> 429 + Retry-After when the pool already has this many
    # non-terminal jobs (or the tenant has TENANT_MAX_ACCEPTED). Every decision -> `admissions`.
    max_accepted_jobs: int = 200
    tenant_max_accepted: int = 100
    admission_retry_after_s: int = 5

    # Fault injection (activity side)
    fault_drop_ack: bool = False           # publish succeeds, then the response is "lost"
    fault_drop_ack_times: int = 1          # ... for the first N attempts only
    # Crash injection (worker): os._exit(1), once per job (marker in Postgres)
    crash_after_step: str = ""
    crash_during_step: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()

        def lst(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
            raw = os.environ.get(name)
            if raw is None:
                return default
            return tuple(x.strip() for x in raw.split(",") if x.strip())

        provider = _env("LLM_PROVIDER", d.llm_provider).lower()
        if provider == "custom":
            preset = (d.llm_base_url, "", d.llm_model)
        elif provider in LLM_PROVIDERS:
            preset = LLM_PROVIDERS[provider]
        else:
            raise ValueError(f"LLM_PROVIDER must be one of {sorted(LLM_PROVIDERS)} or 'custom', got {provider!r}")

        return cls(
            database_url=_env("DATABASE_URL", d.database_url),
            temporal_address=_env("TEMPORAL_ADDRESS", d.temporal_address),
            temporal_namespace=_env("TEMPORAL_NAMESPACE", d.temporal_namespace),
            task_queue=_env("TASK_QUEUE", d.task_queue),
            registry_url=_env("REGISTRY_URL", d.registry_url),
            api_url=_env("API_URL", d.api_url),
            default_priority=int(_env("DEFAULT_PRIORITY", str(d.default_priority))),
            default_deadline_s=int(_env("DEFAULT_DEADLINE_S", str(d.default_deadline_s))),
            llm_mode=_env("LLM_MODE", d.llm_mode).lower(),
            llm_provider=provider,
            llm_base_url=_env("LLM_BASE_URL", preset[0]).rstrip("/"),
            llm_api_key=_env("LLM_API_KEY", "") or (_env(preset[1], "") if preset[1] else ""),
            llm_model=_env("LLM_MODEL", preset[2]),
            llm_timeout_s=float(_env("LLM_TIMEOUT_S", str(d.llm_timeout_s))),
            llm_reasoning_effort=_env("LLM_REASONING_EFFORT", d.llm_reasoning_effort),
            llm_decide_max_tokens=int(_env("LLM_DECIDE_MAX_TOKENS", str(d.llm_decide_max_tokens))),
            llm_draft_max_tokens=int(_env("LLM_DRAFT_MAX_TOKENS", str(d.llm_draft_max_tokens))),
            sds_mode=_env("SDS_MODE", d.sds_mode).lower(),
            sds_real_path=_env("SDS_REAL_PATH", d.sds_real_path),
            sim_seed=int(_env("SIM_SEED", str(d.sim_seed))),
            sim_llm_delay_s=float(_env("SIM_LLM_DELAY_S", str(d.sim_llm_delay_s))),
            sim_llm_transient_rate=float(_env("SIM_LLM_TRANSIENT_RATE", str(d.sim_llm_transient_rate))),
            sim_llm_permanent_rate=float(_env("SIM_LLM_PERMANENT_RATE", str(d.sim_llm_permanent_rate))),
            sim_llm_fail_first_n=int(_env("SIM_LLM_FAIL_FIRST_N", str(d.sim_llm_fail_first_n))),
            sim_fail_steps=lst("SIM_FAIL_STEPS", d.sim_fail_steps),
            sim_decide_script=lst("SIM_DECIDE_SCRIPT", d.sim_decide_script),
            sim_tool_delay_s=float(_env("SIM_TOOL_DELAY_S", str(d.sim_tool_delay_s))),
            sim_tool_transient_rate=float(_env("SIM_TOOL_TRANSIENT_RATE", str(d.sim_tool_transient_rate))),
            sim_hold_step=_env("SIM_HOLD_STEP", ""),
            worker_sticky_timeout_s=float(_env("WORKER_STICKY_TIMEOUT_S", str(d.worker_sticky_timeout_s))),
            sched_policy=_env("SCHED_POLICY", d.sched_policy).lower(),
            global_max_active_steps=int(_env("GLOBAL_MAX_ACTIVE_STEPS", str(d.global_max_active_steps))),
            tenant_max_active_steps=int(_env("TENANT_MAX_ACTIVE_STEPS", str(d.tenant_max_active_steps))),
            tenant_weights=_env("TENANT_WEIGHTS", d.tenant_weights),
            sched_interval_s=float(_env("SCHED_INTERVAL_S", str(d.sched_interval_s))),
            sched_aging_s=float(_env("SCHED_AGING_S", str(d.sched_aging_s))),
            slot_lease_ttl_s=float(_env("SLOT_LEASE_TTL_S", str(d.slot_lease_ttl_s))),
            worker_max_concurrent_activities=int(_env("WORKER_MAX_CONCURRENT_ACTIVITIES",
                                                      str(d.worker_max_concurrent_activities))),
            max_accepted_jobs=int(_env("MAX_ACCEPTED_JOBS", str(d.max_accepted_jobs))),
            tenant_max_accepted=int(_env("TENANT_MAX_ACCEPTED", str(d.tenant_max_accepted))),
            admission_retry_after_s=int(_env("ADMISSION_RETRY_AFTER_S", str(d.admission_retry_after_s))),
            fault_drop_ack=_flag("FAULT_DROP_ACK"),
            fault_drop_ack_times=int(_env("FAULT_DROP_ACK_TIMES", str(d.fault_drop_ack_times))),
            crash_after_step=_env("CRASH_AFTER_STEP", "").strip(),
            crash_during_step=_env("CRASH_DURING_STEP", "").strip(),
        )


settings = Settings.from_env()


def parse_weights(raw: str) -> dict[str, float]:
    """TENANT_WEIGHTS "A=2,B=1" -> {"A": 2.0, "B": 1.0}; tenants not listed weigh 1."""
    out: dict[str, float] = {}
    for part in (raw or "").split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            w = float(v)
            if w <= 0:
                raise ValueError(f"TENANT_WEIGHTS: weight of {k.strip()!r} must be > 0")
            out[k.strip()] = w
    return out
