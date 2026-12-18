"""Error classes. The class name is the Temporal `ApplicationError.type`, which the retry
policy matches against `NON_RETRYABLE_ERROR_TYPES` (see config.py).

| Class            | Retried | Raised by                      | Example                              |
|------------------|---------|--------------------------------|--------------------------------------|
| TransientError   | yes     | activities                     | LLM 503/429, timeout, lost response  |
| PermanentError   | no      | activities                     | unknown SDS, LLM 400/401, bad config |
| ScopeViolation   | no      | workflow (agent guard)         | fetch_more for an unlisted chemical  |
| BudgetExceeded   | no      | workflow (agent guard)         | too many decision steps or tokens    |
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio.exceptions import ApplicationError


class TransientError(ApplicationError):
    """Retryable. `next_retry_delay` overrides the policy's backoff for the next attempt
    (used for HTTP 429 with a Retry-After header); the attempt still counts toward the limit."""

    def __init__(self, message: str, *details: Any, next_retry_delay: timedelta | None = None) -> None:
        super().__init__(message, *details, type="TransientError", non_retryable=False,
                         next_retry_delay=next_retry_delay)


class PermanentError(ApplicationError):
    def __init__(self, message: str, *details: Any) -> None:
        super().__init__(message, *details, type="PermanentError", non_retryable=True)


class ScopeViolation(ApplicationError):
    def __init__(self, message: str, *details: Any) -> None:
        super().__init__(message, *details, type="ScopeViolation", non_retryable=True)


class BudgetExceeded(ApplicationError):
    def __init__(self, message: str, *details: Any) -> None:
        super().__init__(message, *details, type="BudgetExceeded", non_retryable=True)
