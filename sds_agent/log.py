"""Structured JSON logs, one object per line on stdout.

Every record carries the same correlation keys (null when not applicable):
    service, job_id, tenant_id, step, attempt, event_id
Inside Temporal code they are filled automatically:
    * activity.logger -> job_id = workflow_id, step = activity type, attempt = activity attempt
    * workflow.logger -> job_id = workflow_id (step is passed explicitly)
Explicit `extra={...}` values always win.

    jq 'select(.job_id=="<id>")'    # whole trace of one job across API, worker, workflow
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone

CORRELATION_KEYS = ("job_id", "tenant_id", "step", "attempt", "event_id")

_STD_ATTRS = set(vars(logging.LogRecord("", 0, "", 0, "", None, None))) | {"message", "asctime", "taskName"}
_TEMPORAL_ATTRS = {"temporal_activity", "temporal_workflow", "activity_info", "workflow_info", "color_message"}


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, r: logging.LogRecord) -> str:
        out: dict = {
            "ts": datetime.fromtimestamp(r.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": r.levelname,
            "service": self.service,
            "logger": r.name,
            "msg": r.getMessage(),
        }
        ctx: dict = {k: None for k in CORRELATION_KEYS}

        ta = getattr(r, "temporal_activity", None)
        if isinstance(ta, dict):
            ctx.update(job_id=ta.get("workflow_id"), step=ta.get("activity_type"), attempt=ta.get("attempt"))
        tw = getattr(r, "temporal_workflow", None)
        if isinstance(tw, dict):
            ctx["job_id"] = tw.get("workflow_id")
            out["run_id"] = tw.get("run_id")

        for k, v in vars(r).items():
            if k in _STD_ATTRS or k in _TEMPORAL_ATTRS:
                continue
            if k in ctx:
                if v is not None:
                    ctx[k] = v
            else:
                out[k] = v
        out.update(ctx)
        if r.exc_info:
            out["exc"] = self.formatException(r.exc_info)
        return json.dumps(out, default=str)


def setup_logging(service: str, level: int = logging.INFO) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    logging.basicConfig(level=level, handlers=[handler], force=True)
    # Info is emitted as structured fields, not appended to the message text.
    from temporalio import activity, workflow

    activity.logger.activity_info_on_message = False
    workflow.logger.workflow_info_on_message = False
    for noisy in ("httpx", "httpcore", "temporalio.bridge"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
