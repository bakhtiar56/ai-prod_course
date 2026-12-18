"""OpenAI-compatible chat-completions client: Groq, Cerebras, OpenAI, vLLM, Ollama, ...

Configured from env (see config.LLM_PROVIDERS): LLM_PROVIDER picks base URL, key variable and
default model; LLM_BASE_URL / LLM_API_KEY / LLM_MODEL override. LLM_REASONING_EFFORT is sent
as `reasoning_effort` for reasoning models (gpt-oss, qwen3); empty disables it.

Error mapping:
    network error / timeout / 408 / 409 / 5xx      -> TransientError (policy backoff)
    429 rate limit                                 -> TransientError, next retry after Retry-After
    429 "request too large" (exceeds the quota)    -> PermanentError (retrying cannot succeed)
    other 4xx (bad key, unknown model, bad request) -> PermanentError
    output truncated by max_completion_tokens      -> PermanentError (same budget -> same result)
    invalid decision JSON                          -> asked once more within the same attempt with a
                                                      "return only JSON" reminder; invalid again ->
                                                      PermanentError("invalid_agent_output: ...")
Token counts come from `usage` (reasoning tokens are part of completion_tokens). If `usage` is
missing they are estimated (len/4) and the result carries tokens_estimated=True.
Request: temperature 0. HTTP timeout = LLM_TIMEOUT_S - 5 s, inside the activity's start_to_close
(LLM_TIMEOUT_S); the activity heartbeats from a background task while the request is in flight.
"""

from __future__ import annotations

import re
from datetime import timedelta

import httpx
from temporalio import activity

from ..config import Settings
import time

from ..errors import PermanentError, TransientError
from ..schemas import Decision, DecideInput, DraftInput, DraftOutput
from . import Delay
from .prompts import (
    DECIDE_SYSTEM,
    DRAFT_SYSTEM,
    decide_prompt,
    draft_prompt,
    estimate_tokens,
    parse_decision,
    report_title,
    sha256,
)

MAX_RETRY_AFTER = timedelta(seconds=60)
JSON_REMINDER = ("Your previous reply was not a valid decision. Return ONLY one JSON object, no prose, no code "
                 'fence: {"action": "fetch_more" | "request_approval" | "finish", "chemical": string or null, '
                 '"rationale": string}')
# activity.logger adds job_id/step/attempt inside an activity and is a plain logger outside one (tests).
log = activity.logger
_THINK = re.compile(r"<think>.*?</think>", re.DOTALL | re.IGNORECASE)


def _retry_after(r: httpx.Response) -> timedelta | None:
    raw = r.headers.get("retry-after")
    try:
        return min(timedelta(seconds=float(raw)), MAX_RETRY_AFTER) if raw else None
    except ValueError:
        return None


class OpenAICompatibleLLM:
    def __init__(self, settings: Settings, http: httpx.AsyncClient) -> None:
        if not settings.llm_model:
            raise PermanentError("LLM_MODE=real requires LLM_MODEL")
        if not settings.llm_api_key and settings.llm_provider != "custom":
            raise PermanentError(f"LLM_MODE=real with LLM_PROVIDER={settings.llm_provider} needs its API key in .env")
        self.s = settings
        self.http = http

    @property
    def http_timeout_s(self) -> float:
        return max(5.0, self.s.llm_timeout_s - 5.0)

    async def _chat(self, system: str, user: str, max_tokens: int,
                    extra: list[dict] | None = None) -> tuple[str, int, int, bool]:
        headers = {"Content-Type": "application/json"}
        if self.s.llm_api_key:
            headers["Authorization"] = f"Bearer {self.s.llm_api_key}"
        body = {"model": self.s.llm_model, "temperature": 0, "max_completion_tokens": max_tokens,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user},
                             *(extra or [])]}
        if self.s.llm_reasoning_effort:
            body["reasoning_effort"] = self.s.llm_reasoning_effort
        t0 = time.monotonic()
        try:
            r = await self.http.post(f"{self.s.llm_base_url}/chat/completions", json=body, headers=headers,
                                     timeout=self.http_timeout_s)
        except httpx.TimeoutException as e:
            raise TransientError(f"LLM request timed out after {self.http_timeout_s}s") from e
        except httpx.TransportError as e:
            raise TransientError(f"LLM endpoint unreachable: {e!r}") from e

        if r.status_code == 429:
            if "too large" in r.text.lower():
                raise PermanentError(f"LLM request exceeds the provider quota: {r.text[:300]}")
            delay = _retry_after(r)
            raise TransientError(f"LLM rate limited (HTTP 429, retry after {delay}): {r.text[:200]}",
                                 next_retry_delay=delay)
        if r.status_code in (408, 409) or r.status_code >= 500:
            raise TransientError(f"LLM HTTP {r.status_code}: {r.text[:200]}")
        if r.status_code >= 400:
            raise PermanentError(f"LLM HTTP {r.status_code}: {r.text[:300]}")

        data = r.json()
        try:
            choice = data["choices"][0]
            text = _THINK.sub("", choice["message"].get("content") or "").strip()
        except (KeyError, IndexError, TypeError) as e:
            raise TransientError(f"LLM response has no message content: {str(data)[:200]}") from e
        if not text and choice.get("finish_reason") == "length":
            raise PermanentError(f"LLM output truncated at max_completion_tokens={max_tokens} before any answer "
                                 "(reasoning used the whole budget); raise LLM_*_MAX_TOKENS")
        usage = data.get("usage") or {}
        estimated = usage.get("prompt_tokens") is None or usage.get("completion_tokens") is None
        prompt_text = system + user + "".join(m["content"] for m in extra or [])
        tin = int(usage["prompt_tokens"]) if usage.get("prompt_tokens") is not None else estimate_tokens(prompt_text)
        tout = int(usage["completion_tokens"]) if usage.get("completion_tokens") is not None else estimate_tokens(text)
        # Logged before returning, so a call whose activity later crashes is still accounted for.
        log.info("llm response", extra={"event": "llm_response", "model": data.get("model") or self.s.llm_model,
                                        "latency_s": round(time.monotonic() - t0, 3), "tokens_in": tin,
                                        "tokens_out": tout, "tokens_estimated": estimated,
                                        "finish_reason": choice.get("finish_reason")})
        return text, tin, tout, estimated

    async def decide(self, inp: DecideInput, attempt: int, delay: Delay) -> Decision:
        """One decision. Invalid output is re-asked once (same attempt, conversation + reminder);
        a second invalid output is permanent: the same prompt at temperature 0 will not fix it."""
        user = decide_prompt(inp)
        text, tin, tout, est = await self._chat(DECIDE_SYSTEM, user, self.s.llm_decide_max_tokens)
        try:
            action, chemical, rationale = parse_decision(text)
            failures = 0
        except TransientError as first:
            log.warning("agent output parse failure", extra={"event": "agent_parse_failure", "parse_try": 1,
                                                             "error": first.message, "output": text[:300]})
            text2, tin2, tout2, est2 = await self._chat(
                DECIDE_SYSTEM, user, self.s.llm_decide_max_tokens,
                extra=[{"role": "assistant", "content": text or "(empty)"}, {"role": "user", "content": JSON_REMINDER}])
            tin, tout, est = tin + tin2, tout + tout2, est or est2
            try:
                action, chemical, rationale = parse_decision(text2)
                failures = 1
            except TransientError as second:
                log.warning("agent output parse failure", extra={"event": "agent_parse_failure", "parse_try": 2,
                                                                 "error": second.message, "output": text2[:300]})
                raise PermanentError(f"invalid_agent_output: 2 parse failures ({first.message} / "
                                     f"{second.message}); tokens spent {tin + tout}") from None
        return Decision(action=action, chemical=chemical, rationale=rationale, model=self.s.llm_model,
                        tokens_in=tin, tokens_out=tout, attempt=attempt, parse_failures=failures,
                        tokens_estimated=est)

    async def draft(self, inp: DraftInput, attempt: int, delay: Delay) -> DraftOutput:
        text, tin, tout, est = await self._chat(DRAFT_SYSTEM, draft_prompt(inp), self.s.llm_draft_max_tokens)
        title = report_title(inp)
        report = text if text.lstrip().startswith("# ") else f"# {title}\n\n{text}"  # ensure an H1 title
        return DraftOutput(title=title, report_md=report, report_sha256=sha256(report), model=self.s.llm_model,
                           tokens_in=tin, tokens_out=tout, attempt=attempt, tokens_estimated=est)
