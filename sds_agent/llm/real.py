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
    malformed decision JSON                        -> TransientError (asking again may work)
Token counts come from `usage` (reasoning tokens are part of completion_tokens).
"""

from __future__ import annotations

import re
from datetime import timedelta

import httpx

from ..config import Settings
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

    async def _chat(self, system: str, user: str, max_tokens: int) -> tuple[str, int, int]:
        headers = {"Content-Type": "application/json"}
        if self.s.llm_api_key:
            headers["Authorization"] = f"Bearer {self.s.llm_api_key}"
        body = {"model": self.s.llm_model, "temperature": 0, "max_completion_tokens": max_tokens,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]}
        if self.s.llm_reasoning_effort:
            body["reasoning_effort"] = self.s.llm_reasoning_effort
        try:
            r = await self.http.post(f"{self.s.llm_base_url}/chat/completions", json=body, headers=headers,
                                     timeout=self.s.llm_timeout_s)
        except httpx.TimeoutException as e:
            raise TransientError(f"LLM request timed out after {self.s.llm_timeout_s}s") from e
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
        tin = int(usage.get("prompt_tokens") or estimate_tokens(system + user))
        tout = int(usage.get("completion_tokens") or estimate_tokens(text))
        return text, tin, tout

    async def decide(self, inp: DecideInput, attempt: int, delay: Delay) -> Decision:
        text, tin, tout = await self._chat(DECIDE_SYSTEM, decide_prompt(inp), self.s.llm_decide_max_tokens)
        action, chemical, rationale = parse_decision(text)
        return Decision(action=action, chemical=chemical, rationale=rationale, model=self.s.llm_model,
                        tokens_in=tin, tokens_out=tout, attempt=attempt)

    async def draft(self, inp: DraftInput, attempt: int, delay: Delay) -> DraftOutput:
        text, tin, tout = await self._chat(DRAFT_SYSTEM, draft_prompt(inp), self.s.llm_draft_max_tokens)
        title = report_title(inp)
        report = text if text.lstrip().startswith("# ") else f"# {title}\n\n{text}"  # ensure an H1 title
        return DraftOutput(title=title, report_md=report, report_sha256=sha256(report), model=self.s.llm_model,
                           tokens_in=tin, tokens_out=tout, attempt=attempt)
