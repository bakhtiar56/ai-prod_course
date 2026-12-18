"""LLM clients. `LLM_MODE=sim` -> deterministic simulator, `LLM_MODE=real` -> OpenAI-compatible API.

Both expose the same two calls used by the activities:
    await llm.decide(DecideInput, attempt, delay) -> Decision
    await llm.draft(DraftInput, attempt, delay)   -> DraftOutput
`delay(step, seconds)` is the activity's crash-aware sleep, used only by the simulator.
"""

from __future__ import annotations

from typing import Awaitable, Callable, Protocol

import httpx

from ..config import Settings
from ..schemas import Decision, DecideInput, DraftInput, DraftOutput

Delay = Callable[[str, float], Awaitable[None]]


class LLMClient(Protocol):
    async def decide(self, inp: DecideInput, attempt: int, delay: Delay) -> Decision: ...
    async def draft(self, inp: DraftInput, attempt: int, delay: Delay) -> DraftOutput: ...


def make_llm(settings: Settings, http: httpx.AsyncClient) -> LLMClient:
    if settings.llm_mode == "real":
        from .real import OpenAICompatibleLLM
        return OpenAICompatibleLLM(settings, http)
    if settings.llm_mode == "sim":
        from .simulated import SimulatedLLM
        return SimulatedLLM(settings)
    raise ValueError(f"LLM_MODE must be 'sim' or 'real', got {settings.llm_mode!r}")
