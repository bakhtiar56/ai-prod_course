"""LLM clients: the OpenAI-compatible client against a mocked endpoint, and simulator determinism."""

from __future__ import annotations

import json
from dataclasses import replace

import httpx
import pytest

from sds_agent.config import Settings
from sds_agent.errors import PermanentError, TransientError
from sds_agent.llm.real import OpenAICompatibleLLM
from sds_agent.llm.simulated import SimulatedLLM
from sds_agent.schemas import ChemicalHazards, DecideInput, DraftInput

HAZ = ChemicalHazards("acetone", "Acetone", "67-64-1", "Danger", ["H225", "H319"], "goggles", "oxidizers")
DECIDE = DecideInput(job_id="j1", seq=3, decision_index=0, requested=["acetone", "sodium-hydroxide"],
                     hazards=[HAZ], history=[], blocked=[], decisions_remaining=5, tokens_remaining=20000)


async def _nodelay(step: str, seconds: float) -> None:
    return None


def _llm(handler) -> OpenAICompatibleLLM:
    s = Settings(llm_mode="real", llm_base_url="http://llm.test/v1", llm_api_key="test-key", llm_model="m")
    return OpenAICompatibleLLM(s, httpx.AsyncClient(transport=httpx.MockTransport(handler)))


def _completion(content: str, usage: dict | None = None) -> httpx.Response:
    return httpx.Response(200, json={"choices": [{"message": {"content": content}}],
                                     "usage": usage or {"prompt_tokens": 120, "completion_tokens": 30}})


async def test_real_llm_decision_parsed_with_usage():
    seen = {}

    def handler(req: httpx.Request) -> httpx.Response:
        seen["auth"] = req.headers.get("authorization")
        seen["body"] = json.loads(req.content)
        return _completion('Sure: {"action": "fetch_more", "chemical": "Sodium-Hydroxide", "rationale": "missing"}')

    d = await _llm(handler).decide(DECIDE, 1, _nodelay)
    assert (d.action, d.chemical, d.tokens_in, d.tokens_out) == ("fetch_more", "sodium-hydroxide", 120, 30)
    assert seen["auth"] == "Bearer test-key" and seen["body"]["model"] == "m"


@pytest.mark.parametrize("status, exc", [(429, TransientError), (503, TransientError),
                                         (401, PermanentError), (400, PermanentError)])
async def test_real_llm_http_error_classes(status, exc):
    with pytest.raises(exc):
        await _llm(lambda req: httpx.Response(status, text="err")).decide(DECIDE, 1, _nodelay)


async def test_real_llm_invalid_decision_reasked_once_then_ok():
    bodies = []

    def handler(req: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(req.content))
        return _completion("I think we should fetch more" if len(bodies) == 1 else '{"action": "finish"}')

    d = await _llm(handler).decide(DECIDE, 1, _nodelay)
    assert (d.action, d.parse_failures, d.tokens_in, d.tokens_out) == ("finish", 1, 240, 60)  # both calls counted
    assert len(bodies) == 2 and "ONLY one JSON object" in bodies[1]["messages"][-1]["content"]
    assert bodies[1]["messages"][-2] == {"role": "assistant", "content": "I think we should fetch more"}
    assert bodies[0]["temperature"] == 0


@pytest.mark.parametrize("bad", ["I think we should fetch more", '{"action": "delete_everything"}'])
async def test_real_llm_invalid_decision_twice_is_permanent(bad):
    n = []
    with pytest.raises(PermanentError, match="invalid_agent_output"):
        await _llm(lambda req: n.append(1) or _completion(bad)).decide(DECIDE, 1, _nodelay)
    assert len(n) == 2


async def test_real_llm_missing_usage_is_estimated():
    resp = httpx.Response(200, json={"choices": [{"message": {"content": '{"action": "finish"}'}}]})
    d = await _llm(lambda req: resp).decide(DECIDE, 1, _nodelay)
    assert d.tokens_estimated and d.tokens_in > 0 and d.tokens_out > 0
    ok = await _llm(lambda req: _completion('{"action": "finish"}')).decide(DECIDE, 1, _nodelay)
    assert not ok.tokens_estimated


def test_real_llm_http_timeout_inside_step_timeout():
    assert Settings().llm_timeout_s == 120
    assert _llm(lambda req: _completion("")).http_timeout_s == 115


async def test_real_llm_draft():
    out = await _llm(lambda req: _completion("## Acetone\n- Danger")).draft(
        DraftInput(job_id="j1", seq=9, tenant_id="t", chemicals=[HAZ]), 1, _nodelay)
    assert out.report_md.startswith("# Chemical safety report: Acetone")
    assert out.tokens_in == 120 and len(out.report_sha256) == 64


async def test_simulator_is_deterministic():
    s = replace(Settings(), sim_llm_delay_s=0, sim_llm_transient_rate=0.5)
    results = []
    for _ in range(2):
        run = []
        for attempt in range(1, 6):
            try:
                await SimulatedLLM(s).decide(DECIDE, attempt, _nodelay)
                run.append("ok")
            except TransientError:
                run.append("transient")
        results.append(run)
    assert results[0] == results[1]


async def test_real_llm_429_uses_retry_after():
    with pytest.raises(TransientError) as ei:
        await _llm(lambda req: httpx.Response(429, headers={"retry-after": "7"}, text="rate limit")).decide(
            DECIDE, 1, _nodelay)
    assert ei.value.next_retry_delay.total_seconds() == 7


async def test_real_llm_request_too_large_is_permanent():
    with pytest.raises(PermanentError):
        await _llm(lambda req: httpx.Response(429, text="Request too large for model")).decide(DECIDE, 1, _nodelay)


async def test_real_llm_strips_think_and_sends_reasoning_effort():
    seen = {}

    def handler(req: httpx.Request) -> httpx.Response:
        seen.update(json.loads(req.content))
        return _completion('<think>maybe {"action": "finish"}</think>{"action": "fetch_more", "chemical": "acetone"}')

    d = await _llm(handler).decide(DECIDE, 1, _nodelay)
    assert (d.action, d.chemical) == ("fetch_more", "acetone")
    assert seen["reasoning_effort"] == "low" and seen["max_completion_tokens"] == 1024


async def test_real_llm_truncated_reasoning_is_permanent():
    resp = httpx.Response(200, json={"choices": [{"message": {"content": ""}, "finish_reason": "length"}]})
    with pytest.raises(PermanentError):
        await _llm(lambda req: resp).decide(DECIDE, 1, _nodelay)


def test_provider_presets(monkeypatch):
    for k in ("LLM_BASE_URL", "LLM_API_KEY", "LLM_MODEL"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("GROQ_API_KEY", "gsk_test\r")       # CRLF .env leaves a trailing \r
    monkeypatch.setenv("CEREBRAS_API_KEY", "csk_test")
    monkeypatch.setenv("LLM_PROVIDER", "groq")
    s = Settings.from_env()
    assert (s.llm_base_url, s.llm_api_key, s.llm_model) == (
        "https://api.groq.com/openai/v1", "gsk_test", "openai/gpt-oss-120b")
    monkeypatch.setenv("LLM_PROVIDER", "cerebras")
    monkeypatch.setenv("LLM_MODEL", "gpt-oss-120b")
    s = Settings.from_env()
    assert (s.llm_base_url, s.llm_api_key, s.llm_model) == ("https://api.cerebras.ai/v1", "csk_test", "gpt-oss-120b")
