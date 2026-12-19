"""Deterministic LLM simulator.

Behaviour depends only on (SIM_SEED, job_id, step, seq, attempt), so a failure scenario
replays identically. Knobs (see config.Settings):
    sim_llm_delay_s          latency (x U[0.8, 1.2])
    sim_llm_fail_first_n     attempts 1..N fail with TransientError
    sim_llm_transient_rate   probability of TransientError per attempt
    sim_llm_permanent_rate   probability of PermanentError per attempt
    sim_fail_steps           which LLM steps the error knobs apply to
    sim_decide_script        forced decisions by decision index, e.g. "fetch_more:mercury"
Default decision policy: fetch the next requested chemical not yet extracted; then, if approval is
required by policy and not yet requested, request_approval; then finish.
"""

from __future__ import annotations

import json
import random

from ..config import Settings
from ..errors import PermanentError, TransientError
from ..schemas import STEP_DECIDE, STEP_DRAFT, Decision, DecideInput, DraftInput, DraftOutput
from . import Delay
from .prompts import decide_prompt, draft_prompt, estimate_tokens, report_title, sha256

MODEL = "sim-llm-v1"


class SimulatedLLM:
    def __init__(self, settings: Settings) -> None:
        self.s = settings

    def _rng(self, job_id: str, step: str, seq: int, attempt: int) -> random.Random:
        return random.Random(f"{self.s.sim_seed}:{job_id}:{step}:{seq}:{attempt}")

    def _maybe_fail(self, step: str, rng: random.Random, attempt: int) -> None:
        if step not in self.s.sim_fail_steps:
            return
        if attempt <= self.s.sim_llm_fail_first_n:
            raise TransientError(f"simulated LLM 503 Service Unavailable (forced on attempt {attempt})")
        r = rng.random()
        if r < self.s.sim_llm_permanent_rate:
            raise PermanentError("simulated LLM 400 Bad Request (permanent)")
        if r < self.s.sim_llm_permanent_rate + self.s.sim_llm_transient_rate:
            raise TransientError("simulated LLM 503 Service Unavailable")

    async def decide(self, inp: DecideInput, attempt: int, delay: Delay) -> Decision:
        rng = self._rng(inp.job_id, STEP_DECIDE, inp.seq, attempt)
        prompt = decide_prompt(inp)
        await delay(STEP_DECIDE, self.s.sim_llm_delay_s * rng.uniform(0.8, 1.2))
        self._maybe_fail(STEP_DECIDE, rng, attempt)

        if inp.decision_index < len(self.s.sim_decide_script):
            action, _, chem = self.s.sim_decide_script[inp.decision_index].partition(":")
            chemical = chem or None
            rationale = "scripted decision (SIM_DECIDE_SCRIPT)"
        else:
            extracted = {h.chemical for h in inp.hazards}
            missing = [c for c in inp.requested if c not in extracted]
            if missing:
                action, chemical = "fetch_more", missing[0]
                rationale = f"{len(missing)} requested chemical(s) not yet extracted"
            elif inp.approval_required and not inp.approval_requested:
                action, chemical, rationale = "request_approval", None, "approval required before publishing"
            else:
                action, chemical = "finish", None
                rationale = "0 requested chemical(s) not yet extracted"
        completion = json.dumps({"action": action, "chemical": chemical, "rationale": rationale})
        return Decision(action=action, chemical=chemical, rationale=rationale, model=MODEL,
                        tokens_in=estimate_tokens(prompt), tokens_out=estimate_tokens(completion), attempt=attempt)

    async def draft(self, inp: DraftInput, attempt: int, delay: Delay) -> DraftOutput:
        rng = self._rng(inp.job_id, STEP_DRAFT, inp.seq, attempt)
        prompt = draft_prompt(inp)
        await delay(STEP_DRAFT, self.s.sim_llm_delay_s * rng.uniform(0.8, 1.2))
        self._maybe_fail(STEP_DRAFT, rng, attempt)

        title = report_title(inp)
        worst = "Danger" if any(h.signal_word == "Danger" for h in inp.chemicals) else "Warning"
        lines = [f"# {title}", "", f"Tenant: {inp.tenant_id}  ", f"Job: {inp.job_id}", "",
                 f"Overall signal word: **{worst}**", ""]
        for h in inp.chemicals:
            lines += [
                f"## {h.product_name} (CAS {h.cas_number or 'n/a'})",
                f"- Signal word: {h.signal_word or 'none'}",
                f"- Hazard statements: {', '.join(h.hazard_statements) or 'none'}",
                f"- Required PPE: {h.ppe or 'not specified'}",
                f"- Keep away from: {h.incompatibilities or 'not specified'}",
                "",
            ]
        report = "\n".join(lines)
        return DraftOutput(title=title, report_md=report, report_sha256=sha256(report), model=MODEL,
                           tokens_in=estimate_tokens(prompt), tokens_out=estimate_tokens(report), attempt=attempt)
