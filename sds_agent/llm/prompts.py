"""Prompts and output parsing shared by the real and simulated LLM clients."""

from __future__ import annotations

import hashlib
import json
import re

from ..errors import TransientError
from ..schemas import AGENT_ACTIONS, ChemicalHazards, DecideInput, DraftInput

DECIDE_SYSTEM = (
    "You are the planning step of a chemical-safety report agent. Choose exactly one next action. "
    "Reply with ONLY a JSON object: "
    '{"action": "fetch_more" | "request_approval" | "finish", "chemical": string or null, "rationale": string}. '
    "Use fetch_more to fetch the SDS of a chemical you still need; you may only fetch chemicals from the "
    "requested list. Use finish when every requested chemical has been extracted. "
    "Use request_approval if reviewer approval is required by policy and not yet requested, or if a human "
    "should review the report before it is published (the workflow enforces the policy either way)."
)

DRAFT_SYSTEM = (
    "You write concise chemical safety reports in Markdown for laboratory staff. Use only the "
    "provided extracted SDS data; do not invent hazard codes. Include, per chemical: signal word, "
    "hazard statements, required PPE and incompatible materials, then a short combined storage note."
)


def _hazard_line(h: ChemicalHazards) -> str:
    return (f"- {h.chemical}: {h.product_name}, CAS {h.cas_number}, signal word {h.signal_word}, "
            f"hazards {', '.join(h.hazard_statements)}, PPE: {h.ppe}, incompatible: {h.incompatibilities}")


def decide_prompt(inp: DecideInput) -> str:
    extracted = [h.chemical for h in inp.hazards]
    return "\n".join([
        f"Requested chemicals (scope): {json.dumps(inp.requested)}",
        f"Already extracted: {json.dumps(extracted)}",
        f"Still missing: {json.dumps([c for c in inp.requested if c not in extracted])}",
        f"Previous decisions: {json.dumps(inp.history)}",
        f"Refused (out of scope): {json.dumps(inp.blocked)}",
        f"Budget left: {inp.decisions_remaining} decisions, {inp.tokens_remaining} tokens",
        # Only for jobs where approval matters, so Part 1 prompts (and their token counts) are unchanged.
        *([f"Reviewer approval required by policy: {'yes' if inp.approval_required else 'no'}; "
           f"already requested: {'yes' if inp.approval_requested else 'no'}"]
          if inp.approval_required or inp.approval_requested else []),
        "Extracted data:",
        *[_hazard_line(h) for h in inp.hazards],
    ])


def draft_prompt(inp: DraftInput) -> str:
    return "Write the safety report for these chemicals:\n" + "\n".join(_hazard_line(h) for h in inp.chemicals)


def report_title(inp: DraftInput) -> str:
    return "Chemical safety report: " + ", ".join(h.product_name for h in inp.chemicals)


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)


def parse_decision(text: str) -> tuple[str, str | None, str]:
    """Parse the model's JSON decision. Malformed output is a TransientError: asking again may work.
    The action vocabulary is validated here; the SCOPE (which chemicals) is enforced by the workflow."""
    m = re.search(r"\{.*\}", text, re.DOTALL)
    if not m:
        raise TransientError(f"LLM decision is not JSON: {text[:200]!r}")
    try:
        obj = json.loads(m.group(0))
    except json.JSONDecodeError as e:
        raise TransientError(f"LLM decision is not valid JSON: {e}") from e
    action = obj.get("action")
    if action not in AGENT_ACTIONS:
        raise TransientError(f"LLM returned unknown action {action!r}")
    chemical = obj.get("chemical")
    if action == "fetch_more" and not isinstance(chemical, str):
        raise TransientError("LLM chose fetch_more without a chemical")
    return action, (chemical.strip().lower() if isinstance(chemical, str) else None), str(obj.get("rationale", ""))
