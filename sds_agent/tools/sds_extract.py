"""Deterministic extraction of hazard data from SDS sections 2, 7, 8, 10 (US OSHA / Fisher layout).

Section 2  Classification ... Label Elements / Signal Word <w> / Hazard Statements <lines> /
           Precautionary Statements ... / Hazards not otherwise classified (HNOC) <lines>
Section 7  Handling ... Storage ... (sometimes "Incompatible Materials." inline)
Section 8  ... Personal Protective Equipment / Eye/face Protection / Skin and body protection /
           Respiratory Protection / Hygiene Measures
Section 10 ... Incompatible Materials <list> / Hazardous Decomposition Products ...
GHS H-codes (H225, EUH066), when present, are also collected.
"""

from __future__ import annotations

import re

_WS = re.compile(r"\s+")
_HCODE = re.compile(r"\b(?:EUH|H)\d{3}\b")


def _flat(text: str, limit: int = 600) -> str | None:
    t = _WS.sub(" ", text).strip()
    return (t[: limit - 1] + "…" if len(t) > limit else t) or None


def _between(text: str, start: str, ends: list[str]) -> str | None:
    m = re.search(start, text, re.IGNORECASE)
    if not m:
        return None
    rest = text[m.end():]
    cut = len(rest)
    for e in ends:
        n = re.search(e, rest, re.IGNORECASE)
        if n:
            cut = min(cut, n.start())
    return rest[:cut]


def _lines(block: str | None) -> list[str]:
    if not block:
        return []
    out = []
    for ln in block.splitlines():
        ln = ln.strip(" .\t")
        if ln and ln.lower() not in ("no information available", "none", "none identified", "none known"):
            out.append(ln)
    return out


def signal_word(s2: str) -> str | None:
    m = re.search(r"Signal\s+Word\s*[:\n ]\s*(Danger|Warning)", s2, re.IGNORECASE)
    return m.group(1).capitalize() if m else None


def hazard_statements(s2: str) -> list[str]:
    stmts = _lines(_between(s2, r"Hazard\s+Statements", [r"Precautionary\s+Statements", r"Hazards\s+not\s+otherwise"]))
    hnoc = _lines(_between(s2, r"Hazards\s+not\s+otherwise\s+classified\s*\(HNOC\)",
                           [r"Hazards\s+classified\s+under", r"Other\s+hazards", r"\Z"]))
    stmts += [f"(not otherwise classified) {h}" for h in hnoc]
    codes = sorted(set(_HCODE.findall(s2)))
    return list(dict.fromkeys(codes + stmts))


def hazard_classes(s2: str) -> list[str]:
    block = _between(s2, r"Classification", [r"Label\s+Elements"])
    return [ln for ln in _lines(block) if "considered hazardous" not in ln.lower() and "category" in ln.lower()]


def ppe(s8: str) -> str | None:
    block = _between(s8, r"Personal\s+Protective\s+Equipment", [r"Hygiene\s+Measures", r"Environmental\s+exposure"])
    return _flat(block) if block else None


def incompatibilities(s10: str, s7: str) -> str | None:
    for text in (s10, s7):
        # Only the labelled "Incompatible Materials" entry; "Incompatible products" also occurs
        # inside "Conditions to Avoid" and is not a list of materials.
        block = _between(text, r"Incompatible\s+Materials\.?",
                         [r"Hazardous\s+Decomposition", r"Hazardous\s+Polymerization", r"Hazardous\s+Reactions",
                          r"\n[A-Z][a-z]+ [A-Z][a-z]+ "])
        if block and block.strip(" .\n"):
            return _flat(block.strip(" .\n"), 300)
    return None


def handling_storage(s7: str) -> str | None:
    return _flat(s7, 600) if s7 else None
