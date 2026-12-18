"""Chemical-name normalization, shared by the SDS store, the API and the workflow scope rule.

Pure and deterministic (safe to call from Workflow code):
    "Acetone, HPLC Grade, 99.5+%" -> "acetone-hplc-grade-99-5"
    "  Methylene  Chloride "      -> "methylene-chloride"
    "CHEM-001"                    -> "chem-001"
"""

from __future__ import annotations

import re
import unicodedata

_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalize_chemical(name: str) -> str:
    s = unicodedata.normalize("NFKC", name or "").casefold()
    return _NON_ALNUM.sub("-", s).strip("-")


def base_name(name: str) -> str:
    """Product name without grade/concentration qualifiers: text before the first ',' or '('."""
    return re.split(r"[,(]", name, maxsplit=1)[0].strip()
