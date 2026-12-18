"""SDS store: the data layer behind the `fetch_sds` tool.

    get_sds(chemical) -> {"chemical": <canonical id>, "name": <display name>, "source": <origin>,
                          "sections": {"2": str, "7": str, "8": str, "10": str}}

Backends (env SDS_MODE, default sim):
  * real: data/sds_real/chunks.jsonl (real Fisher SDS chunks), loaded once per process and
    grouped by chemical. Only sections 2 (hazards), 7 (handling/storage), 8 (exposure/PPE)
    and 10 (stability/reactivity) are returned; multi-chunk sections are joined in page order.
    No embeddings, no vector search: lookup by normalized name and aliases.
  * sim: deterministic synthetic SDS for CHEM-001..CHEM-500, generated from name + SIM_SEED,
    in the same layout as the real Fisher documents so one extractor serves both.
Unknown chemical -> PermanentError("sds_not_found: ...") (never retried).

Name resolution (real): each chemical has a canonical id taken from its PDF file name
(isopropanol_fisher.pdf -> "isopropanol") and aliases: the normalized product name
("2-propanol", "acetone-hplc-grade-99-5") and its base name before ',' or '('
("acetone", "methylene-chloride"). An alias claimed by two chemicals is dropped.

CLI:  python -m sds_agent.tools.sds_store [--mode real|sim]   (make list-chemicals)
"""

from __future__ import annotations

import argparse
import functools
import json
import logging
import random
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from ..errors import PermanentError
from .names import base_name, normalize_chemical

log = logging.getLogger("sds_agent.sds_store")

SECTIONS = ("2", "7", "8", "10")
DEFAULT_REAL_PATH = Path(__file__).resolve().parents[2] / "data" / "sds_real" / "chunks.jsonl"
_VENDOR_SUFFIXES = {"fisher", "sigma", "aldrich", "merck", "vwr", "thermo"}


class SdsStore(Protocol):
    mode: str

    def get_sds(self, chemical: str) -> dict: ...

    def list_chemicals(self) -> list[dict]: ...


def _not_found(chemical: str, mode: str) -> PermanentError:
    return PermanentError(f"sds_not_found: no SDS for {chemical!r} in the {mode} store")


# =========================================================================== real backend


@dataclass
class _RealDoc:
    sds_id: str
    name: str
    doc: str
    sections: dict[str, str]
    chunk_ids: list[str]
    aliases: set[str] = field(default_factory=set)


class RealSdsStore:
    mode = "real"

    def __init__(self, path: Path | str = DEFAULT_REAL_PATH) -> None:
        self.path = Path(path)
        if not self.path.is_file():
            raise FileNotFoundError(f"SDS_MODE=real but {self.path} does not exist")
        self.skipped_lines: list[int] = []
        self._docs: dict[str, _RealDoc] = {}
        self._alias: dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        groups: dict[str, list[dict]] = {}
        for lineno, line in enumerate(self.path.read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                key = normalize_chemical(row["chemical"])
                int(row["section"]), row["text"], row["doc"]
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                self.skipped_lines.append(lineno)
                continue
            groups.setdefault(key, []).append(row)
        if self.skipped_lines:
            log.warning("sds store: skipped malformed lines", extra={
                "path": str(self.path), "skipped_lines": self.skipped_lines[:20], "skipped": len(self.skipped_lines)})

        claims: dict[str, set[str]] = {}
        for key, rows in groups.items():
            docs = sorted({r["doc"] for r in rows})
            if len(docs) > 1:
                log.warning("sds store: several documents for one chemical; using the first",
                            extra={"chemical": key, "docs": docs})
                rows = [r for r in rows if r["doc"] == docs[0]]
            sds_id = _doc_id(docs[0])
            rows.sort(key=lambda r: (int(r["section"]), int(r.get("page") or 0), r.get("id", "")))
            sections = {s: "\n".join(r["text"].strip() for r in rows if str(int(r["section"])) == s) for s in SECTIONS}
            name = rows[0]["chemical"]
            d = _RealDoc(sds_id=sds_id, name=name, doc=docs[0], sections=sections,
                         chunk_ids=[r.get("id", "") for r in rows if str(int(r["section"])) in SECTIONS])
            d.aliases = {a for a in (sds_id, key, normalize_chemical(base_name(name))) if a}
            if sds_id in self._docs:
                log.warning("sds store: duplicate canonical id; keeping the first", extra={"chemical": sds_id})
                continue
            self._docs[sds_id] = d
            for a in d.aliases:
                claims.setdefault(a, set()).add(sds_id)
        for alias, owners in claims.items():
            if len(owners) == 1:
                self._alias[alias] = next(iter(owners))
            else:
                log.warning("sds store: ambiguous alias dropped", extra={"alias": alias, "owners": sorted(owners)})
        log.info("sds store loaded", extra={"mode": self.mode, "path": str(self.path),
                                            "chemicals": len(self._docs), "aliases": len(self._alias)})

    def resolve(self, chemical: str) -> str | None:
        return self._alias.get(normalize_chemical(chemical))

    def get_sds(self, chemical: str) -> dict:
        sds_id = self.resolve(chemical)
        if sds_id is None:
            raise _not_found(chemical, self.mode)
        d = self._docs[sds_id]
        return {"chemical": d.sds_id, "name": d.name, "source": d.doc, "sections": dict(d.sections)}

    def list_chemicals(self) -> list[dict]:
        return [{"chemical": d.sds_id, "name": d.name, "source": d.doc,
                 "aliases": sorted(d.aliases - {d.sds_id}),
                 "sections": [s for s in SECTIONS if d.sections[s]], "chunks": len(d.chunk_ids)}
                for d in sorted(self._docs.values(), key=lambda d: d.sds_id)]


def _doc_id(doc: str) -> str:
    """'isopropanol_fisher.pdf' -> 'isopropanol'; 'acetic_acid_fisher.pdf' -> 'acetic-acid'."""
    parts = Path(doc).stem.split("_")
    if len(parts) > 1 and parts[-1].lower() in _VENDOR_SUFFIXES:
        parts = parts[:-1]
    return normalize_chemical("-".join(parts))


# =========================================================================== sim backend

# (classification line, hazard statement, signal word)
_HAZARD_CLASSES = [
    ("Flammable liquids Category 2", "Highly flammable liquid and vapor", "Danger"),
    ("Flammable liquids Category 3", "Flammable liquid and vapor", "Warning"),
    ("Skin Corrosion/Irritation Category 1 B", "Causes severe skin burns and eye damage", "Danger"),
    ("Skin Corrosion/Irritation Category 2", "Causes skin irritation", "Warning"),
    ("Serious Eye Damage/Eye Irritation Category 2", "Causes serious eye irritation", "Warning"),
    ("Acute oral toxicity Category 3", "Toxic if swallowed", "Danger"),
    ("Acute Inhalation Toxicity - Vapors Category 4", "Harmful if inhaled", "Warning"),
    ("Carcinogenicity Category 2", "Suspected of causing cancer", "Warning"),
    ("Specific target organ toxicity (single exposure) Category 3", "May cause respiratory irritation", "Warning"),
    ("Oxidizing liquids Category 2", "May intensify fire; oxidizer", "Danger"),
    ("Corrosive to metals Category 1", "May be corrosive to metals", "Warning"),
]
_EYE = ["Wear chemical safety goggles.", "Wear tightly fitting safety goggles and a face shield.",
        "Wear safety glasses with side-shields."]
_GLOVES = ["nitrile", "neoprene", "butyl rubber", "Viton", "PVC"]
_RESP = ["Not required under normal use with adequate ventilation.",
         "Use a NIOSH-approved respirator with organic vapor cartridges if exposure limits are exceeded.",
         "Use a NIOSH-approved respirator with acid gas cartridges if exposure limits are exceeded."]
_INCOMPATIBLE = ["Strong oxidizing agents", "Strong acids", "Strong bases", "Reducing agents", "Alkali metals",
                 "Amines", "Peroxides", "Metals", "Halogens", "Water"]
_STORAGE = ["Flammables area.", "Corrosives area.", "Store in a cool, dry, well-ventilated place.",
            "Keep refrigerated.", "Store locked up."]

SIM_COUNT = 500


class SimSdsStore:
    """Deterministic synthetic SDS: same (seed, name) -> same document."""

    mode = "sim"

    def __init__(self, seed: int = 42, count: int = SIM_COUNT) -> None:
        self.seed = seed
        self.count = count

    def resolve(self, chemical: str) -> str | None:
        m = re.fullmatch(r"chem-0*(\d{1,4})", normalize_chemical(chemical))
        if not m or not (1 <= int(m.group(1)) <= self.count):
            return None
        return f"chem-{int(m.group(1)):03d}"

    def get_sds(self, chemical: str) -> dict:
        sds_id = self.resolve(chemical)
        if sds_id is None:
            raise _not_found(chemical, self.mode)
        return {"chemical": sds_id, "name": sds_id.upper(), "source": f"synthetic(seed={self.seed})",
                "sections": _synthetic_sections(random.Random(f"{self.seed}:{sds_id}"))}

    def list_chemicals(self) -> list[dict]:
        return [{"chemical": f"chem-{i:03d}", "name": f"CHEM-{i:03d}", "source": f"synthetic(seed={self.seed})",
                 "aliases": [], "sections": list(SECTIONS), "chunks": 0} for i in range(1, self.count + 1)]


def _synthetic_sections(rng: random.Random) -> dict[str, str]:
    classes = rng.sample(_HAZARD_CLASSES, k=rng.randint(1, 3))
    signal = "Danger" if any(c[2] == "Danger" for c in classes) else "Warning"
    incompatible = rng.sample(_INCOMPATIBLE, k=rng.randint(2, 4))
    gloves = rng.choice(_GLOVES)
    s2 = "\n".join(["Classification", "This chemical is considered hazardous (synthetic test document)",
                    *[c[0] for c in classes], "Label Elements", "Signal Word", signal, "Hazard Statements",
                    *[c[1] for c in classes], "Precautionary Statements", "Prevention",
                    "Wear protective gloves/protective clothing/eye protection/face protection"])
    s7 = (f"Handling Wear personal protective equipment. Ensure adequate ventilation.\n"
          f"Storage. {rng.choice(_STORAGE)} Keep containers tightly closed. "
          f"Incompatible Materials. {'. '.join(incompatible)}.")
    s8 = "\n".join(["Engineering Measures Ensure adequate ventilation. Eyewash stations and safety showers nearby.",
                    "Personal Protective Equipment", f"Eye/face Protection {rng.choice(_EYE)}",
                    f"Skin and body protection Wear {gloves} gloves and protective clothing.",
                    f"Respiratory Protection {rng.choice(_RESP)}",
                    "Hygiene Measures Handle in accordance with good industrial hygiene and safety practice."])
    s10 = "\n".join(["Reactive Hazard None known, based on information available",
                     "Stability Stable under normal conditions.",
                     "Conditions to Avoid Incompatible products. Excess heat.",
                     f"Incompatible Materials {', '.join(incompatible)}",
                     "Hazardous Decomposition Products Carbon monoxide (CO), Carbon dioxide (CO2)"])
    return {"2": s2, "7": s7, "8": s8, "10": s10}


# =========================================================================== factory


@functools.lru_cache(maxsize=8)
def _real_store(path: str) -> RealSdsStore:
    return RealSdsStore(path)  # loaded once per process and path


def make_store(mode: str, *, real_path: Path | str = DEFAULT_REAL_PATH, seed: int = 42) -> SdsStore:
    if mode == "real":
        return _real_store(str(Path(real_path).resolve()))
    if mode == "sim":
        return SimSdsStore(seed=seed)
    raise ValueError(f"SDS_MODE must be 'real' or 'sim', got {mode!r}")


def get_sds(chemical: str) -> dict:
    """Module-level convenience using SDS_MODE / SDS_REAL_PATH / SIM_SEED from the environment."""
    from ..config import settings
    return make_store(settings.sds_mode, real_path=settings.sds_real_path, seed=settings.sim_seed).get_sds(chemical)


def _main() -> None:
    from ..config import settings
    p = argparse.ArgumentParser(description="List chemicals available in the SDS store")
    p.add_argument("--mode", default="real", choices=["real", "sim"])
    p.add_argument("--path", default=settings.sds_real_path)
    a = p.parse_args()
    store = make_store(a.mode, real_path=a.path, seed=settings.sim_seed)
    rows = store.list_chemicals()
    if a.mode == "sim":
        print(f"sim store: {rows[0]['name']} .. {rows[-1]['name']} ({len(rows)} chemicals, seed={settings.sim_seed})")
        return
    print(f"real store: {a.path}  ({len(rows)} chemicals"
          + (f", skipped malformed lines {store.skipped_lines}" if store.skipped_lines else "") + ")\n")
    print(f"{'chemical (use this)':22} {'product name':30} {'chunks':>6}  sections  aliases")
    for r in rows:
        print(f"{r['chemical']:22} {r['name'][:30]:30} {r['chunks']:>6}  {','.join(r['sections']):9} "
              f"{', '.join(r['aliases'])}")


if __name__ == "__main__":
    _main()
