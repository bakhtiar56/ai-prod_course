"""SDS data layer: real and sim backends, name normalization, sds_not_found, extraction."""

from __future__ import annotations

import json

import pytest

from sds_agent.errors import PermanentError
from sds_agent.tools import sds_extract as X
from sds_agent.tools.names import normalize_chemical
from sds_agent.tools.sds_store import SECTIONS, RealSdsStore, SimSdsStore, make_store


@pytest.fixture(scope="module")
def real() -> RealSdsStore:
    return make_store("real")


def test_normalization():
    assert normalize_chemical("Acetone, HPLC Grade, 99.5+%") == "acetone-hplc-grade-99-5"
    assert normalize_chemical("  Methylene  CHLORIDE ") == "methylene-chloride"
    assert normalize_chemical("CHEM-001") == "chem-001"
    assert normalize_chemical("2-Propanol") == "2-propanol"


# ----------------------------------------------------------------------------- real backend


def test_real_backend_returns_only_sections_2_7_8_10(real):
    sds = real.get_sds("acetone")
    assert sds["chemical"] == "acetone" and sds["source"] == "acetone_fisher.pdf"
    assert sds["name"] == "Acetone, HPLC Grade, 99.5+%"
    assert set(sds["sections"]) == set(SECTIONS) == {"2", "7", "8", "10"}
    # section 2 spans two chunks (pages 1 and 2), joined in page order
    s2 = sds["sections"]["2"]
    assert s2.index("Highly flammable liquid and vapor") < s2.index("May cause drowsiness or dizziness")
    assert "Transport" not in "".join(sds["sections"].values())          # section 14 excluded


@pytest.mark.parametrize("name", ["acetone", "ACETONE", "Acetone, HPLC Grade, 99.5+%", "acetone-hplc-grade-99-5"])
def test_real_backend_name_variants_resolve(real, name):
    assert real.get_sds(name)["chemical"] == "acetone"


@pytest.mark.parametrize("name, canonical", [("2-Propanol", "isopropanol"), ("isopropanol", "isopropanol"),
                                             ("Methylene chloride", "dichloromethane"),
                                             ("Hexanes", "hexane"), ("Chloroform, ACS", "chloroform")])
def test_real_backend_aliases(real, name, canonical):
    assert real.get_sds(name)["chemical"] == canonical


def test_real_backend_loads_all_15_chemicals_cleanly(real):
    assert len(real.list_chemicals()) == 15
    assert real.skipped_lines == []           # malformed-line handling: test_real_backend_tolerates_malformed_lines


def test_real_backend_tolerates_malformed_lines(tmp_path):
    p = tmp_path / "chunks.jsonl"
    good = {"id": "x_fisher_s02_p01", "doc": "x_fisher.pdf", "chemical": "Xylene", "section": 2,
            "section_title": "Hazard(s) identification", "page": 1, "text": "Signal Word\nWarning"}
    p.write_text("not json\n" + json.dumps(good) + "\n\n{\"doc\": \"missing fields\"}\n", encoding="utf-8")
    store = RealSdsStore(p)
    assert store.skipped_lines == [1, 4]
    assert store.get_sds("xylene")["sections"]["2"] == "Signal Word\nWarning"
    assert store.get_sds("xylene")["sections"]["8"] == ""


def test_extractor_on_every_real_document(real):
    for row in real.list_chemicals():
        s = real.get_sds(row["chemical"])["sections"]
        assert X.signal_word(s["2"]) in ("Danger", "Warning"), row["chemical"]
        assert X.hazard_statements(s["2"]), row["chemical"]
        assert X.ppe(s["8"]), row["chemical"]
        inc = X.incompatibilities(s["10"], s["7"])
        assert inc and not inc.lower().startswith(("excess heat", "keep away")), (row["chemical"], inc)


# ----------------------------------------------------------------------------- sim backend


def test_sim_backend_is_deterministic():
    a, b, c = SimSdsStore(seed=42), SimSdsStore(seed=42), SimSdsStore(seed=7)
    assert a.get_sds("CHEM-001") == b.get_sds("chem-001") == a.get_sds("CHEM-1")
    assert a.get_sds("CHEM-001")["sections"] != c.get_sds("CHEM-001")["sections"]
    assert a.get_sds("CHEM-001")["sections"] != a.get_sds("CHEM-002")["sections"]
    sds = a.get_sds("CHEM-500")
    assert sds["chemical"] == "chem-500" and set(sds["sections"]) == set(SECTIONS)
    s = sds["sections"]
    assert X.signal_word(s["2"]) in ("Danger", "Warning") and X.hazard_statements(s["2"])
    assert X.ppe(s["8"]) and X.incompatibilities(s["10"], s["7"])


# ----------------------------------------------------------------------------- not found


@pytest.mark.parametrize("mode, name", [("real", "mercury"), ("real", "chem-001"), ("sim", "CHEM-501"),
                                        ("sim", "CHEM-000"), ("sim", "acetone")])
def test_unknown_chemical_is_permanent_sds_not_found(real, mode, name):
    store = real if mode == "real" else SimSdsStore()
    with pytest.raises(PermanentError) as ei:
        store.get_sds(name)
    assert ei.value.message.startswith("sds_not_found")
    assert ei.value.non_retryable
