"""fetch_sds through the workflow: both backends, sds_not_found, normalized scope rule."""

from __future__ import annotations

from dataclasses import replace

from .conftest import registry_publications


async def test_real_backend_job_succeeds(run_job, settings, http):
    s = replace(settings, sds_mode="real")
    # "Methylene chloride" is an alias of dichloromethane (high hazard): the job must wait for approval.
    r = await run_job(s, ["Acetone", "Methylene chloride", "2-Propanol"], approve=True)

    assert r.job["status"] == "SUCCEEDED", r.job["error"]
    assert r.approval["outcome"] == "accepted"
    assert "dichloromethane" in r.job["approval_reason"]
    assert r.job["result"]["chemicals_reported"] == ["acetone", "methylene-chloride", "2-propanol"]
    fetched = [st["result_json"] for st in r.steps if st["step"] == "fetch_sds"]
    assert [(f["chemical"], f["sds_id"], f["source"]) for f in fetched] == [
        ("acetone", "acetone", "acetone_fisher.pdf"),
        ("methylene-chloride", "dichloromethane", "dichloromethane_fisher.pdf"),
        ("2-propanol", "isopropanol", "isopropanol_fisher.pdf"),
    ]
    assert all(set(f["sections"]) == {"2", "7", "8", "10"} for f in fetched)
    extracted = [st["result_json"]["hazards"] for st in r.steps if st["step"] == "extract"]
    assert all(h["signal_word"] == "Danger" and h["hazard_statements"] for h in extracted)
    assert (await registry_publications(http, r.job_id))["count"] == 1


async def test_sim_backend_job_succeeds(run_job, settings):
    r = await run_job(replace(settings, sds_mode="sim"), ["CHEM-042", "chem-043"])

    assert r.job["status"] == "SUCCEEDED", r.job["error"]
    fetched = [st["result_json"] for st in r.steps if st["step"] == "fetch_sds"]
    assert [f["sds_id"] for f in fetched] == ["chem-042", "chem-043"]
    assert all(f["source"] == "synthetic(seed=42)" for f in fetched)


async def test_sds_not_found_fails_without_retry(run_job, settings, http):
    r = await run_job(replace(settings, sds_mode="real"), ["mercury"])

    assert r.job["status"] == "FAILED"
    assert r.job["failure_reason"] == "step_failed"
    assert [c["outcome"] for c in r.calls_for("fetch_sds")] == ["permanent"]     # exactly 1 attempt
    assert r.job["error"].startswith("fetch_sds: PermanentError after 1 attempt: sds_not_found")
    assert r.calls_for("agent_decide") == [] and r.calls_for("publish") == []
    assert (await registry_publications(http, r.job_id))["count"] == 0


async def test_scope_rule_uses_the_same_normalization(run_job, settings):
    # Request says "CHEM-007"; the agent proposes " chem-007 " and "Chem 008": the first is the same
    # chemical after normalization (no violation), the second is not in the request (blocked).
    s = replace(settings, sim_decide_script=("fetch_more: chem-007 ", "fetch_more:Chem 008"))
    r = await run_job(s, ["CHEM-007"])

    assert r.job["status"] == "SUCCEEDED", r.job["error"]
    assert r.job["scope_violations"] == 1
    assert len(r.calls_for("fetch_sds")) == 1                                    # chem-008 never fetched
