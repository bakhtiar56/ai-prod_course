"""Workflow guarantees: completion, retries, error classes, agent guard, publication idempotency."""

from __future__ import annotations

from dataclasses import replace

import pytest

from sds_agent.config import RETRY_MAXIMUM_ATTEMPTS
from sds_agent.workflow import publication_key

from .conftest import registry_publications

CHEMS = ["CHEM-001", "CHEM-002", "CHEM-003"]          # sim SDS store (default SDS_MODE=sim)


async def test_happy_path_succeeds(run_job, settings, http):
    r = await run_job(settings, CHEMS)

    assert r.error is None, r.error and r.error.cause
    assert r.job["status"] == "SUCCEEDED"
    # 3 x (fetch_sds + extract) + 3 decisions (fetch, fetch, finish) + draft + publish
    assert [s["step"] for s in r.steps].count("agent_decide") == 3
    assert len(r.steps) == 3 * 2 + 3 + 2
    assert r.job["decision_steps"] == 3
    assert r.job["scope_violations"] == 0
    assert r.job["tokens_used"] > 0
    assert all(c["outcome"] == "ok" for c in r.calls)
    assert r.job["result"]["chemicals_reported"] == ["chem-001", "chem-002", "chem-003"]   # normalized
    pubs = await registry_publications(http, r.job_id)
    assert pubs["count"] == 1
    assert pubs["publications"][0]["publication_id"] == r.outcome.publication_id


async def test_transient_errors_are_retried_and_succeed(run_job, settings):
    s = replace(settings, sim_llm_fail_first_n=2, sim_fail_steps=("draft_report",))
    r = await run_job(s, CHEMS)

    assert r.job["status"] == "SUCCEEDED"
    assert [c["outcome"] for c in r.calls_for("draft_report")] == ["transient", "transient", "ok"]
    assert [c["attempt"] for c in r.calls_for("draft_report")] == [1, 2, 3]
    draft_step = next(s for s in r.steps if s["step"] == "draft_report")
    assert draft_step["attempt"] == 3


async def test_always_transient_fails_after_exactly_max_attempts(run_job, settings, http):
    s = replace(settings, sim_llm_transient_rate=1.0, sim_fail_steps=("draft_report",))
    r = await run_job(s, CHEMS)

    assert r.error is not None
    assert r.job["status"] == "FAILED"
    assert r.job["failure_reason"] == "step_failed"
    draft_calls = r.calls_for("draft_report")
    assert len(draft_calls) == RETRY_MAXIMUM_ATTEMPTS == 4
    assert all(c["outcome"] == "transient" for c in draft_calls)
    assert r.job["error"].startswith("draft_report: TransientError after 4 attempts: simulated LLM 503")
    assert r.calls_for("publish") == []
    assert (await registry_publications(http, r.job_id))["count"] == 0


async def test_permanent_error_fails_without_retry(run_job, settings):
    s = replace(settings, sim_llm_permanent_rate=1.0, sim_fail_steps=("draft_report",))
    r = await run_job(s, CHEMS)

    assert r.job["status"] == "FAILED"
    assert r.job["failure_reason"] == "step_failed"
    assert [c["outcome"] for c in r.calls_for("draft_report")] == ["permanent"]
    assert r.job["error"].startswith("draft_report: PermanentError after 1 attempt:")




async def test_scope_violation_is_blocked_and_counted(run_job, settings):
    s = replace(settings, sim_decide_script=("fetch_more:mercury",))
    r = await run_job(s, ["CHEM-010", "CHEM-011"])

    assert r.job["status"] == "SUCCEEDED"
    assert r.job["scope_violations"] == 1
    fetched = [st["result_json"]["chemical"] for st in r.steps if st["step"] == "fetch_sds"]
    assert fetched == ["chem-010", "chem-011"]                  # mercury never fetched
    assert len(r.calls_for("fetch_sds")) == 2                  # and never even attempted


async def test_two_scope_violations_fail_the_job(run_job, settings, http):
    s = replace(settings, sim_decide_script=("fetch_more:mercury", "fetch_more:sodium-cyanide"))
    r = await run_job(s, ["CHEM-010", "CHEM-011"])

    assert r.job["status"] == "FAILED"
    assert r.job["failure_reason"] == "scope_violation"
    assert r.job["scope_violations"] == 2
    assert r.job["error"].startswith("scope_violation:")
    assert len(r.calls_for("fetch_sds")) == 1                  # only the initial in-scope fetch
    assert r.calls_for("draft_report") == [] and r.calls_for("publish") == []
    assert (await registry_publications(http, r.job_id))["count"] == 0


@pytest.mark.parametrize("budget, expect", [
    ({"max_decision_steps": 2}, "max_decision_steps=2"),
    ({"max_tokens": 50}, "max_tokens=50"),
])
async def test_budget_exceeded_fails_the_job(run_job, settings, http, budget, expect):
    r = await run_job(settings, CHEMS, **budget)

    assert r.job["status"] == "FAILED"
    assert r.job["failure_reason"] == "budget_exceeded"
    assert r.job["error"].startswith("budget_exceeded:") and expect in r.job["error"]
    assert r.calls_for("publish") == []
    assert (await registry_publications(http, r.job_id))["count"] == 0


async def test_agent_requested_approval_waits_and_continues(run_job, settings):
    # Not required by policy (sim chemical, no require_approval): the agent asks on its own.
    s = replace(settings, sim_decide_script=("request_approval",))
    r = await run_job(s, ["CHEM-020"], approve=True)

    assert r.job["status"] == "SUCCEEDED"
    assert r.job["decision_steps"] == 2                        # request_approval, finish
    assert r.job["approval_reason"] == "requested by the agent" and not r.job["approval_forced"]
    assert [(t["from_status"], t["to_status"]) for t in r.transitions] == [
        (None, "QUEUED"), ("QUEUED", "RUNNING"), ("RUNNING", "WAITING_EVENT"),
        ("WAITING_EVENT", "RUNNING"), ("RUNNING", "SUCCEEDED")]


async def test_dropped_publish_ack_creates_exactly_one_publication(run_job, settings, http):
    s = replace(settings, fault_drop_ack=True, fault_drop_ack_times=1)
    r = await run_job(s, CHEMS)

    assert r.job["status"] == "SUCCEEDED"
    assert [c["outcome"] for c in r.calls_for("publish")] == ["transient", "ok"]   # 2 physical requests
    pubs = await registry_publications(http, r.job_id)
    assert pubs["count"] == 1                                                     # 1 logical publication
    assert pubs["requests_by_outcome"] == {"created": 1, "replayed": 1}
    assert pubs["publications"][0]["publication_id"] == r.outcome.publication_id
    assert r.job["result"]["publication_replayed"] is True
    assert r.job["result"]["idempotency_key"] == publication_key(r.job_id) == f"{r.job_id}:report:v1"
