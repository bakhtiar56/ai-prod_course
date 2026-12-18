"""End-to-end demo: one job through fetch_sds -> extract -> draft -> publish.

Requires `make up`, `make worker` and `make api` to be running. It checks:
  1. POST /jobs creates a job (201).
  2. The same Idempotency-Key returns the same job (200, Idempotent-Replayed: true).
  3. An external event delivered twice is recorded once (delivery_count = 2).
  4. The job reaches SUCCEEDED.
  5. The registry holds exactly one publication for the job.
Exits non-zero if any check fails.
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid

import httpx

API = os.environ.get("API_URL", "http://localhost:8000")
REGISTRY = os.environ.get("REGISTRY_URL", "http://localhost:8001")
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}

failures: list[str] = []


def check(ok: bool, label: str) -> None:
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    if not ok:
        failures.append(label)


def main() -> int:
    http = httpx.Client(timeout=10)
    key = f"demo-{uuid.uuid4()}"
    # Must exist in the worker's SDS store: CHEM-xxx for SDS_MODE=sim (default), real names for SDS_MODE=real,
    # e.g. DEMO_CHEMICALS="acetone,Methylene chloride,2-Propanol" make demo   (see make list-chemicals)
    chemicals = [c.strip() for c in os.environ.get("DEMO_CHEMICALS", "CHEM-001,CHEM-002,CHEM-003").split(",")]
    body = {"tenant_id": "acme-labs", "chemicals": chemicals,
            "priority": 5, "deadline_s": 600}

    print(f"1) POST /jobs  Idempotency-Key: {key}")
    r1 = http.post(f"{API}/jobs", json=body, headers={"Idempotency-Key": key})
    print(f"   -> {r1.status_code} {r1.text[:300]}")
    check(r1.status_code == 201, "first create returns 201")
    job_id = r1.json()["job_id"]

    print("2) POST /jobs again with the same key")
    r2 = http.post(f"{API}/jobs", json=body, headers={"Idempotency-Key": key})
    check(r2.status_code == 200 and r2.json()["job_id"] == job_id, "replay returns 200 and the same job_id")
    check(r2.headers.get("Idempotent-Replayed") == "true", "Idempotent-Replayed: true header")

    print("3) POST /jobs/{id}/events twice with the same event_id")
    ev = {"event_id": str(uuid.uuid4()), "type": "note", "payload": {"text": "reviewer looked at it"}}
    e1 = http.post(f"{API}/jobs/{job_id}/events", json=ev)
    e2 = http.post(f"{API}/jobs/{job_id}/events", json=ev)
    print(f"   -> {e1.status_code} {e1.text}\n   -> {e2.status_code} {e2.text}")
    check(e1.status_code == 202 and not e1.json()["duplicate"], "first delivery accepted")
    check(e2.status_code == 200 and e2.json()["duplicate"] and e2.json()["delivery_count"] == 2,
          "second delivery flagged duplicate")

    print("4) Poll GET /jobs/{id} until terminal")
    t0, last = time.monotonic(), None
    while time.monotonic() - t0 < 60:
        job = http.get(f"{API}/jobs/{job_id}").json()
        state = (job["status"], job["current_step"])
        if state != last:
            print(f"   t+{time.monotonic() - t0:5.1f}s  status={job['status']:<9} step={job['current_step']}")
            last = state
        if job["status"] in TERMINAL:
            break
        time.sleep(0.3)
    # The DB status is written by the workflow's last activity, just before the execution closes.
    for _ in range(20):
        if job["temporal"].get("execution_status") != "RUNNING":
            break
        time.sleep(0.25)
        job = http.get(f"{API}/jobs/{job_id}").json()
    check(job["status"] == "SUCCEEDED", f"job SUCCEEDED (got {job['status']}, error={job['error']})")
    check(job["temporal"].get("execution_status") == "COMPLETED", "Temporal execution COMPLETED")
    check(len(job["events"]) == 1, "exactly one event row stored for the job")

    print("5) Registry: publications for this job")
    pubs = http.get(f"{REGISTRY}/publications", params={"job_id": job_id}).json()
    print(f"   -> count={pubs['count']} requests_by_outcome={pubs['requests_by_outcome']}")
    check(pubs["count"] == 1, "exactly one publication in the registry")
    if job.get("result"):
        check(pubs["publications"][0]["publication_id"] == job["result"]["publication_id"],
              "job result points at that publication")

    print("\nFinal job record:")
    print(json.dumps({k: job[k] for k in ("job_id", "tenant_id", "status", "priority", "created_at",
                                          "deadline", "current_step", "result", "error")}, indent=2))
    print(f"\nTemporal UI: http://localhost:8080/namespaces/default/workflows/{job_id}")
    print(f"\n{'ALL CHECKS PASSED' if not failures else f'{len(failures)} CHECK(S) FAILED'}")
    return 1 if failures else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except httpx.ConnectError as e:
        print(f"Cannot reach the API/registry ({e}). Are `make up`, `make worker` and `make api` running?")
        sys.exit(2)
