"""Live demo (about 5 minutes): python scripts/demo/demo.py setup | crash | approval | late | stop

The demo runs its own API (port 8400), worker and scheduler on a private task queue, as background processes
that outlive each script. Their logs and state go to .demo/ (gitignored); nothing under results/ is touched.

  setup     check Postgres, Temporal, the Temporal UI and the registry; start (or reuse) the demo's API,
            worker and scheduler; print the URLs to open
  crash     one simulated job; a worker with CRASH_DURING_STEP=draft_report and an 8 s LLM delay dies in the
            middle of the draft and is restarted automatically; the job still publishes exactly once
  approval  a formaldehyde job where the agent says "finish": the workflow forces an approval wait; the same
            approve event is sent twice and the second reply is a duplicate; one publication
  late      a new approve for the finished job of `approval`: 409 late, state unchanged
  stop      stop the demo's processes

The worker uses the real SDS store and the simulated LLM, scripted to answer "finish" at its first decision.
Each step pauses for Enter; DEMO_NO_PAUSE=1 runs straight through.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402

DEMO = ROOT / ".demo"
STATE = DEMO / "state.json"
API_PORT = int(os.environ.get("DEMO_API_PORT", "8400"))
API = f"http://127.0.0.1:{API_PORT}"
REGISTRY = os.environ.get("REGISTRY_URL", "http://localhost:8001")
TEMPORAL_UI = "http://localhost:8080"
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}
PAUSE = os.environ.get("DEMO_NO_PAUSE", "0") != "1"

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if os.name == "nt":
    os.system("")          # turn on ANSI colours in a plain Windows console
C = {"b": "\033[1m", "dim": "\033[2m", "g": "\033[32m", "r": "\033[31m", "y": "\033[33m", "c": "\033[36m",
     "m": "\033[35m", "0": "\033[0m"}
STATUS_COLOUR = {"SUCCEEDED": "g", "FAILED": "r", "CANCELLED": "r", "TIMED_OUT": "r", "WAITING_EVENT": "m",
                 "RUNNING": "c", "QUEUED": "y"}


def col(text: str, c: str) -> str:
    return f"{C[c]}{text}{C['0']}"


def st(s: str | None) -> str:
    return col(f"{s or '?':13}", STATUS_COLOUR.get(s or "", "0"))


def title(text: str) -> None:
    print(f"\n{C['b']}{C['c']}== {text}{C['0']}")


def ok(text: str) -> None:
    print(f"  {col('✔', 'g')} {text}")


def bad(text: str) -> None:
    print(f"  {col('✘', 'r')} {text}")


def info(text: str) -> None:
    print(f"  {text}")


def pause(next_step: str) -> None:
    if PAUSE:
        input(col(f"\n  ⏎  Enter: {next_step} ", "dim"))
    else:
        print(col(f"\n  -> {next_step}", "dim"))


def wf_url(job_id: str) -> str:
    return f"{TEMPORAL_UI}/namespaces/default/workflows/{job_id}"


# =========================================================================== processes


def load_state() -> dict:
    return json.loads(STATE.read_text()) if STATE.is_file() else {}


def save_state(s: dict) -> None:
    DEMO.mkdir(exist_ok=True)
    STATE.write_text(json.dumps(s, indent=2))


def alive(pid: int | None) -> bool:
    if not pid:
        return False
    if os.name == "nt":       # os.kill(pid, 0) would terminate the process on Windows
        import ctypes
        h = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)   # PROCESS_QUERY_LIMITED_INFORMATION
        if not h:
            return False
        code = ctypes.c_ulong()
        ctypes.windll.kernel32.GetExitCodeProcess(h, ctypes.byref(code))
        ctypes.windll.kernel32.CloseHandle(h)
        return code.value == 259                                       # STILL_ACTIVE
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def kill(pid: int | None) -> None:
    """Kill a process and its children (the uv venv python.exe on Windows is a launcher with a child)."""
    if not alive(pid):
        return
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True)
    else:
        try:
            os.killpg(pid, signal.SIGKILL)
        except OSError:
            pass


def child_env(task_queue: str, **extra: str) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("CRASH_", "FAULT_", "SIM_", "LLM_MODE", "SDS_MODE", "TASK_QUEUE", "API_URL"))}
    env.update(LLM_MODE="sim", SDS_MODE="real", TASK_QUEUE=task_queue, API_URL=API, PYTHONUNBUFFERED="1",
               SIM_SEED="42", SIM_LLM_DELAY_S="1.0", SIM_TOOL_DELAY_S="0.2", SIM_DECIDE_SCRIPT="finish")
    env.update(extra)
    return env


def spawn(name: str, module: str, env: dict[str, str], detached: bool = True) -> subprocess.Popen:
    """Start `python -m module` with its log in .demo/<name>.log. Detached processes outlive this script."""
    DEMO.mkdir(exist_ok=True)
    log = open(DEMO / f"{name}.log", "w", encoding="utf-8")
    kw: dict = {}
    if os.name == "nt":
        kw["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | (subprocess.DETACHED_PROCESS if detached else 0)
    else:
        kw["start_new_session"] = True
    return subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL, **kw)


def log_has(name: str, msg: str) -> bool:
    p = DEMO / f"{name}.log"
    return p.is_file() and f'"msg": "{msg}"' in p.read_text(encoding="utf-8", errors="replace")


async def wait_ready(name: str, proc_pid: int, msg: str, timeout: float = 60) -> float:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if log_has(name, msg):
            return time.monotonic() - t0
        if not alive(proc_pid):
            raise RuntimeError(f"{name} exited during start-up; see .demo/{name}.log")
        await asyncio.sleep(0.2)
    raise RuntimeError(f"{name} not ready after {timeout:.0f} s; see .demo/{name}.log")


async def start_worker(state: dict, **extra: str) -> float:
    p = spawn("worker", "sds_agent.worker", child_env(state["task_queue"], **extra))
    state["pids"]["worker"] = p.pid
    save_state(state)
    return await wait_ready("worker", p.pid, "worker_ready")


# =========================================================================== HTTP helpers


async def get_job(http: httpx.AsyncClient, jid: str) -> dict:
    return (await http.get(f"{API}/jobs/{jid}")).json()


async def publications(http: httpx.AsyncClient, jid: str) -> int:
    return (await http.get(f"{REGISTRY}/publications", params={"job_id": jid})).json()["count"]


async def create_job(http: httpx.AsyncClient, chemicals: list[str], tenant: str) -> str:
    r = await http.post(f"{API}/jobs", json={"tenant_id": tenant, "chemicals": chemicals, "deadline_s": 600},
                        headers={"Idempotency-Key": f"demo-{uuid.uuid4()}"})
    r.raise_for_status()
    return r.json()["job_id"]


def calls_line(job: dict) -> str:
    parts = [f"{c['kind']}:{c['outcome']}×{c['n']}" for c in job.get("calls", [])]
    return " ".join(parts) or "–"


async def require_stack() -> dict:
    s = load_state()
    names = ("api", "worker", "scheduler")
    if not s or not all(alive(s["pids"].get(n)) for n in names):
        bad("the demo stack is not running: run scripts/demo/demo_setup.sh first")
        sys.exit(2)
    return s


# =========================================================================== demo steps


async def setup() -> int:
    title("Demo setup: check the infrastructure, start the demo's API, worker and scheduler")
    good = True
    async with httpx.AsyncClient(timeout=5) as http:
        for label, url in (("Temporal UI", TEMPORAL_UI), ("mock registry", f"{REGISTRY}/healthz")):
            try:
                (await http.get(url)).raise_for_status()
                ok(f"{label:14} {url}")
            except httpx.HTTPError as e:
                bad(f"{label:14} {url}  ({type(e).__name__}: run `make up`)")
                good = False
        try:
            from temporalio.client import Client
            from sds_agent import db
            await asyncio.wait_for(Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")), 10)
            ok("Temporal       localhost:7233")
            pool = await db.create_pool()
            await pool.close()
            ok("Postgres       harness DB")
        except Exception as e:  # noqa: BLE001
            bad(f"Temporal/Postgres not reachable ({type(e).__name__}): run `make up`")
            good = False
        if not good:
            return 1

        s = load_state()
        names = ("api", "scheduler", "worker")
        if s and all(alive(s["pids"].get(n)) for n in names):
            info(col("demo processes already running: reusing them", "dim"))
        else:
            for n in names:
                kill((s.get("pids") or {}).get(n))
            try:
                if (await http.get(f"{API}/healthz")).status_code == 200:
                    bad(f"something else already serves {API}; stop it or set DEMO_API_PORT")
                    return 1
            except httpx.HTTPError:
                pass
            s = {"task_queue": f"demo-live-{uuid.uuid4().hex[:6]}", "pids": {}}
            env = child_env(s["task_queue"])
            api = spawn("api", "sds_agent.api", env)
            sch = spawn("scheduler", "sds_agent.scheduler", env)
            s["pids"].update(api=api.pid, scheduler=sch.pid)
            save_state(s)
            info(col("starting API, scheduler and worker (about 10 s) ...", "dim"))
            await asyncio.gather(wait_ready("scheduler", sch.pid, "scheduler_ready"), start_worker(s))
            t0 = time.monotonic()
            while time.monotonic() - t0 < 60:
                try:
                    if (await http.get(f"{API}/healthz")).status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                if not alive(api.pid):
                    bad("API exited during start-up; see .demo/api.log")
                    return 1
                await asyncio.sleep(0.3)
        (await http.get(f"{API}/healthz")).raise_for_status()
        ok(f"API            {API}  (pid {s['pids']['api']})")
        ok(f"worker         ready  (pid {s['pids']['worker']}, task queue {s['task_queue']})")
        ok(f"scheduler      ready  (pid {s['pids']['scheduler']})")
    title("Open these")
    info(f"Temporal UI     {col(TEMPORAL_UI + '/namespaces/default/workflows', 'c')}")
    info(f"API docs        {col(API + '/docs', 'c')}")
    info(f"Registry        {col(REGISTRY + '/publications', 'c')}")
    info(col("logs and state: .demo/   stop: scripts/demo/demo_stop.sh", "dim"))
    return 0


async def crash() -> int:
    s = await require_stack()
    title("Demo 1: the worker dies during the LLM call, and the job still finishes")
    info("A worker with CRASH_DURING_STEP=draft_report and an 8 s simulated LLM delay replaces the normal one.")
    info("It exits halfway through draft_report; this script restarts a normal worker at once.")
    pause("swap in the crashing worker and create the job")
    kill(s["pids"]["worker"])
    w = spawn("worker_crash", "sds_agent.worker",
              child_env(s["task_queue"], CRASH_DURING_STEP="draft_report", SIM_LLM_DELAY_S="8"), detached=False)
    s["pids"]["worker"] = w.pid
    save_state(s)
    try:
        await wait_ready("worker_crash", w.pid, "worker_ready")
        return await _crash_run(s, w)
    finally:     # never leave the crash-injecting worker behind: later demos must run on a normal worker
        if w.poll() is None:
            kill(w.pid)
        if not alive(s["pids"].get("worker")) or s["pids"]["worker"] == w.pid:
            await start_worker(s)


async def _crash_run(s: dict, w: subprocess.Popen) -> int:
    async with httpx.AsyncClient(timeout=15) as http:
        jid = await create_job(http, ["ethanol"], "demo-crash")
        ok(f"job {col(jid, 'b')} created (ethanol)")
        t0 = time.monotonic()
        crashed_at = restarted_at = None
        restart: asyncio.Task | None = None
        job: dict = {}
        while time.monotonic() - t0 < 85:
            job = await get_job(http, jid)
            if crashed_at is None and w.poll() is not None:
                crashed_at = time.monotonic()
                print(col(f"  t+{crashed_at - t0:4.0f}s  💥 worker died during draft_report: restarting it", "r"))
                restart = asyncio.create_task(start_worker(s))
            if restart and restart.done() and restarted_at is None:
                restarted_at = time.monotonic()
                print(col(f"  t+{restarted_at - t0:4.0f}s  ↻ new worker ready (pid {s['pids']['worker']}); Temporal hands it the job after the "
                          "dead worker's sticky queue times out (~10 s)", "g"))
            worker = ("down" if crashed_at and not restarted_at else "new" if restarted_at else "up")
            print(f"  t+{time.monotonic() - t0:4.0f}s  {st(job['status'])} last done {job.get('current_step') or '–':13}"
                  f" worker {worker:4}  calls {calls_line(job)}")
            if job["status"] in TERMINAL:
                break
            await asyncio.sleep(1)
        if restart and not restart.done():
            await restart
        pubs = await publications(http, jid)
    title("Result")
    (ok if job["status"] == "SUCCEEDED" else bad)(f"status {job['status']}")
    info("completed steps before the crash were not run again; only the interrupted draft_report was retried")
    (ok if pubs == 1 else bad)(f"registry publications for this job: {col(str(pubs), 'b')} (must be 1)")
    info(f"Temporal workflow: {col(wf_url(jid), 'c')}")
    return 0 if job["status"] == "SUCCEEDED" and pubs == 1 else 1


async def approval() -> int:
    s = await require_stack()
    title("Demo 2: a high-hazard job must wait for approval, even if the agent says finish")
    info("Formaldehyde is a carcinogen. The (simulated) agent answers `finish` at once; the workflow overrides it.")
    pause("create the formaldehyde job")
    async with httpx.AsyncClient(timeout=15) as http:
        jid = await create_job(http, ["formaldehyde"], "demo-approval")
        ok(f"job {col(jid, 'b')} created (formaldehyde, require_approval=false)")
        t0 = time.monotonic()
        while True:
            job = await get_job(http, jid)
            print(f"  t+{time.monotonic() - t0:4.0f}s  {st(job['status'])} last done {job.get('current_step') or '–'}")
            if job["status"] == "WAITING_EVENT" and job["approval_id"] or job["status"] in TERMINAL:
                break
            if time.monotonic() - t0 > 40:
                bad("the job did not reach WAITING_EVENT")
                return 1
            await asyncio.sleep(1)
        wait = next((t for t in job["transitions"] if t["to_status"] == "WAITING_EVENT"), {})
        (ok if wait.get("cause") == "approval_forced" else bad)(
            f"WAITING_EVENT, cause {col(str(wait.get('cause')), 'm')}: {job['approval_reason']}")
        info(f"approval_id  {col(job['approval_id'], 'b')}")
        info(f"publications so far: {await publications(http, jid)}")
        eid = str(uuid.uuid4())
        pause(f"send approve with event_id {eid[:8]}… twice")
        body = {"event_id": eid, "type": "approve", "payload": {"approval_id": job["approval_id"]}}
        for n in (1, 2):
            r = await http.post(f"{API}/jobs/{jid}/events", json=body)
            a = r.json()
            dup = col(f"duplicate:{str(a.get('duplicate')).lower()}", "y" if a.get("duplicate") else "g")
            print(f"  send #{n}: HTTP {r.status_code}  outcome {col(str(a.get('outcome')), 'g')}  {dup}"
                  f"  delivery_count {a.get('delivery_count')}")
        while job["status"] not in TERMINAL and time.monotonic() - t0 < 80:
            await asyncio.sleep(0.5)
            job = await get_job(http, jid)
        pubs = await publications(http, jid)
        approvals = sum(1 for t in job["transitions"] if t["from_status"] == "WAITING_EVENT" and t["to_status"] == "RUNNING")
    title("Result")
    (ok if job["status"] == "SUCCEEDED" else bad)(f"status {job['status']}")
    (ok if approvals == 1 else bad)(f"WAITING_EVENT → RUNNING transitions: {approvals} (the duplicate changed nothing)")
    (ok if pubs == 1 else bad)(f"registry publications: {col(str(pubs), 'b')} (must be 1)")
    info(f"Temporal workflow: {col(wf_url(jid), 'c')}")
    s["approval_job"] = {"job_id": jid, "approval_id": job["approval_id"]}
    save_state(s)
    return 0 if job["status"] == "SUCCEEDED" and pubs == 1 and approvals == 1 else 1


async def late() -> int:
    s = await require_stack()
    j = s.get("approval_job")
    if not j:
        bad("no finished job from demo 2: run scripts/demo/demo2_approval.sh first")
        return 2
    title("Demo 3: an approval that arrives after the job has finished")
    async with httpx.AsyncClient(timeout=15) as http:
        before = await get_job(http, j["job_id"])
        info(f"job {col(j['job_id'], 'b')} is {st(before['status'])} with {len(before['transitions'])} transitions")
        pause("send a NEW approve event (new event_id, same approval_id)")
        r = await http.post(f"{API}/jobs/{j['job_id']}/events", json={
            "event_id": str(uuid.uuid4()), "type": "approve", "payload": {"approval_id": j["approval_id"]}})
        d = r.json().get("detail", r.json())
        (ok if r.status_code == 409 else bad)(
            f"HTTP {col(str(r.status_code), 'y')}  outcome {col(str(d.get('outcome')), 'y')}  "
            f"state {d.get('state')}  reason: {d.get('reason')}")
        after = await get_job(http, j["job_id"])
        pubs = await publications(http, j["job_id"])
    same = after["status"] == before["status"] and len(after["transitions"]) == len(before["transitions"])
    title("Result")
    (ok if same else bad)(f"state still {after['status']}, transitions unchanged ({len(after['transitions'])})")
    (ok if pubs == 1 else bad)(f"registry publications: {pubs}")
    return 0 if r.status_code == 409 and d.get("outcome") == "late" and same and pubs == 1 else 1


async def stop() -> int:
    s = load_state()
    for n, pid in (s.get("pids") or {}).items():
        if alive(pid):
            kill(pid)
            ok(f"stopped {n} (pid {pid})")
    return 0


if __name__ == "__main__":
    cmds = {"setup": setup, "crash": crash, "approval": approval, "late": late, "stop": stop}
    if len(sys.argv) != 2 or sys.argv[1] not in cmds:
        sys.exit(f"usage: demo.py {'|'.join(cmds)}")
    t = time.monotonic()
    rc = asyncio.run(cmds[sys.argv[1]]())
    if sys.argv[1] != "stop":
        print(col(f"\n  ({time.monotonic() - t:.0f} s, including pauses)", "dim"))
    sys.exit(rc)
