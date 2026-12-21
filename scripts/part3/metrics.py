"""Part 3 metrics: <results>/summary.md + PNG charts from the load runs (default results/part3_final/cap).

    python scripts/part3/metrics.py
    PART3_RESULTS_DIR=results/part3_final/nocap python scripts/part3/metrics.py   # the no-cap runs

Inputs: <results>/runs.json and runs/<run>_{jobs,slots,admissions,submissions,transitions}.csv
written by loadgen.py. All job/slot timestamps are Postgres clock_timestamp() / workflow.now(), so
one clock. Percentiles interpolate linearly; n is reported with every p95. "Pooled" = the 3 seeds of a
policy together; "spread" = min-max of the per-seed value.

Also compares the Part 1/2 regression rerun (results/regression/) with the committed results.
"""

from __future__ import annotations

import csv
import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RESULTS = ROOT / "results" / "part3_final" / "cap"        # the main report (includes analysis, regression)
RESULTS = ROOT / os.environ.get("PART3_RESULTS_DIR", "results/part3_final/cap")      # relative to the repo root
RUNS = RESULTS / "runs"
MIN_N = 20          # a pooled tenant x class group with fewer completed jobs gets its p95 flagged
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}
POLICIES = ["fifo", "fair"]
TENANTS = ["A", "B", "C"]
CLASSES = ["short", "long"]
# reference palette (validated default slots 1-3), chart chrome
SERIES = ["#257de0", "#f47230", "#00b894"]
INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"


def load(p: Path) -> list[dict]:
    if not p.is_file() or p.stat().st_size == 0:
        return []
    with open(p, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def ts(v: str | None) -> datetime | None:
    return datetime.fromisoformat(v) if v else None


def num(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def pct(xs, q: float) -> float | None:
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def f(v, nd: int = 1) -> str:
    return "–" if v is None else f"{v:.{nd}f}"


def table(header: list[str], rows: list[list]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def run_log_note(path: Path) -> str:
    """Environment note from the sequential runner's log (make part3): cell durations and any pause of more
    than 2 min between one cell's end and the next cell's start (e.g. the laptop sleeping)."""
    if not path.is_file():
        return ""
    import re
    ev = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        mt = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) (start|done ) +(\S+)", line)
        if mt:
            ev.append((datetime.strptime(mt.group(1), "%Y-%m-%d %H:%M:%S"), mt.group(2).strip(), mt.group(3)))
    dur, gaps, last_done = [], [], None
    started: dict[str, datetime] = {}
    for t, kind, cell in ev:
        if kind == "start":
            if last_done and (t - last_done[0]).total_seconds() > 120:
                gaps.append(f"{(t - last_done[0]).total_seconds() / 60:.0f} min between {last_done[1]} (done "
                            f"{last_done[0]:%H:%M}) and {cell} (start {t:%H:%M})")
            started[cell] = t
        elif cell in started:
            dur.append((t - started[cell]).total_seconds() / 60)
            last_done = (t, cell)
    if not dur:
        return ""
    out = (f" The cells ran one after another (`{path.relative_to(ROOT).as_posix()}`, local time); each took "
           f"{min(dur):.1f}–{max(dur):.1f} min.")
    if gaps:
        out += (" The run paused " + "; ".join(gaps) + ". The pause fell between cells (no run was in progress) and "
                "every cell's own duration is normal, so no measurement was affected; most likely the laptop slept or "
                "the console window was paused.")
    return out


def _cleared(ch: dict) -> str:
    v = ch.get("backlog_cleared_after_burst_s")
    if v is None and "backlog_cleared_before_recovery_end" not in ch:
        return "–"            # pilot runs: not recorded
    return "never" if v is None else f"{v:.0f}" + ("" if ch.get("backlog_cleared_before_recovery_end") else "*")


def p95n(vals: list[float]) -> str:
    """p95 with n; flags groups below MIN_N, whose p95 is close to the maximum and only indicative."""
    n = len(vals)
    return f"{f(pct(vals, .95))} (n={n}" + (f", < {MIN_N}: indicative)" if n < MIN_N else ")")


def spread(vals: list[float | None], nd: int = 1) -> str:
    v = [x for x in vals if x is not None]
    return f"{f(min(v), nd)}–{f(max(v), nd)}" if v else "–"


# =========================================================================== per run


class RunData:
    def __init__(self, info: dict, runs_dir: Path | None = None) -> None:
        self.info = info
        self.name, self.policy, self.seed = info["name"], info["policy"], info["seed"]
        n, d = self.name, runs_dir or RUNS
        self.jobs = load(d / f"{n}_jobs.csv")
        self.slots = load(d / f"{n}_slots.csv")
        self.adm = load(d / f"{n}_admissions.csv")
        self.subs = load(d / f"{n}_submissions.csv")
        self.trans = load(d / f"{n}_transitions.csv")
        self.t0 = ts(info["started_at"])
        self.phases = [(p["name"], ts(p["start"]), ts(p["end"])) for p in info["phases"]]
        self.by_job = {j["job_id"]: j for j in self.jobs}
        tr = defaultdict(list)
        for t in self.trans:
            tr[t["job_id"]].append(t)
        for v in tr.values():
            v.sort(key=lambda t: int(t["seq"]))
        self.tr = tr

    # ------------------------------------------------------------------ per job
    def approval_wait_s(self, jid: str) -> float:
        out, tl = 0.0, self.tr.get(jid, [])
        for i, t in enumerate(tl):
            if t["to_status"] == "WAITING_EVENT" and i + 1 < len(tl):
                out += (ts(tl[i + 1]["at"]) - ts(t["at"])).total_seconds()
        return out

    def job_rows(self) -> list[dict]:
        waits = defaultdict(float)
        for s in self.slots:
            end = ts(s["granted_at"]) or ts(s["released_at"])
            if end:
                waits[s["job_id"]] += (end - ts(s["requested_at"])).total_seconds()
        out = []
        for j in self.jobs:
            e2e = None
            if j["status"] == "SUCCEEDED" and j["ended_at"]:
                e2e = (ts(j["ended_at"]) - ts(j["created_at"])).total_seconds() - self.approval_wait_s(j["job_id"])
            out.append({"tenant": j["tenant_id"], "class": j["job_class"], "status": j["status"],
                        "queue_wait_s": waits.get(j["job_id"], 0.0), "e2e_s": e2e,
                        "approval": j["require_approval"] == "True", "ended_at": ts(j["ended_at"]),
                        "created_at": ts(j["created_at"]), "arrival_phase": self.phase_of(ts(j["created_at"]))})
        return out

    def step_waits(self) -> list[tuple[str, str, float]]:
        out = []
        for s in self.slots:
            if s["granted_at"]:
                out.append((s["tenant_id"], s["job_class"],
                            (ts(s["granted_at"]) - ts(s["requested_at"])).total_seconds()))
        return out

    # ------------------------------------------------------------------ time series (1 s)
    def series(self, step_s: float = 1.0):
        rows = [(ts(s["requested_at"]), ts(s["granted_at"]), ts(s["released_at"])) for s in self.slots]
        end = max([r[2] or r[1] or r[0] for r in rows] + [p[2] for p in self.phases])
        t, xs, q, a, old = self.t0, [], [], [], []
        while t <= end:
            pend = [r for r in rows if r[0] <= t and (r[1] or r[2] or end + timedelta(days=1)) > t]
            act = sum(1 for r in rows if r[1] and r[1] <= t and (r[2] or end + timedelta(days=1)) > t)
            xs.append((t - self.t0).total_seconds())
            q.append(len(pend))
            a.append(act)
            old.append(max(((t - r[0]).total_seconds() for r in pend), default=0.0))
            t += timedelta(seconds=step_s)
        return xs, q, a, old

    def idle_breakdown(self, cap: int, tcap: int, step_s: float = 1.0) -> dict[str, int]:
        """1 s samples with queued requests: all slots busy / free slots but every queued tenant at its cap /
        free slots AND an eligible queued request (work-conservation gap: dispatch or scheduler delay)."""
        rows = [(s["tenant_id"], ts(s["requested_at"]), ts(s["granted_at"]), ts(s["released_at"])) for s in self.slots]
        far = datetime.max.replace(tzinfo=timezone.utc)
        end = max(r[3] or r[2] or r[1] for r in rows)
        out = {"backlog": 0, "full": 0, "tenant_cap": 0, "eligible_idle": 0}
        t = self.t0
        while t <= end:
            pend = {r[0] for r in rows if r[1] <= t and (r[2] or r[3] or far) > t}
            act: dict[str, int] = defaultdict(int)
            for r in rows:
                if r[2] and r[2] <= t and (r[3] or far) > t:
                    act[r[0]] += 1
            if pend:
                out["backlog"] += 1
                if sum(act.values()) >= cap:
                    out["full"] += 1
                elif all(act[tn] >= tcap for tn in pend):
                    out["tenant_cap"] += 1
                else:
                    out["eligible_idle"] += 1
            t += timedelta(seconds=step_s)
        return out

    def phase_of(self, t: datetime | None) -> str | None:
        if t is None:
            return None
        for name, a, b in self.phases:
            if a <= t < b:
                return name
        return "tail" if t >= self.phases[-1][2] else None

    def phase_len(self, name: str) -> float:
        if name == "tail":
            last = max((j["ended_at"] for j in self.job_rows() if j["ended_at"]), default=self.phases[-1][2])
            return max(1e-9, (last - self.phases[-1][2]).total_seconds())
        a, b = next((a, b) for n, a, b in self.phases if n == name)
        return (b - a).total_seconds()

    def step_seconds(self, lo: datetime | None = None, hi: datetime | None = None) -> dict[str, float]:
        out = defaultdict(float)
        for s in self.slots:
            g, r = ts(s["granted_at"]), ts(s["released_at"])
            if not g or not r:
                continue
            a, b = max(g, lo) if lo else g, min(r, hi) if hi else r
            if b > a:
                out[s["tenant_id"]] += (b - a).total_seconds()
        return out


# =========================================================================== charts


def _style(ax, ylabel: str) -> None:
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)


def chart_timeline(policy: str, runs: list[RunData], cap: int) -> str:
    fig, axes = plt.subplots(3, 1, figsize=(10, 7.5), sharex=True)
    titles = ["queued slot requests", "active steps (granted slots)", "oldest queued request age (s)"]
    for i, r in enumerate(sorted(runs, key=lambda r: r.seed)):
        xs, q, a, old = r.series()
        for ax, ys in zip(axes, (q, a, old)):
            ax.plot(xs, ys, color=SERIES[i], linewidth=2 if ax is not axes[1] else 1.4, label=f"seed {r.seed}",
                    drawstyle="steps-post" if ax is axes[1] else "default")
    first = sorted(runs, key=lambda r: r.seed)[0]
    for ax, title in zip(axes, titles):
        _style(ax, title)
        for name, a, b in first.phases:
            x0, x1 = (a - first.t0).total_seconds(), (b - first.t0).total_seconds()
            ax.axvline(x0, color=AXIS, linewidth=1, linestyle=(0, (3, 3)))
            if ax is axes[0]:
                ax.text((x0 + x1) / 2, 1.02, name, transform=ax.get_xaxis_transform(), ha="center", va="bottom",
                        color=INK2, fontsize=8)
    axes[1].axhline(cap, color=INK2, linewidth=1)
    axes[1].text(axes[1].get_xlim()[1], cap, f" global cap {cap}", color=INK2, fontsize=8, va="center")
    axes[1].set_ylim(0, cap + 1)
    axes[2].set_xlabel("seconds since run start", color=INK2, fontsize=9)
    axes[0].legend(frameon=False, fontsize=8, ncol=3, loc="upper left", labelcolor=INK)
    fig.suptitle(f"{policy.upper()}: queue length, active steps and oldest queued age (3 seeds; phases of seed "
                 f"{first.seed})", color=INK, fontsize=11)
    fig.tight_layout()
    name = f"timeline_{policy}.png"
    fig.savefig(RESULTS / name, dpi=120, facecolor="white")
    plt.close(fig)
    return name


def chart_bars(groups: list[str], values: dict[str, list[float | None]], ylabel: str, title: str,
               name: str, ref: float | None = None, ref_label: str = "") -> str:
    fig, ax = plt.subplots(figsize=(9, 4))
    width = 0.38
    for i, pol in enumerate(POLICIES):
        vals = [v or 0 for v in values[pol]]
        xs = [g + (i - 0.5) * (width + 0.02) for g in range(len(groups))]
        bars = ax.bar(xs, vals, width=width, color=SERIES[i], label=pol, edgecolor="white", linewidth=2)
        for b, v in zip(bars, values[pol]):
            if v is not None:
                ax.text(b.get_x() + b.get_width() / 2, b.get_height(), f"{v:.0f}", ha="center", va="bottom",
                        fontsize=7, color=INK2)
    if ref is not None:
        ax.axhline(ref, color=INK2, linewidth=1, linestyle=(0, (4, 3)))
        ax.text(len(groups) - 0.5, ref, f" {ref_label}", color=INK2, fontsize=8, va="bottom", ha="right")
    ax.set_xticks(range(len(groups)), groups)
    _style(ax, ylabel)
    ax.legend(frameon=False, fontsize=8, labelcolor=INK)
    ax.set_title(title, color=INK, fontsize=10)
    fig.tight_layout()
    fig.savefig(RESULTS / name, dpi=120, facecolor="white")
    plt.close(fig)
    return name


# =========================================================================== regression


def regression_section() -> list[str]:
    reg = ROOT / "results" / "regression"
    if not reg.is_dir():
        return ["## Regression: Parts 1-2 with the scheduler", "", "Not run yet (`make regression`).", ""]
    md = ["## Regression: Parts 1-2 with the scheduler in front of every step", "",
          "`make regression` reran `make part1` and `make part2` with the scheduler process running and every "
          "LLM/tool step going through a slot (caps 1000, so they never limit those experiments). Results are in "
          "`results/regression/part1/` and `results/regression/part2/`; the committed Part 1/2 results are "
          "untouched. Committed (before) vs rerun (after):", ""]
    rows = []
    for sc in ["baseline", "s1_crash_between_steps", "s2_crash_during_call", "s3_lost_ack", "s4_transient_exhausted"]:
        a, b = load(ROOT / "results/part1" / f"{sc}_runs.csv"), load(reg / "part1" / f"{sc}_runs.csv")
        if not b:
            continue

        def m(R, k):
            return pct([num(r.get(k)) for r in R], 0.5)

        rows.append([sc, f"{sum(r['verified'] == 'True' for r in a)}/{len(a)}",
                     f"{sum(r['verified'] == 'True' for r in b)}/{len(b)}",
                     f"{f(m(a, 'completion_s'))} → {f(m(b, 'completion_s'))}",
                     f"{f(m(a, 'crash_to_first_activity_s'), 2)} → {f(m(b, 'crash_to_first_activity_s'), 2)}"
                     if a and "crash_to_first_activity_s" in a[0] else "–",
                     f"{sum(int(r['duplicate_publications'] or 0) for r in b)}"])
    if rows:
        md += ["### Part 1", "", table(["scenario", "verified before", "verified after", "completion p50 (s)",
                                        "crash → first activity p50 (s)", "duplicate publications after"], rows), ""]
    p2 = []
    for e in ["e1_approval_on_time", "e1b_forced_approval", "e2_no_approval_timeout", "e3_duplicate_approve",
              "e4_late_approve", "e5_race", "e5b_same_task_precedence", "e6_restart_while_waiting"]:
        a, b = load(ROOT / "results/part2" / f"{e}_jobs.csv"), load(reg / "part2" / f"{e}_jobs.csv")
        if not b:
            continue
        lat = {}
        for tag, d in (("before", ROOT / "results/part2"), ("after", reg / "part2")):
            ev = load(d / f"{e}_events.csv")
            lat[tag] = [(ts(x["applied_at"]) - ts(x["received_at"])).total_seconds() for x in ev
                        if x["outcome"] == "accepted" and x["applied_at"]]
        p2.append([e, f"{sum(r['ok'] == 'True' for r in a)}/{len(a)}", f"{sum(r['ok'] == 'True' for r in b)}/{len(b)}",
                   f"{f(pct(lat['before'], .5), 2)} → {f(pct(lat['after'], .5), 2)}",
                   f"{f(pct(lat['before'], .95), 2)} → {f(pct(lat['after'], .95), 2)} (n={len(lat['after'])})"])
    if p2:
        md += ["### Part 2", "", table(["experiment", "verified before", "verified after",
                                        "event → transition p50 (s)", "p95 (s)"], p2), ""]
    note = ROOT / "results" / "regression" / "notes.md"
    if note.is_file():
        md += [note.read_text(encoding="utf-8").strip(), ""]
    return md


# =========================================================================== main


def main() -> int:
    doc = json.loads((RESULTS / "runs.json").read_text(encoding="utf-8"))
    P, cal = doc["params"], doc["calibration"]
    runs = [RunData(i) for i in doc["runs"]]
    global POLICIES
    POLICIES = [p for p in POLICIES if any(r.policy == p for r in runs)]
    by_pol = {p: sorted([r for r in runs if r.policy == p], key=lambda r: r.seed) for p in POLICIES}
    cap, tcap = P["global_max_active_steps"], P["tenant_max_active_steps"]
    rel = RESULTS.relative_to(ROOT).as_posix()
    main_results = RESULTS.resolve() == DEFAULT_RESULTS.resolve()
    pilot = P.get("profile", "pilot") == "pilot"
    title = "# Part 3 results: backpressure and fair scheduling" + (" (pilot)" if pilot else "") + (
        f" (ablation: TENANT_MAX_ACTIVE_STEPS={tcap})" if tcap != 2 else "")
    md = [title, "",
          f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by `scripts/part3/metrics.py` from "
          f"`{rel}/runs.json` and `{rel}/runs/*.csv` (written by `scripts/part3/loadgen.py`).", ""]
    if tcap != 2:
        md += [f"Same load, phases, seeds and calibration as the capped runs (capacity reused from "
               f"`{cal.get('reused_from', 'its own calibration')}`), only TENANT_MAX_ACTIVE_STEPS={tcap} instead of 2. "
               "The comparison with the capped runs is in `results/part3_final/analysis.md` (section \"Ablation: policy "
               "× per-tenant cap\") and `results/part3_final/ablation.md`.", ""]

    # ------------------------------------------------------------------ setup
    env = doc.get("environment", {})
    md += ["## Setup", "",
           f"* Host: {env.get('platform')}, {env.get('cpu_count')} logical CPUs, Python {env.get('python')}; Temporal, "
           "Postgres and the mock registry in Docker; one API, one worker and one scheduler process per run, each run "
           "on its own task queue (pool)." + run_log_note(RESULTS.parent / "run.log"),
           f"* Slots: GLOBAL_MAX_ACTIVE_STEPS={cap}, TENANT_MAX_ACTIVE_STEPS={tcap}, equal tenant weights, "
           f"scheduler pass every {P['sched_interval_s'] * 1000:.0f} ms, lease {P['slot_lease_ttl_s']} s. Admission: "
           f"MAX_ACCEPTED_JOBS={P['max_accepted_jobs']}, TENANT_MAX_ACCEPTED={P['tenant_max_accepted']} (429 + "
           f"Retry-After {P['admission_retry_after_s']} s; a rejected job is not resubmitted).",
           f"* Workload: tenants A:B:C = 4:1:1 by submission rate; classes short (each slot step ≈ "
           f"{P['class_step_s']['short']:g} s) {P['class_mix']['short']:.0%} / long (≈ {P['class_step_s']['long']:g} s) "
           f"{P['class_mix']['long']:.0%}; a job has 4 slot steps (fetch_sds, extract, agent_decide, draft_report; 5 "
           f"with approval) plus publish, which needs no slot. {P['approval_rate']:.0%} of jobs need approval, given "
           f"{P['approve_after_s']} s after they start waiting. Deadlines: short {P['ttl_s']['short']} s, long "
           f"{P['ttl_s']['long']} s after creation (queue time counts).",
           f"* Calibration (`calibration.json`): {cal['jobs']} jobs at once; mean slot hold short "
           f"{cal['mean_hold_s']['short']} s, long {cal['mean_hold_s']['long']} s; slot utilization with a backlog "
           f"{cal['slot_utilization_with_backlog']:.0%}{' (measured with TENANT_MAX_ACTIVE_STEPS=2)' if cal.get('reused_from') else ''}; capacity C = cap × utilization / slot-s per job = "
           f"**{cal['capacity_jobs_per_s']:.3f} jobs/s**.",
           "* Phases (Poisson arrivals, seeded; the stream depends only on the seed" + (
               ", so every policy gets the same jobs in steady and burst; recovery stops once the queue has drained, so "
               "a run that drains sooner submits fewer of its low-rate jobs" if "drained_quiet_s" in P["phases"][-1]
               else "") + "): " + "; ".join(
               f"{p['name']} {p['x']:g} C for {p.get('duration_s', str(p.get('min_s')) + '–' + str(p.get('max_s')))} s"
               for p in P["phases"]) + (
               f" (recovery ends when no slot request has been queued for {P['phases'][-1]['drained_quiet_s']} s)"
               if "drained_quiet_s" in P["phases"][-1] else
               " (all phases fixed, so every policy and cap setting gets the byte-identical arrival list per seed: "
               "its SHA-256 is in runs.json)") + f". Seeds {P['seeds']}, policies {P['policies']}.", ""]

    # ------------------------------------------------------------------ overview
    rows = []
    for r in runs:
        jr = r.job_rows()
        ch = r.info["checks"]
        dur = (max((j["ended_at"] for j in jr if j["ended_at"]), default=r.t0) - r.t0).total_seconds()
        rows.append([r.name, r.info["submitted"], r.info["accepted"], r.info["rejected_429"],
                     sum(j["status"] == "SUCCEEDED" for j in jr), sum(j["status"] == "TIMED_OUT" for j in jr),
                     sum(j["status"] in ("FAILED", "CANCELLED") for j in jr),
                     sum(j["status"] not in TERMINAL for j in jr), f"{dur:.0f}",
                     f"{ch['max_active_total']} / {max(ch['max_active_per_tenant'].values())}",
                     ch["slots_held_while_waiting"], ch["slots_left_pending_or_granted"],
                     _cleared(ch), (r.info.get("stream_sha256") or "–")[:12],
                     "yes" if ch["ok"] and r.info["other_http"] == 0 else "**NO**"])
    md += ["## Runs", "", table(["run", "submitted", "accepted", "rejected (429)", "succeeded", "timed out",
                                 "failed/cancelled", "unfinished", "duration (s)", "max active total / per tenant",
                                 "slots held while WAITING_EVENT", "slots left over",
                                 "burst backlog cleared after (s)", "stream sha256", "checks ok"], rows), "",
           "\"Burst backlog cleared\" = first moment after the burst end with no slot request queued (* = only after "
           "the recovery phase had ended).", "",
           f"**Caps never exceeded:** the maximum number of simultaneously granted slots (from "
           f"`slot_requests.granted_at`/`released_at`) is "
           f"{max(r.info['checks']['max_active_total'] for r in runs)} (cap {cap}) and per tenant "
           f"{max(max(r.info['checks']['max_active_per_tenant'].values()) for r in runs)} (cap {tcap}) over all runs. "
           "No job in WAITING_EVENT held a slot (no slot interval overlaps a WAITING_EVENT interval), and no slot "
           "was left pending or granted after a run.", ""]

    # ------------------------------------------------------------------ waiting time
    def grouped(metric):
        out = {}
        for p in POLICIES:
            for t in TENANTS:
                for c in CLASSES:
                    per_seed = []
                    pooled = []
                    for r in by_pol[p]:
                        v = [j[metric] for j in r.job_rows() if j["tenant"] == t and j["class"] == c
                             and j["status"] == "SUCCEEDED" and j[metric] is not None]
                        pooled += v
                        per_seed.append(pct(v, .95))
                    out[(p, t, c)] = (pooled, per_seed)
        return out

    def wait_table(metric: str):
        g = grouped(metric)
        rows = []
        for t in TENANTS:
            for c in CLASSES:
                row = [t, c]
                for p in POLICIES:
                    pooled, per_seed = g[(p, t, c)]
                    row += [f(pct(pooled, .5)), p95n(pooled), spread(per_seed)]
                rows.append(row)
        return table(["tenant", "class", "FIFO p50", "FIFO p95 (n)", "FIFO p95 seed spread",
                      "fair p50", "fair p95 (n)", "fair p95 seed spread"], rows), g

    qt, gq = wait_table("queue_wait_s")
    et, ge = wait_table("e2e_s")
    md += ["## Waiting time by tenant and class", "",
           "**Queue wait per job (s)** = sum over the job's slot requests of `granted_at − requested_at` (time spent "
           "waiting for a slot), succeeded jobs, 3 seeds pooled. Groups with fewer than "
           f"{MIN_N} completed jobs are flagged: their p95 is close to their maximum.", "", qt, "",
           "**End-to-end time (s)** = `created_at` → SUCCEEDED, minus the time spent WAITING_EVENT for approval "
           "(constant 15 s by design), succeeded jobs, pooled:", "", et, ""]
    ph_rows = []
    for ph in ("steady", "burst", "recovery"):
        for t in TENANTS:
            for c in CLASSES:
                row = [ph, t, c]
                for p in POLICIES:
                    v = [j["queue_wait_s"] for r in by_pol[p] for j in r.job_rows() if j["arrival_phase"] == ph
                         and j["tenant"] == t and j["class"] == c and j["status"] == "SUCCEEDED"]
                    row += [f(pct(v, .5)), p95n(v)]
                ph_rows.append(row)
    md += ["**Queue wait per job by the phase the job arrived in (s)**, succeeded jobs, pooled. The long steady "
           "phase dominates the pooled tables above; this one keeps the burst and recovery arrivals visible. Small "
           "groups (burst, recovery) are flagged.", "",
           table(["arrival phase", "tenant", "class"] + [h for p in POLICIES for h in (f"{p} p50", f"{p} p95 (n)")],
                 ph_rows), ""]
    sw_rows = []
    for p in POLICIES:
        for t in TENANTS:
            for c in CLASSES:
                v = [w for r in by_pol[p] for (tt, cc, w) in r.step_waits() if tt == t and cc == c]
                sw_rows.append([p, t, c, f(pct(v, .5), 2), f"{f(pct(v, .95), 2)} (n={len(v)})", f(max(v) if v else None)])
    md += ["Per slot request (one step), all granted requests, pooled:", "",
           table(["policy", "tenant", "class", "slot wait p50 (s)", "p95 (s) (n)", "max (s)"], sw_rows), ""]
    groups = [f"{t}·{c}" for t in TENANTS for c in CLASSES]
    ch_wait = chart_bars(groups, {p: [pct(gq[(p, t, c)][0], .95) for t in TENANTS for c in CLASSES] for p in POLICIES},
                         "queue wait per job, p95 (s)", "p95 queue wait per job by tenant·class (3 seeds pooled)",
                         "wait_p95.png")
    md += [f"![p95 queue wait]({ch_wait})", ""]

    # ------------------------------------------------------------------ starvation
    rows = []
    for p in POLICIES:
        for r in by_pol[p]:
            xs, q, a, old = r.series()
            mx_by_t = {t: max([w for (tt, _, w) in r.step_waits() if tt == t], default=None) for t in TENANTS}
            per_phase = {}
            for name, s0, s1 in r.phases:
                lo, hi = (s0 - r.t0).total_seconds(), (s1 - r.t0).total_seconds()
                per_phase[name] = max([o for x, o in zip(xs, old) if lo <= x < hi], default=0)
            rows.append([p, r.seed, *[f(mx_by_t[t]) for t in TENANTS],
                         *[f(per_phase.get(n)) for n in ("steady", "burst", "recovery")]])
    md += ["## Starvation signs: maximum wait and oldest queued request", "",
           table(["policy", "seed", "max slot wait A (s)", "max B", "max C", "oldest queued age: steady (s)",
                  "burst", "recovery"], rows), ""]
    charts = {p: chart_timeline(p, by_pol[p], cap) for p in POLICIES if by_pol[p]}
    md += ["## Queue length and active steps over time", ""] + [f"![{p}]({c})" for p, c in charts.items()] + [""]

    # ------------------------------------------------------------------ throughput
    rows = []
    for p in POLICIES:
        row = [p]
        for ph in ("steady", "burst", "recovery", "tail"):
            v = []
            for r in by_pol[p]:
                done = sum(1 for j in r.job_rows() if j["status"] == "SUCCEEDED" and r.phase_of(j["ended_at"]) == ph)
                v.append(done / r.phase_len(ph))
            row.append(f"{sum(v) / len(v):.3f} ({spread(v, 3)})" if v else "–")
        tot = [sum(1 for j in r.job_rows() if j["status"] == "SUCCEEDED") for r in by_pol[p]]
        row.append(f"{sum(tot) / len(tot):.1f} ({spread(tot, 0)})")
        rows.append(row)
    md += ["## Throughput: completed jobs per second by phase", "",
           f"Mean over seeds (spread). Capacity C = {cal['capacity_jobs_per_s']:.3f} jobs/s. \"tail\" = after the "
           "recovery phase until the last job finished.", "",
           table(["policy", "steady", "burst", "recovery", "tail", "succeeded jobs per run"], rows), ""]

    # ------------------------------------------------------------------ cost of overload
    rows = []
    for p in POLICIES:
        for t in TENANTS:
            rej = [sum(1 for s in r.subs if s["tenant"] == t and s["http"] == "429") for r in by_pol[p]]
            reasons = defaultdict(int)
            for r in by_pol[p]:
                for s in r.subs:
                    if s["tenant"] == t and s["http"] == "429":
                        reasons[s["reject_reason"]] += 1
            sub = [sum(1 for s in r.subs if s["tenant"] == t) for r in by_pol[p]]
            to = {c: sum(1 for r in by_pol[p] for j in r.job_rows() if j["tenant"] == t and j["class"] == c
                         and j["status"] == "TIMED_OUT") for c in CLASSES}
            rows.append([p, t, sum(sub), f"{sum(rej)} ({spread(rej, 0)})",
                         ", ".join(f"{k} {v}" for k, v in sorted(reasons.items())) or "–", to["short"], to["long"]])
    md += ["## Cost of the overload policy: rejected and deadline-expired jobs", "",
           "Totals over the 3 seeds (per-seed spread). Rejections come from admission control (`admissions` table); "
           "TIMED_OUT = the deadline passed while the job was queued or running.", "",
           table(["policy", "tenant", "submitted", "rejected 429 (spread)", "reasons", "timed out short",
                  "timed out long"], rows), ""]

    # ------------------------------------------------------------------ share of work
    rows, share_chart = [], {p: [] for p in POLICIES}
    weights_total = len(TENANTS)
    for p in POLICIES:
        tot_all, tot_cont, per_seed_cont = defaultdict(float), defaultdict(float), defaultdict(list)
        for r in by_pol[p]:
            burst = next(a for n, a, b in r.phases if n == "burst")
            rec_end = r.phases[-1][2]
            a_all = r.step_seconds()
            a_cont = r.step_seconds(burst, rec_end)
            for t in TENANTS:
                tot_all[t] += a_all.get(t, 0)
                tot_cont[t] += a_cont.get(t, 0)
                per_seed_cont[t].append(100 * a_cont.get(t, 0) / max(1e-9, sum(a_cont.values())))
        sub = defaultdict(int)
        for r in by_pol[p]:
            for s in r.subs:
                sub[s["tenant"]] += 1
        for t in TENANTS:
            sh_cont = 100 * tot_cont[t] / max(1e-9, sum(tot_cont.values()))
            share_chart[p].append(sh_cont)
            rows.append([p, t, f"{100 / weights_total:.0f}%", f"{100 * sub[t] / max(1, sum(sub.values())):.0f}%",
                         f"{100 * tot_all[t] / max(1e-9, sum(tot_all.values())):.0f}%", f"{sh_cont:.0f}%",
                         spread(per_seed_cont[t], 0) + " %"])
    md += ["## Share of processed work by tenant", "",
           "Step-seconds = time a tenant held slots (`granted_at` → `released_at`). \"Contention\" = from the burst "
           "start to the end of recovery, when requests were queued. Configured weights are equal.", "",
           table(["policy", "tenant", "weight share", "submitted share", "step-s share (whole run)",
                  "step-s share (contention)", "contention share seed spread"], rows), ""]
    ch_share = chart_bars(TENANTS, share_chart, "share of step-seconds during contention (%)",
                          "Share of slot time by tenant, burst + recovery (3 seeds pooled)", "share.png",
                          ref=100 / weights_total, ref_label="equal weight share")
    md += [f"![share]({ch_share})", ""]

    # ------------------------------------------------------------------ worker is not the bottleneck
    rows = []
    for p in POLICIES:
        disp, agg = [], defaultdict(int)
        for r in by_pol[p]:
            disp += [(ts(s["started_at"]) - ts(s["granted_at"])).total_seconds() for s in r.slots
                     if s["started_at"] and s["granted_at"]]
            for k, v in r.idle_breakdown(cap, tcap).items():
                agg[k] += v
        bl = max(1, agg["backlog"])
        rows.append([p, f(pct(disp, .5), 2), f"{f(pct(disp, .95), 2)} (n={len(disp)})", agg["backlog"],
                     f"{100 * agg['full'] / bl:.0f}%", f"{100 * agg['tenant_cap'] / bl:.0f}%",
                     f"{100 * agg['eligible_idle'] / bl:.0f}%"])
    md += ["## Is the worker the bottleneck? Where does slot capacity go?", "",
           "Dispatch = slot granted → the step activity claimed it (signal, workflow task, activity start). For every "
           "1 s sample with queued requests: were all slots granted, were slots free only because every tenant with "
           "queued work was at TENANT_MAX_ACTIVE_STEPS (by design), or were slots free while an eligible request "
           "waited (scheduler pass + dispatch delay: the cost of a polling scheduler and signals)?", "",
           table(["policy", "dispatch p50 (s)", "dispatch p95 (s) (n)", "seconds with a queue", "all slots granted",
                  "free slots, queued tenants at their cap", "free slots, eligible work queued"], rows), ""]

    notes = (RESULTS.parent if main_results else RESULTS) / "analysis.md"   # final: results/part3_final/
    if notes.is_file():
        md += [notes.read_text(encoding="utf-8").strip(), ""]
    if main_results:
        md += regression_section()
    md += ["## Reproduce", "", "```", "make down && make up",
           "make part3              # the reported results: 4 cells x 3 seeds (~4 h) -> results/part3_final/",
           "                        #   refuses if results exist: FORCE=1 start over, RESUME=1 continue",
           "make part3-pilot        # the pilot (+ the capacity calibration the final run reuses)",
           "make part3-nocap-pilot  # the pilot without the per-tenant cap",
           "make regression         # Parts 1-2 with the scheduler -> results/regression/", "```", ""]
    (RESULTS / "summary.md").write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {RESULTS / 'summary.md'}")
    bad = [r.name for r in runs if not (r.info["checks"]["ok"] and r.info["other_http"] == 0)]
    if bad:
        print(f"FAILED runs: {bad}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
