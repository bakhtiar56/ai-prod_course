"""Part 3 ablation: policy (fifo, fair) x per-tenant cap (TENANT_MAX_ACTIVE_STEPS 2 vs 4).

    python scripts/part3/ablation.py      # -> results/part3_final/ablation.md

Reads the capped runs (results/part3_final/cap/) and the uncapped runs (results/part3_final/nocap/): the same seeds,
load, phases and calibrated capacity, so the four cells see identical arrival streams. Metrics are
those of scripts/part3/metrics.py (same definitions, same pooling over the 3 seeds).
"""

from __future__ import annotations

import json
import os
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import metrics as m  # noqa: E402

ROOT = m.ROOT
FINAL = ROOT / os.environ.get("PART3_FINAL_DIR", "results/part3_final")      # relative to the repo root
SETS = [("cap 2", FINAL / "cap"), ("no cap (4)", FINAL / "nocap")]
OUT = FINAL / "ablation.md"
PHASES = ("steady", "burst", "recovery", "tail")


def cells():
    """(label, policy) -> (runs, params)."""
    out = {}
    for label, d in SETS:
        doc = json.loads((d / "runs.json").read_text(encoding="utf-8"))
        runs = [m.RunData(i, d / "runs") for i in doc["runs"]]
        for pol in ("fifo", "fair"):
            out[(label, pol)] = (sorted([r for r in runs if r.policy == pol], key=lambda r: r.seed), doc["params"])
    return out


def check_streams(cs) -> dict[str, str]:
    """Every cell must have run every seed on the byte-identical arrival list (same SHA-256)."""
    by_seed: dict[str, set] = defaultdict(set)
    seeds_per_cell = {}
    for (lab, pol), (runs, _) in cs.items():
        seeds_per_cell[(lab, pol)] = sorted(r.seed for r in runs)
        for r in runs:
            by_seed[str(r.seed)].add(r.info.get("stream_sha256"))
    problems = [f"seed {sd}: " + ("no stream hash recorded (run before hashing existed)" if None in h else
                                  f"{len(h)} different streams {sorted(x[:12] for x in h)}")
                for sd, h in by_seed.items() if len(h) != 1 or None in h]
    if len(set(map(tuple, seeds_per_cell.values()))) != 1:
        problems.append(f"cells ran different seeds: {seeds_per_cell}")
    if problems:
        raise SystemExit("ablation refused, the cells did not get identical job streams:\n  " + "\n  ".join(problems))
    return {sd: next(iter(h)) for sd, h in sorted(by_seed.items())}


def metrics_of(runs: list[m.RunData], P: dict) -> dict:
    res: dict = {}
    jobs = [(r, j) for r in runs for j in r.job_rows()]
    for t in m.TENANTS:
        for c in m.CLASSES:
            v = [j["queue_wait_s"] for _, j in jobs if j["tenant"] == t and j["class"] == c and j["status"] == "SUCCEEDED"]
            res[("p95", t, c)] = m.p95n(v)
        w = [x for r in runs for (tt, _, x) in r.step_waits() if tt == t]
        res[("maxstep", t)] = m.f(max(w) if w else None)
        jw = [j["queue_wait_s"] for _, j in jobs if j["tenant"] == t and j["status"] == "SUCCEEDED"]
        res[("maxjob", t)] = m.f(max(jw) if jw else None)
    for ph in PHASES:
        v = [sum(1 for j in r.job_rows() if j["status"] == "SUCCEEDED" and r.phase_of(j["ended_at"]) == ph)
             / r.phase_len(ph) for r in runs]
        res[("tput", ph)] = f"{sum(v) / len(v):.3f} ({m.spread(v, 3)})"
    tot = [sum(1 for j in r.job_rows() if j["status"] == "SUCCEEDED") for r in runs]
    res["succeeded"] = f"{sum(tot)} ({m.spread(tot, 0)})"
    dur = [(max(j["ended_at"] for j in r.job_rows() if j["ended_at"]) - r.t0).total_seconds() for r in runs]
    res["duration"] = f"{sum(dur) / len(dur):.0f} ({m.spread(dur, 0)})"
    agg = defaultdict(int)
    for r in runs:
        for k, v in r.idle_breakdown(P["global_max_active_steps"], P["tenant_max_active_steps"]).items():
            agg[k] += v
    bl = max(1, agg["backlog"])
    res["idle"] = f"{100 * (agg['tenant_cap'] + agg['eligible_idle']) / bl:.0f}%"
    res["idle_cap"] = f"{100 * agg['tenant_cap'] / bl:.0f}%"
    res["full"] = f"{100 * agg['full'] / bl:.0f}%"
    res["backlog_s"] = str(agg["backlog"])
    for t in m.TENANTS:
        rej = [sum(1 for s in r.subs if s["tenant"] == t and s["http"] == "429") for r in runs]
        res[("rej", t)] = str(sum(rej))
        for c in m.CLASSES:
            res[("to", t, c)] = sum(1 for _, j in jobs if j["tenant"] == t and j["class"] == c and j["status"] == "TIMED_OUT")
    res["rej"] = str(sum(int(res[("rej", t)]) for t in m.TENANTS))
    res["to"] = " / ".join(str(sum(res[("to", t, c)] for t in m.TENANTS)) for c in m.CLASSES)
    res["to_by_t"] = ", ".join(f"{t} {sum(res[('to', t, c)] for c in m.CLASSES)}" for t in m.TENANTS)
    cont = defaultdict(float)
    for r in runs:
        burst = next(a for n, a, b in r.phases if n == "burst")
        for t, v in r.step_seconds(burst, r.phases[-1][2]).items():
            cont[t] += v
    tot_c = max(1e-9, sum(cont.values()))
    for t in m.TENANTS:
        res[("share", t)] = f"{100 * cont[t] / tot_c:.0f}%"
    sub = defaultdict(int)
    for r in runs:
        for s in r.subs:
            sub[s["tenant"]] += 1
    res["submitted"] = ", ".join(f"{t} {100 * sub[t] / max(1, sum(sub.values())):.0f}%" for t in m.TENANTS)
    res["submitted_n"] = f"{sum(sub.values())} (" + ", ".join(f"{t} {sub[t]}" for t in m.TENANTS) + ")"
    res["cleared"] = ", ".join(m._cleared(r.info["checks"]) for r in runs)
    res["caps_ok"] = "yes" if all(r.info["checks"]["ok"] for r in runs) else "**NO**"
    res["max_active"] = (f"{max(r.info['checks']['max_active_total'] for r in runs)} / "
                         f"{max(max(r.info['checks']['max_active_per_tenant'].values()) for r in runs)}")
    return res


def main() -> int:
    cs = cells()
    hashes = check_streams(cs)
    order = [(lab, pol) for lab, _ in SETS for pol in ("fifo", "fair")]
    R = {k: metrics_of(*cs[k]) for k in order}
    head = ["metric"] + [f"{pol.upper() if pol == 'fifo' else 'fair'} · {lab}" for lab, pol in order]

    def row(name, key):
        return [name] + [R[k][key] for k in order]

    rows = [row(f"p95 queue wait {t}·{c} (s)", ("p95", t, c)) for t in m.TENANTS for c in m.CLASSES]
    rows += [row(f"max job queue wait {t} (s)", ("maxjob", t)) for t in m.TENANTS]
    rows += [row(f"max slot wait per step {t} (s)", ("maxstep", t)) for t in m.TENANTS]
    rows += [row(f"throughput {ph} (jobs/s)", ("tput", ph)) for ph in PHASES]
    rows += [row("succeeded jobs, 3 seeds (per seed)", "succeeded"), row("run duration (s)", "duration"),
             row("seconds with a queue (3 seeds)", "backlog_s"), row("…all slots granted", "full"),
             row("…idle slots while work queued", "idle"), row("…of which: queued tenants at their cap", "idle_cap"),
             row("rejected 429 (total)", "rej")]
    rows += [row(f"…tenant {t}", ("rej", t)) for t in m.TENANTS]
    rows += [row("deadline expired (short / long)", "to"), row("…by tenant", "to_by_t")]
    rows += [row(f"share of step-s, contention: {t}", ("share", t)) for t in m.TENANTS]
    rows += [row("burst backlog cleared after (s, per seed)", "cleared"), row("submitted jobs, 3 seeds", "submitted_n"), row("submitted share", "submitted"), row("max active total / per tenant", "max_active"),
             row("all run checks ok", "caps_ok")]
    md = ["Policy × per-tenant cap. The same 3 seeds, the same seeded arrival stream (from the same calibrated "
          "capacity) and the same global cap of 4 in all four columns; \"no cap\" = TENANT_MAX_ACTIVE_STEPS=4. "
          "All phases have fixed lengths, so every column gets the byte-identical arrival list per seed (checked "
          "by hash below; the script refuses to build this table otherwise). "
          "Waits are per succeeded job (sum of its slot waits), pooled over the 3 seeds, p95 with n; groups with "
          f"fewer than {m.MIN_N} completed jobs are flagged \"indicative\". Throughput = mean over seeds (spread). "
          "Idle slots = 1 s samples with requests queued and fewer than 4 slots granted. Share = step-seconds from "
          "the burst start to the end of recovery; configured weights are equal (33% each).", "",
          m.table(head, rows), "",
          "Stream check: every column ran each seed on the same arrival list (SHA-256 per seed: "
          + ", ".join(f"{sd} `{h[:12]}`" for sd, h in hashes.items()) + ").", ""]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
