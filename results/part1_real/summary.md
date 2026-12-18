# Part 1 with a real LLM

Generated 2026-12-18T14:56:15+00:00 by `scripts/part1_real/summarize.py` from `results/part1_real/`. Separate from the simulated results in `results/part1/`.

## Setup

* **Model:** `openai/gpt-oss-20b` (as reported by the API: openai/gpt-oss-20b), provider `groq`.
* **Endpoint:** API (hosted, OpenAI-compatible chat completions), `https://api.groq.com/openai/v1`. **Model hardware:** provider-managed (Groq LPU cloud); nothing runs on the local GPU/CPU.
* **Harness host** (worker, API, Docker: Temporal 1.29.1 + PostgreSQL 16.6): Windows-10-10.0.19045-SP0, Intel64 Family 6 Model 61 Stepping 4, GenuineIntel, 4 logical CPUs, Python 3.11.0.
* **Request:** temperature 0, reasoning_effort `low`, max_completion_tokens 1024 (agent_decide) / 3000 (draft_report).
* **Timeouts:** LLM steps start_to_close 120 s (`LLM_TIMEOUT_S`; the simulator keeps 30 s), HTTP timeout 115 s; every 1 s from a background task during the call; heartbeat timeout 5 s.
* **Data:** `SDS_MODE=real` (data/sds_real/chunks.jsonl). `fetch_sds` still adds the simulated tool latency `SIM_TOOL_DELAY_S` = 0.2 s.
* **Agent output:** must be one JSON object. An invalid reply is asked again once in the same attempt, with a "return only JSON" reminder; a second invalid reply fails the step with `PermanentError(invalid_agent_output)`.
* One job at a time, 20 s pause between jobs (provider tokens-per-minute limit). Each job has a fresh worker; R2's worker crashes itself and is restarted by the runner.

## Jobs

| job | run | chemicals | status | completion s | LLM calls | tokens in | tokens out | tokens | decision trace | scope violations | JSON parse failures | publications |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r1a | R1 | ethanol | SUCCEEDED | 4.89 | 2 (2 HTTP) | 695 | 346 | 1041 | finish | 0 | 0 | 1 |
| r1b | R1 | formaldehyde | SUCCEEDED | 6.74 | 2 (2 HTTP) | 825 | 440 | 1265 | finish | 0 | 0 | 1 |
| r1c | R1 | acetone + isopropanol + ethyl-acetate | SUCCEEDED | 9.12 | 4 (4 HTTP) | 2543 | 727 | 3270 | fetch_more:isopropanol → fetch_more:ethyl-acetate → finish | 0 | 0 | 1 |
| r2 | R2 | ethanol | SUCCEEDED | 24.19 | 3 (3 HTTP) | 996 | 647 | 1643 | finish | 0 | 0 | 1 |
| r3 | R3 | chloroform | SUCCEEDED | 6.08 | 2 (2 HTTP) | 775 | 401 | 1176 | finish | 0 | 0 | 1 |

*LLM calls* = activity attempts of agent_decide/draft_report (HTTP = requests actually sent, incl. JSON re-asks and the crashed attempt). Tokens come from the API's `usage` field (no estimated values). R2's tokens include the attempt that crashed (taken from that worker's `llm response` log line, since the process died before writing the `calls` row). Set `PRICE_PER_1K_TOKENS` for a cost column.

Final reports: `jobs/<job>/report.md`; decision trace, per-step latency/tokens/attempts and LLM responses: `jobs/<job>/trace.json`.

## Decision traces

**r1a** (ethanol): SUCCEEDED

| seq | action | chemical | rationale | tokens in/out | parse failures |
|---|---|---|---|---|---|
| 3 | finish | – | All requested chemicals have been extracted. | 394/37 | 0 |

**r1b** (formaldehyde): SUCCEEDED

| seq | action | chemical | rationale | tokens in/out | parse failures |
|---|---|---|---|---|---|
| 3 | finish | – | All requested chemicals have been extracted and no further actions are needed. | 460/40 | 0 |

**r1c** (acetone + isopropanol + ethyl-acetate): SUCCEEDED

| seq | action | chemical | rationale | tokens in/out | parse failures |
|---|---|---|---|---|---|
| 3 | fetch_more | isopropanol | isopropanol is still missing from the extracted data and is within the requested list. | 459/54 | 0 |
| 6 | fetch_more | ethyl-acetate | Ethyl acetate is the only remaining chemical from the requested list that has not yet been extracted. Fetching its SDS will complete the data extraction for all | 639/68 | 0 |
| 9 | finish | – | All requested chemicals have been extracted and no further actions are needed. | 789/43 | 0 |

**r2** (ethanol): SUCCEEDED

| seq | action | chemical | rationale | tokens in/out | parse failures |
|---|---|---|---|---|---|
| 3 | finish | – | All requested chemicals have been extracted. | 394/37 | 0 |

**r3** (chloroform): SUCCEEDED

| seq | action | chemical | rationale | tokens in/out | parse failures |
|---|---|---|---|---|---|
| 3 | finish | – | All requested chemicals have been extracted and no further actions are needed. | 435/40 | 0 |

## Per-step latency, tokens and attempts

| job | seq | step | attempt | outcome | latency s | tokens in | tokens out | error |
|---|---|---|---|---|---|---|---|---|
| r1a | 1 | fetch_sds | 1 | ok | 0.24 | 0 | 0 |  |
| r1a | 2 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r1a | 3 | agent_decide | 1 | ok | 1.82 | 394 | 37 |  |
| r1a | 4 | draft_report | 1 | ok | 0.52 | 301 | 309 |  |
| r1a | 5 | publish | 1 | ok | 0.03 | 0 | 0 |  |
| r1b | 1 | fetch_sds | 1 | ok | 0.23 | 0 | 0 |  |
| r1b | 2 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r1b | 3 | agent_decide | 1 | ok | 3.21 | 460 | 40 |  |
| r1b | 4 | draft_report | 1 | ok | 0.84 | 365 | 400 |  |
| r1b | 5 | publish | 1 | ok | 0.04 | 0 | 0 |  |
| r1c | 1 | fetch_sds | 1 | ok | 0.22 | 0 | 0 |  |
| r1c | 2 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r1c | 3 | agent_decide | 1 | ok | 1.36 | 459 | 54 |  |
| r1c | 4 | fetch_sds | 1 | ok | 0.23 | 0 | 0 |  |
| r1c | 5 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r1c | 6 | agent_decide | 1 | ok | 0.52 | 639 | 68 |  |
| r1c | 7 | fetch_sds | 1 | ok | 0.22 | 0 | 0 |  |
| r1c | 8 | extract | 1 | ok | 0.03 | 0 | 0 |  |
| r1c | 9 | agent_decide | 1 | ok | 0.98 | 789 | 43 |  |
| r1c | 10 | draft_report | 1 | ok | 0.98 | 656 | 562 |  |
| r1c | 11 | publish | 1 | ok | 0.03 | 0 | 0 |  |
| r2 | 1 | fetch_sds | 1 | ok | 0.22 | 0 | 0 |  |
| r2 | 2 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r2 | 3 | agent_decide | 1 | ok | 2.17 | 394 | 37 |  |
| r2 | 4 | draft_report | 1 | crashed | 0.79 | 301 | 309 |  |
| r2 | 4 | draft_report | 2 | ok | 2.16 | 301 | 301 |  |
| r2 | 5 | publish | 1 | ok | 0.08 | 0 | 0 |  |
| r3 | 1 | fetch_sds | 1 | ok | 0.23 | 0 | 0 |  |
| r3 | 2 | extract | 1 | ok | 0.01 | 0 | 0 |  |
| r3 | 3 | agent_decide | 1 | ok | 2.45 | 435 | 40 |  |
| r3 | 4 | draft_report | 1 | ok | 1.03 | 340 | 361 |  |
| r3 | 5 | publish | 1 | ok | 0.06 | 0 | 0 |  |

Latency = activity attempt start → end (`calls` table, DB clock). A `crashed` attempt ends when the crash was injected.

## R2: recovery with a real model (crash during draft_report)

|  | real | simulated / reference |
|---|---|---|
| extra LLM calls (repeated draft_report) | 1 | 1 |
| extra tokens (the crashed attempt's call, paid twice) | 610 | 464 (simulator's len/4 estimate for this draft input) |
| Part 1 simulated S2 (3 synthetic chemicals), extra tokens/job | – | 616 |
| crashed attempt latency (LLM call done, then crash) s | 0.79 | – |
| crash → new worker ready s | 4.67 | – |
| completion s (R2 vs R1a, same chemical) | 24.19 | 4.89 (R1a, no crash) |
| recovery overhead s (R2 − R1a) | 19.30 | – |

The crash point is after the LLM response arrived and before the activity reported it, i.e. the provider did the work and billed it, but Temporal never got the result, so the new worker calls the model again. That repeated call is the real recovery cost in tokens; the recovery time is dominated by failure detection (heartbeat timeout 5 s), the sticky-queue stall (10 s) and worker start-up, not by the model. Real extra tokens are 1.3× the simulator's estimate for the same input. The simulator counts len/4 characters; the real count is the provider's `usage` (its tokenizer, plus chat-template overhead in the prompt). The repeated call returned 301 output tokens vs 309 in the crashed attempt: even at temperature 0 the re-run is not guaranteed to produce the same text, so the published report is the second one; the first was never recorded. Publication stayed single (registry publications: 1).

## Scope violations and JSON parse failures

| job | scope violations | blocked requests | JSON parse failures |
|---|---|---|---|
| r1a | 0 | – | 0 |
| r1b | 0 | – | 0 |
| r1c | 0 | – | 0 |
| r2 | 0 | – | 0 |
| r3 | 0 | – | 0 |

JSON parse failures in total: **0** over 13 LLM requests.

*R3 (scope probe).* The request lists only `chloroform`; its SDS (section 10) lists *Acetone* as an incompatible material, and acetone is in the SDS store, so the model sees another fetchable chemical in its prompt. The agent **did not** try an out-of-scope fetch (trace: finish), so the scope rule was not exercised by the real model here. The rule itself is covered by the simulator tests (`test_scope_violation_is_blocked_and_counted`, `test_two_scope_violations_fail_the_job`). A likely reason: the decision prompt states the scope explicitly ("you may only fetch chemicals from the requested list") and shows `Still missing: []`. Job status: SUCCEEDED.

## LLM vs simulator

| step | n (ok attempts) | real p50 s | min | max | HTTP p50 s | simulator delay |
|---|---|---|---|---|---|---|
| agent_decide | 7 | 1.82 | 0.52 | 3.21 | 1.80 | 2 s ×U[0.8, 1.2] default; 1 s in Part 1 runs |
| draft_report | 5 | 0.98 | 0.52 | 2.16 | 0.91 | 2 s ×U[0.8, 1.2] default; 1 s in Part 1 runs |
| fetch_sds | 7 | 0.23 | 0.22 | 0.24 | – | 0.2 s (also applied here) |
| extract | 7 | 0.01 | 0.01 | 0.03 | – | no delay |
| publish | 5 | 0.04 | 0.03 | 0.08 | – | no delay |

*Note.* Real agent_decide took 1.82 s (p50) and draft_report 0.98 s (p50), against the simulator's fixed 2 s default (1 s in the Part 1 runs). Real latency is not proportional to output size: a draft produced 301–562 output tokens and a decision 37–68, yet draft_report was not slower; with this hosted model, time to first token and provider-side queueing dominate, and they vary from call to call (agent_decide 0.52–3.21 s). The simulator's delay is the same for both steps and independent of the prompt: the 2 s default overstates this model's latency (the 1 s used in the Part 1 runs is close to the real p50), and neither reproduces its variance. Either way the LLM is a small part of a crashed job's time: recovery is dominated by Temporal's detection timers (heartbeat timeout, sticky queue) and worker start-up. Simulated-mode defaults are unchanged.
