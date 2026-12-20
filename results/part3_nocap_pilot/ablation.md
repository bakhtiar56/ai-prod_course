> **Pilot.** This is the first Part 3 run (3 seeds, steady phase 75 s, recovery cut when the queue drained), kept unchanged as the pilot; paths were updated when it was moved here. The final run (steady 800 s, fixed 270 s recovery, identical streams per seed in every cell, n ≥ 20 per tenant × class) is in `results/part3/` and `results/part3_nocap/`; its analysis compares with this pilot.

Policy × per-tenant cap. The same 3 seeds, the same seeded arrival stream (from the same calibrated capacity) and the same global cap of 4 in all four columns; "no cap" = TENANT_MAX_ACTIVE_STEPS=4. Steady and burst arrivals are identical in every column; the recovery phase stops once the queue has drained, so a column that drains sooner submits fewer of the low-rate recovery jobs (row "submitted jobs"). Waits are per succeeded job (sum of its slot waits), pooled over the 3 seeds, p95 with n; groups with fewer than 20 completed jobs are flagged "indicative". Throughput = mean over seeds (spread). Idle slots = 1 s samples with requests queued and fewer than 4 slots granted. Share = step-seconds from the burst start to the end of recovery; configured weights are equal (33% each).

| metric | FIFO · cap 2 | fair · cap 2 | FIFO · no cap (4) | fair · no cap (4) |
|---|---|---|---|---|
| p95 queue wait A·short (s) | 140.7 (n=60) | 142.0 (n=54) | 99.5 (n=54) | 122.0 (n=61) |
| p95 queue wait A·long (s) | 131.4 (n=29) | 141.0 (n=29) | 106.1 (n=28) | 105.4 (n=28) |
| p95 queue wait B·short (s) | 49.6 (n=12, < 20: indicative) | 15.1 (n=12, < 20: indicative) | 97.0 (n=10, < 20: indicative) | 20.1 (n=11, < 20: indicative) |
| p95 queue wait B·long (s) | 27.3 (n=5, < 20: indicative) | 8.1 (n=5, < 20: indicative) | 64.9 (n=3, < 20: indicative) | 5.9 (n=4, < 20: indicative) |
| p95 queue wait C·short (s) | 55.2 (n=26) | 49.9 (n=26) | 92.5 (n=22) | 48.9 (n=24) |
| p95 queue wait C·long (s) | 40.6 (n=7, < 20: indicative) | 32.7 (n=7, < 20: indicative) | 110.8 (n=7, < 20: indicative) | 42.5 (n=5, < 20: indicative) |
| max job queue wait A (s) | 141.8 | 158.4 | 117.0 | 125.7 |
| max job queue wait B (s) | 51.2 | 17.6 | 98.5 | 21.6 |
| max job queue wait C (s) | 56.0 | 52.1 | 110.9 | 51.3 |
| max slot wait per step A (s) | 48.4 | 57.8 | 38.5 | 48.0 |
| max slot wait per step B (s) | 19.5 | 7.0 | 35.0 | 10.0 |
| max slot wait per step C (s) | 19.4 | 20.8 | 38.6 | 19.8 |
| throughput steady (jobs/s) | 0.089 (0.053–0.120) | 0.098 (0.053–0.147) | 0.084 (0.053–0.107) | 0.084 (0.053–0.107) |
| throughput burst (jobs/s) | 0.172 (0.117–0.200) | 0.172 (0.117–0.217) | 0.083 (0.050–0.117) | 0.128 (0.083–0.183) |
| throughput recovery (jobs/s) | 0.164 (0.150–0.183) | 0.158 (0.141–0.192) | 0.150 (0.100–0.192) | 0.248 (0.200–0.295) |
| throughput tail (jobs/s) | 0.220 (0.164–0.314) | 0.170 (0.094–0.270) | 0.367 (0.144–0.789) | 0.376 (0.243–0.622) |
| succeeded jobs, 3 seeds (per seed) | 139 (43–53) | 133 (43–47) | 124 (39–43) | 133 (41–51) |
| run duration (s) | 304 (284–334) | 308 (289–340) | 317 (267–345) | 258 (230–308) |
| seconds with a queue (3 seeds) | 675 | 680 | 563 | 450 |
| …all slots granted | 30% | 27% | 87% | 92% |
| …idle slots while work queued | 70% | 73% | 13% | 8% |
| …of which: queued tenants at their cap | 67% | 69% | 0% | 0% |
| rejected 429 (total) | 10 | 12 | 18 | 15 |
| …tenant A | 10 | 12 | 13 | 11 |
| …tenant B | 0 | 0 | 3 | 2 |
| …tenant C | 0 | 0 | 2 | 2 |
| deadline expired (short / long) | 6 / 0 | 10 / 0 | 13 / 0 | 1 / 0 |
| …by tenant | A 6, B 0, C 0 | A 10, B 0, C 0 | A 10, B 1, C 2 | A 1, B 0, C 0 |
| share of step-s, contention: A | 67% | 66% | 72% | 70% |
| share of step-s, contention: B | 11% | 11% | 6% | 9% |
| share of step-s, contention: C | 23% | 23% | 22% | 21% |
| submitted jobs, 3 seeds | 155 (A 105, B 17, C 33) | 155 (A 105, B 17, C 33) | 155 (A 105, B 17, C 33) | 149 (A 101, B 17, C 31) |
| submitted share | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% | A 68%, B 11%, C 21% |
| max active total / per tenant | 4 / 2 | 4 / 2 | 4 / 4 | 4 / 4 |
| all run checks ok | yes | yes | yes | yes |
