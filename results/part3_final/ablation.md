Policy × per-tenant cap. The same 3 seeds, the same seeded arrival stream (from the same calibrated capacity) and the same global cap of 4 in all four columns; "no cap" = TENANT_MAX_ACTIVE_STEPS=4. All phases have fixed lengths, so every column gets the byte-identical arrival list per seed (checked by hash below; the script refuses to build this table otherwise). Waits are per succeeded job (sum of its slot waits), pooled over the 3 seeds, p95 with n; groups with fewer than 20 completed jobs are flagged "indicative". Throughput = mean over seeds (spread). Idle slots = 1 s samples with requests queued and fewer than 4 slots granted. Share = step-seconds from the burst start to the end of recovery; configured weights are equal (33% each).

| metric | FIFO · cap 2 | fair · cap 2 | FIFO · no cap (4) | fair · no cap (4) |
|---|---|---|---|---|
| p95 queue wait A·short (s) | 116.9 (n=258) | 124.9 (n=253) | 75.9 (n=284) | 71.3 (n=275) |
| p95 queue wait A·long (s) | 177.7 (n=95) | 157.8 (n=90) | 93.0 (n=98) | 129.1 (n=98) |
| p95 queue wait B·short (s) | 70.8 (n=66) | 33.2 (n=65) | 77.3 (n=67) | 56.3 (n=68) |
| p95 queue wait B·long (s) | 68.4 (n=28) | 56.3 (n=28) | 109.8 (n=27) | 60.7 (n=28) |
| p95 queue wait C·short (s) | 49.7 (n=53) | 28.7 (n=55) | 60.0 (n=54) | 18.3 (n=54) |
| p95 queue wait C·long (s) | 74.4 (n=24) | 34.6 (n=23) | 109.3 (n=24) | 25.8 (n=24) |
| max job queue wait A (s) | 191.3 | 172.4 | 127.2 | 140.5 |
| max job queue wait B (s) | 83.8 | 64.9 | 124.7 | 85.0 |
| max job queue wait C (s) | 85.4 | 63.2 | 123.3 | 31.0 |
| max slot wait per step A (s) | 62.4 | 83.8 | 38.2 | 67.6 |
| max slot wait per step B (s) | 31.6 | 27.3 | 38.0 | 27.7 |
| max slot wait per step C (s) | 25.2 | 22.8 | 36.5 | 16.1 |
| throughput steady (jobs/s) | 0.149 (0.136–0.157) | 0.147 (0.132–0.157) | 0.162 (0.156–0.165) | 0.162 (0.156–0.166) |
| throughput burst (jobs/s) | 0.205 (0.067–0.300) | 0.200 (0.100–0.317) | 0.172 (0.067–0.267) | 0.183 (0.050–0.283) |
| throughput recovery (jobs/s) | 0.158 (0.137–0.185) | 0.152 (0.133–0.174) | 0.164 (0.148–0.181) | 0.153 (0.126–0.178) |
| throughput tail (jobs/s) | 0.105 (0.000–0.316) | 0.164 (0.000–0.491) | 0.123 (0.000–0.369) | 0.129 (0.000–0.386) |
| succeeded jobs, 3 seeds (per seed) | 524 (167–180) | 514 (163–179) | 554 (176–190) | 547 (170–190) |
| run duration (s) | 1123 (1116–1133) | 1123 (1116–1134) | 1123 (1116–1133) | 1123 (1116–1133) |
| seconds with a queue (3 seeds) | 2332 | 2314 | 1097 | 1099 |
| …all slots granted | 32% | 27% | 96% | 95% |
| …idle slots while work queued | 68% | 73% | 4% | 5% |
| …of which: queued tenants at their cap | 65% | 70% | 0% | 0% |
| rejected 429 (total) | 39 | 43 | 17 | 17 |
| …tenant A | 32 | 36 | 12 | 13 |
| …tenant B | 2 | 3 | 1 | 0 |
| …tenant C | 5 | 4 | 4 | 4 |
| deadline expired (short / long) | 9 / 0 | 15 / 0 | 1 / 0 | 8 / 0 |
| …by tenant | A 9, B 0, C 0 | A 15, B 0, C 0 | A 0, B 1, C 0 | A 8, B 0, C 0 |
| share of step-s, contention: A | 60% | 57% | 60% | 59% |
| share of step-s, contention: B | 21% | 22% | 20% | 21% |
| share of step-s, contention: C | 19% | 20% | 21% | 20% |
| burst backlog cleared after (s, per seed) | 211, 85, 98 | 171, 101, 132 | 116, 50, 132 | 124, 46, 135 |
| submitted jobs, 3 seeds | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) | 572 (A 394, B 96, C 82) |
| submitted share | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% | A 69%, B 17%, C 14% |
| max active total / per tenant | 4 / 2 | 4 / 2 | 4 / 4 | 4 / 4 |
| all run checks ok | yes | yes | yes | yes |

Stream check: every column ran each seed on the same arrival list (SHA-256 per seed: 11 `3d370c6c435d`, 22 `6b3352fe941c`, 33 `0b599e19f621`).
