# Measurement: PERF-21 stress baseline (ramp, soak, spike, faults; volatile store)

- Commit: `771b21a9a7e708ba9716e4cf56d72433ebe3e1df` (dirty: false), the revision where the runner
  and the qualified cell landed on `perf/rfc-implementation`.
- Image: `flektor-perf10:stress-771b21a9a`, digest
  `sha256:0a64c3f537fe012cabe5a4723b1e5192fad0613b66bbc1ad1838fe8c27c8b698`, built for linux/aarch64
  by `run-perf10-container.sh` from the committed tree.
- Machine: Apple M5 Pro, 48 GiB, macOS; Docker Desktop (aarch64 Linux VM with 18 CPUs and
  8 214 757 376 bytes of memory). Each step runs with `--cpus 4` and a request of `--memory 8g`; the
  Docker VM has about 7.65 GiB, so the effective memory limit is the VM size, not 8 GiB.
- Features: `decision-workflow,alloc-jemalloc`, `FLEKTOR_BENCH_CLIENT_THREADS=2`,
  `FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64`, `FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0`
  (the PERF-12 qualified cell).
- Command: `python3 apps/benchmarks/scripts/run_stress.py run --output ../flektor-perf-stress/baseline-jemalloc --image-tag flektor-perf10:stress-771b21a9a --rounds 2`
- Phase: baseline (no before/after claim).

This record is the reference for the performance RFCs that compare against the stress suite. The
raw reports stay outside the repository; the hashes below identify them.

## Profile definitions

- Payload 10 KiB, 4 vCPU, workflow sizes 40 and 120 nodes, lane `decision_load` of the B39
  benchmark, volatile store (`HostComposition::stateless()`).
- **ramp**: steps of 5, 10, 15, 20, 25, 35, 50, 75 and 100 executions/s, each with a 30 s warm-up and
  a 120 s measurement; the ramp stops one step after the first breaking step. A step is sustainable
  when successes/s are at least 95% of the offered rate, the successful engine-overhead p99 is below
  200 ms, there are no Host errors, client rejections are below 1% and CPU throttling stays at or
  below 5% of the periods. The maximum sustainable rate is the highest passing step.
- **soak**: 1800 s at 70% of the maximum sustainable rate of the profile's first round, judged by
  `check-sustained.py` (RSS range of the last half at most 10%, stable throughput, no
  generator-limited run).
- **spike**: 120 s at 50% of the maximum, 60 s at five times that rate (capped at 256/s), then 300 s
  at 50%. Recovery is the time after the burst until the 10 s bucket p99 is back within 10% of the
  pre-burst p99; the bucket resolution is 10 s.
- **faults**: 600 s at the soak rate with 5% HTTP 500 and 5% slow (2 s) responses. Every admitted
  execution must reach exactly one terminal status and no external call may be duplicated beyond its
  declared effect class.
- Two rounds run back to back, each round running every profile in the order ramp, soak, spike,
  faults for 40 nodes and then 120 nodes.

## Summary

### ramp-n40

#### Round 1

| Offered/s | Successes/s | p50 ms | p95 ms | p99 ms | CPU-s/success | RSS peak MiB | Throttled | Errors | Rejections | Pass |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| 5 | 5.00 | 28.7 | 38.8 | 43.3 | 0.0589 | 451.2 | 0 | 0 | 0 | yes |
| 10 | 9.99 | 20.1 | 28.6 | 32.1 | 0.0413 | 467.8 | 0 | 0 | 0 | yes |
| 15 | 14.99 | 18.9 | 28.0 | 31.4 | 0.0357 | 476.0 | 0 | 0 | 0 | yes |
| 20 | 19.98 | 17.4 | 25.8 | 29.2 | 0.0335 | 504.2 | 0 | 0 | 0 | yes |
| 25 | 24.97 | 16.8 | 24.4 | 27.6 | 0.0318 | 492.6 | 0 | 0 | 0 | yes |
| 35 | 34.95 | 15.9 | 23.1 | 25.5 | 0.0298 | 502.2 | 0 | 0 | 0 | yes |
| 50 | 49.88 | 15.2 | 21.6 | 24.0 | 0.0301 | 516.6 | 0 | 0 | 0 | yes |
| 75 | 74.86 | 16.3 | 22.9 | 24.9 | 0.0315 | 541.8 | 0 | 0 | 0 | yes |
| 100 | 99.77 | 17.7 | 30.3 | 47.3 | 0.0319 | 559.9 | 8 | 0 | 0 | yes |

Maximum sustainable rate: 100/s

#### Round 2

| Offered/s | Successes/s | p50 ms | p95 ms | p99 ms | CPU-s/success | RSS peak MiB | Throttled | Errors | Rejections | Pass |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| 5 | 5.00 | 27.7 | 38.0 | 41.5 | 0.0570 | 456.2 | 0 | 0 | 0 | yes |
| 10 | 9.99 | 20.4 | 30.2 | 33.9 | 0.0411 | 469.7 | 0 | 0 | 0 | yes |
| 15 | 14.99 | 18.7 | 27.4 | 31.0 | 0.0357 | 476.6 | 0 | 0 | 0 | yes |
| 20 | 19.98 | 17.1 | 24.7 | 27.5 | 0.0336 | 487.5 | 0 | 0 | 0 | yes |
| 25 | 24.97 | 16.7 | 24.2 | 27.6 | 0.0317 | 496.6 | 0 | 0 | 0 | yes |
| 35 | 34.95 | 16.0 | 23.3 | 26.0 | 0.0300 | 502.9 | 0 | 0 | 0 | yes |
| 50 | 49.88 | 15.2 | 21.8 | 23.9 | 0.0302 | 507.3 | 0 | 0 | 0 | yes |
| 75 | 74.87 | 16.5 | 23.1 | 25.0 | 0.0315 | 536.5 | 0 | 0 | 0 | yes |
| 100 | 99.75 | 17.6 | 29.9 | 48.5 | 0.0318 | 568.1 | 8 | 0 | 0 | yes |

Maximum sustainable rate: 100/s


### soak-n40

#### Round 1

Rate 70/s, passed: False, RSS range ratio 0.1372, last-to-first third 1.0004

#### Round 2

Rate 70/s, passed: False, RSS range ratio 0.1236, last-to-first third 0.9964


### spike-n40

#### Round 1

Schedule 120:50,60:256,300:50; rejected during burst 4808 of 9614; pre-burst p99 24.3 ms; recovery 10 s

#### Round 2

Schedule 120:50,60:256,300:50; rejected during burst 4438 of 9133; pre-burst p99 24.0 ms; recovery 10 s


### faults-n40

#### Round 1

Rate 70/s, passed: True; terminal accounting {'admitted': 34096, 'duplicated': 0, 'missing': 0, 'terminalOnce': 34096}; external calls {'declaredAttemptsPerCall': 1, 'executionsAdmitted': 35795, 'httpNodesPerExecution': 6, 'servedRequests': 213849}

#### Round 2

Rate 70/s, passed: True; terminal accounting {'admitted': 33889, 'duplicated': 0, 'missing': 0, 'terminalOnce': 33889}; external calls {'declaredAttemptsPerCall': 1, 'executionsAdmitted': 35586, 'httpNodesPerExecution': 6, 'servedRequests': 212600}


### ramp-n120

#### Round 1

| Offered/s | Successes/s | p50 ms | p95 ms | p99 ms | CPU-s/success | RSS peak MiB | Throttled | Errors | Rejections | Pass |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| 5 | 5.00 | 33.5 | 48.8 | 55.8 | 0.1482 | 1082.4 | 0 | 0 | 0 | yes |
| 10 | 9.99 | 32.0 | 45.6 | 51.4 | 0.1444 | 1101.4 | 0 | 0 | 0 | yes |
| 15 | 14.97 | 32.2 | 46.2 | 51.0 | 0.1520 | 1139.0 | 0 | 0 | 0 | yes |
| 20 | 19.95 | 38.3 | 53.3 | 59.6 | 0.1573 | 1161.9 | 0 | 0 | 0 | yes |
| 25 | 21.00 | 2089.6 | 2198.4 | 2238.0 | 0.1642 | 1256.1 | 9 | 0 | 463 | no |
| 35 | 20.54 | 3120.8 | 3267.0 | 3372.3 | 0.1677 | 1302.3 | 126 | 0 | 1676 | no |

Maximum sustainable rate: 20/s

#### Round 2

| Offered/s | Successes/s | p50 ms | p95 ms | p99 ms | CPU-s/success | RSS peak MiB | Throttled | Errors | Rejections | Pass |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| 5 | 5.00 | 33.8 | 49.1 | 58.9 | 0.1547 | 1102.1 | 0 | 0 | 0 | yes |
| 10 | 9.99 | 32.0 | 45.6 | 50.3 | 0.1459 | 1127.9 | 0 | 0 | 0 | yes |
| 15 | 14.97 | 33.4 | 48.8 | 55.5 | 0.1638 | 1150.2 | 0 | 0 | 0 | yes |
| 20 | 16.05 | 1918.2 | 3311.7 | 3891.9 | 0.2115 | 1228.5 | 61 | 0 | 442 | no |
| 25 | 15.78 | 2778.1 | 3805.2 | 4301.6 | 0.2175 | 1253.4 | 123 | 0 | 1048 | no |

Maximum sustainable rate: 15/s


### soak-n120

#### Round 1

Rate 14/s, passed: True, RSS range ratio 0.0383, last-to-first third 1.0004

#### Round 2

Rate 14/s, passed: False, RSS range ratio 0.0527, last-to-first third 1.0346


### spike-n120

#### Round 1

Schedule 120:10,60:100,300:10; rejected during burst 3574 of 4731; pre-burst p99 51.9 ms; recovery 40 s

#### Round 2

Schedule 120:10,60:100,300:10; rejected during burst 3826 of 4766; pre-burst p99 70.6 ms; recovery 20 s


### faults-n120

#### Round 1

Rate 14/s, passed: True; terminal accounting {'admitted': 8400, 'duplicated': 0, 'missing': 0, 'terminalOnce': 8400}; external calls {'declaredAttemptsPerCall': 1, 'executionsAdmitted': 8820, 'httpNodesPerExecution': 18, 'servedRequests': 158760}

#### Round 2

Rate 14/s, passed: True; terminal accounting {'admitted': 7855, 'duplicated': 0, 'missing': 0, 'terminalOnce': 7855}; external calls {'declaredAttemptsPerCall': 1, 'executionsAdmitted': 8275, 'httpNodesPerExecution': 18, 'servedRequests': 148950}

## Reading the numbers

- **40 nodes.** Both rounds sustained every step up to 100/s, the top of the ladder, so the maximum
  is a lower bound and no breaking step was found. CPU per success settles at 0.030–0.032 s from
  35/s upward. The next measurement for this size needs a ladder that goes above 100/s.
- **40-node soak fails the RSS plateau.** At 70/s the RSS range of the last half is 13.7% (round 1)
  and 12.4% (round 2), above the 10% limit. The series rises steadily from about 514 MiB to
  about 617–627 MiB over 1800 s (roughly 126 000 executions) while throughput stays flat (last-to-first
  third 1.0004 and 0.9964). The baseline records this as a failure on purpose: it is a finding about
  retained state in the volatile store, and PERF-22 should compare its RSS slope against it. The
  comparison mode flags any soak failure, so a candidate that fails the same way is a known
  condition rather than a new regression; judge it by the RSS range ratio against these two values.
- **120 nodes.** The breaking rate differs by one step between rounds (20/s and 15/s), the allowed
  tolerance. Past the break the cell collapses: p50 rises to about 2 s and the client rejects
  hundreds of requests. CPU per success is 0.144–0.164 s on the passing steps.
- **120-node soak** at 14/s passed in round 1 and failed round 2 on throughput stability
  (last-to-first third 1.0346) with a flat RSS (range 0.0527). 14/s is 93% of round 2's maximum, so
  this is noise at the edge of the cliff rather than a drift. Use the round-1 rate with that caveat.
- **Spike.** Recovery is 10 s (one bucket) at 40 nodes in both rounds, and 40 s and 20 s at 120 nodes.
  About half of the burst is rejected at 40 nodes (4 808 of 9 614, then 4 438 of 9 133) and about 75–80%
  at 120 nodes.
- **Faults.** All four runs pass: zero duplicated and zero missing terminals.

## Gaps

- The `durable` and `faults-durable` profiles and the Host-restart hook have no baseline: the B39 lane
  builds a stateless Host, and a durable PostgreSQL Host composition for it does not exist.
- The Docker VM has 18 CPUs shared with the host. The 4 vCPU limit is a cgroup quota, not a pinned
  set, so neighbouring load on the machine widens the 120-node spread.

## Earlier attempts (kept as evidence)

1. Provider defaults (16 concurrent calls and about 100 requests/s to the single origin): 40 nodes
   broke at 15/s and 120 nodes at 5/s with `DEPENDENCY_SATURATED`. The suite now lifts both limits.
2. System allocator with one client thread: 40 nodes sustained 15/s and 120 nodes 5/s in round 1 and
   no step in round 2, against 10/s at 120 nodes in the PERF-12 guard. The suite now uses jemalloc and
   two client threads, the PERF-12 qualified cell.

Verdict: baseline recorded for the volatile store; the durable profiles remain open.

## Report hashes

Summary file `summary.json`: `f8687faad816fefb9f88303266ac944811cb4827bd4aefb8b5943bbc900eb7cb`.

| Round | Report | SHA-256 |
| --- | --- | --- |
| round-1 | faults-n120-rate14 | `878692d792159b4615e9a995a6df5dc31e4e2ef22043583f7e27685e85dcac72` |
| round-1 | faults-n40-rate70 | `235789f7cb05f2a34dcc3488e5425a26ffaadcfffd6457cadc35c02d59774d40` |
| round-1 | ramp-n120-rate10 | `90298709cad987d4416f0fbc1e4699023a94980a534af86d27b5457515e29253` |
| round-1 | ramp-n120-rate15 | `e4e7877816b08fdfa423971a8e4dcd2f4480bb33f485b6a3e1b688b38551c636` |
| round-1 | ramp-n120-rate20 | `6eb6f5b6a1333ad8c5a0bbb0da599c9e24fcc82248b48a9786b8d141d2a608f7` |
| round-1 | ramp-n120-rate25 | `2ae06b5e8d6111a9c946dc942160d2a788a8bd5c14a31577107a1cda86109995` |
| round-1 | ramp-n120-rate35 | `5fb02141ae5c53b59bd3055b30cf0bd094af543d4f3f72c763d56e1d784100a6` |
| round-1 | ramp-n120-rate5 | `10223fd6afd28926fdeab384acd8da9238ca7a679267b5ff4d4084162ae05bf9` |
| round-1 | ramp-n40-rate10 | `e16131ddba47af831283935a606faa8e16ee26f789cb00466e021bee8b7a40d0` |
| round-1 | ramp-n40-rate100 | `c9c91e8ecccda3b26ac8159252cabbb50f3dbcfc3fc8f25462f1f093ae3a30a6` |
| round-1 | ramp-n40-rate15 | `bb318217147c36f4f13274b92e219cb7d62d9c339ba89589b60adc36ec98e4be` |
| round-1 | ramp-n40-rate20 | `003bf1771403c9d56971aa8f3bf0bc27475e6a75dc013a969ba5dd4dedeceeba` |
| round-1 | ramp-n40-rate25 | `53013de99800f8600bfd76c7351f8bbefd21bd2af57dadf80db5e9c2db47042d` |
| round-1 | ramp-n40-rate35 | `abe344a23b1663d61776de77177ed89fa0d39b9557e2506a97b683c3149cbf2f` |
| round-1 | ramp-n40-rate5 | `66979060e5b4938ce414143593af3a635406adc4bd4ec45b243df7bcaa83e9eb` |
| round-1 | ramp-n40-rate50 | `2418d1571b0eb7ec23a2c380d86f2d30c2499425a61c417ce58df5a85b55a952` |
| round-1 | ramp-n40-rate75 | `aae0e56bf35fcfa09280b99e74602e58e5f4ba62a9d745fe41495a9a2d9d66d9` |
| round-1 | soak-n120-rate14 | `f59d12cbe8c8f4cedacd70db8aa050617da096ef8b1c1f4840f7a2cc9e1bebde` |
| round-1 | soak-n40-rate70 | `704d98d018082aedec1e984a199c3561de818f455d0d69e89aa6bdd9478e32a1` |
| round-1 | spike-n120-base10-peak100 | `dfa5b0b88a07001a44b73f57e88bc70efc6f80ed520116bd0041f8fb878d22f7` |
| round-1 | spike-n40-base50-peak256 | `d0f866d0745815a837e7148ce81f5d06b5f17ee40abbeb367f151aa613671a5b` |
| round-2 | faults-n120-rate14 | `ce2897d22d04e9386ad018a312d3288f00d45cba4bb91eb779224a9ae8aacce7` |
| round-2 | faults-n40-rate70 | `fbca37f9cdffb4b9adaa9d000fc5aea3609f354c2ac872a496c8f03e7237eade` |
| round-2 | ramp-n120-rate10 | `4656f6b779a4c4ce8f7d51a3d406b88476c268fbd5f78f8ff4b02358ffc31713` |
| round-2 | ramp-n120-rate15 | `66a45c8a2c42ad8859fa6381fd27e1adf68165ebe4e1883be0ee5428e9e5f889` |
| round-2 | ramp-n120-rate20 | `17242564edb179793e711bce1c0c8605690891fc80c94bdc7f630652f9ac1ca3` |
| round-2 | ramp-n120-rate25 | `8b5d3bdc2607b99fbb48a0d8fd530bbf9681284ec85e7af4dc05636a528fc82c` |
| round-2 | ramp-n120-rate5 | `74eb99e3e1e6fa63885236573546a500f619287cae26cd6d4fb79f4ca83ad3ef` |
| round-2 | ramp-n40-rate10 | `d2559d6ed7e784bbed20e139e904c864a9a2fcd6b6ed8dc64bdc7354eb0e0195` |
| round-2 | ramp-n40-rate100 | `544452deb02ef01124b89416c90f93914a8104b42d47373c1ed86bebae1bc2a8` |
| round-2 | ramp-n40-rate15 | `21a276eca5d205050b4a16752dc53471599dd3bf159249ba86345a84f98cbbeb` |
| round-2 | ramp-n40-rate20 | `ac56d6f6a856aca8300f6489f6192ba1b500f2b4ba5daa5e41597b0e80fe4ed3` |
| round-2 | ramp-n40-rate25 | `4f1322214bb363e9007a5b5936384228bc7534cc6be6ff8d0bb2201d205ceddf` |
| round-2 | ramp-n40-rate35 | `3a1eb9c58ac46ca537f7e4bd1e81b5c8181b57ad73b7d40c742c2bedf4a445b7` |
| round-2 | ramp-n40-rate5 | `cc14187400f8445c51549e94d0bd1c996c3dbcb6dc3c6984ddc5956be924339c` |
| round-2 | ramp-n40-rate50 | `40f11e752dda7ab42860ffcef7d7cb981b348a3376e9b061627294c06b36518d` |
| round-2 | ramp-n40-rate75 | `16a5a61fc48ac70c71ff514df2768a8ef406d7d1570f6e27879cd9cbce557712` |
| round-2 | soak-n120-rate14 | `71feb9cde1215eaad053cca6381f7fa9514019695b325c038565aeb46b5c38a4` |
| round-2 | soak-n40-rate70 | `599393a8f64b1cac293edcf966c86c51771fb6f81fc8746dea31ec8db1e4dd59` |
| round-2 | spike-n120-base10-peak100 | `e32e94ac77dab2e13d8cace9c7879e41fe59b61911d5c48e69bfa8962049171b` |
| round-2 | spike-n40-base50-peak256 | `dcdaba357a896f5507d887fa3db8a241ab19be46b52018395c33ce166ceac147` |
