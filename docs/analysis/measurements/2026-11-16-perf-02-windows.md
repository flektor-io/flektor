# Measurement: PERF-02 B12-B16 Windows after

- Commit: 604e82ab1b13accc71e2f841554fab701b5df7e4 (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target x86_64-pc-windows-msvc, release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: campaign-metrics for timing; campaign-metrics,alloc-profile for DHAT; postgres-integration for B15/B16
- Phase: after

## Commands and raw output

The activation benchmark ran from a clean detached checkout of 604e82a. It used the dedicated target and these builds:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf02-benchmarks'
$env:PROTOC='C:\ProgramData\anaconda3\Library\bin\protoc.exe'
cargo build --jobs 1 -p flektor-app-benchmarks --release --locked --bin activation_cost_benchmark --features campaign-metrics
cargo build --jobs 1 -p flektor-app-benchmarks --release --locked --bin activation_cost_benchmark --features 'campaign-metrics,alloc-profile'
~~~~

Timing used three warmups and five iterations. Lanes/sizes: chain_execution at 16 and 256; timeline_growth and incident_derivation at 100, 1,000, and 10,000; and timeline_materialize_borrowed and timeline_materialize_owned at those same sizes. Each invocation used activation_cost_benchmark.exe --output <raw-json-path>.

B12 segmented used 16 fresh processes of chain_execution size 256, zero warmups, one measured iteration, and 20 ms working-set sampling. The confirmation run retained per-process samples in b12-segments-confirmation/working-set.csv.

Allocation runs used three warmups and five iterations with campaign-metrics,alloc-profile and FLEKTOR_DHAT_OUTPUT. The B12 allocation profile used size 256. The WP4b probe compared borrowed and owned materialization at 100, 1,000, and 10,000 entries. DHAT totals are cumulative allocation bytes/blocks, not live heap or latency.

PostgreSQL measurements used the local Docker testcontainer and one ignored integration test per lane:

~~~~powershell
$wt=(Resolve-Path target/perf02-after-worktree).Path
$env:GIT_DIR=git -C $wt rev-parse --absolute-git-dir
$env:GIT_WORK_TREE=$wt
$env:CARGO_TARGET_DIR=(Resolve-Path target/perf02-benchmarks).Path
$env:PROTOC='C:\ProgramData\anaconda3\Library\bin\protoc.exe'
$env:FLEKTOR_TEST_SERVICES='1'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_LANE='commit_bytes'
cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --release --test postgres_measurements --locked -- --ignored --nocapture

$env:FLEKTOR_BENCH_LANE='visibility_commit'
Remove-Item Env:FLEKTOR_BENCH_SIZE -ErrorAction SilentlyContinue
cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --release --test postgres_measurements --locked -- --ignored --nocapture
~~~~

Raw JSON, DHAT, process samples, and logs are under target/profiling/2026-11-16-perf02-after-604e82a/. The first B15 log was discarded because it reported dirty=true; the clean rerun is b15-commit_bytes.log. The rejected log remains as b15-commit_bytes-dirty-metadata-rejected.log.

## Timing results

| Lane | Size | Before p50 ns | After p50 ns | Before p95 ns | After p95 ns | Note |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| chain_execution | 16 | 31,489,200 | 31,489,700; confirmation 31,761,400 | 31,883,000 | 31,873,200; confirmation 32,834,400 | effectively unchanged |
| chain_execution | 256 | 1,886,814,700 | 2,354,694,800; confirmation 2,549,876,600 | 1,907,580,800 | 2,397,709,300; confirmation 2,756,903,300 | after runs slower |
| timeline_growth | 100 | 97,300 | 123,200 | 99,800 | 187,500 | |
| timeline_growth | 1,000 | 693,200 | 722,100 | 709,600 | 731,400 | |
| timeline_growth | 10,000 | 7,605,700 | 8,138,700 | 7,862,300 | 8,199,900 | k: 0.91 after, 0.95 before |
| incident_derivation | 100 | 200 | 100 | 300 | 200 | coarse timer resolution |
| incident_derivation | 1,000 | 1,000 | 200 | 1,100 | 200 | |
| incident_derivation | 10,000 | 14,400 | 100 | 14,500 | 200 | k: 0.00 after |

B14 is flat within timer resolution. B13 timeline growth remains linear. At 256 nodes, B12 misses its no-p50-regression criterion: the two after p50 samples are 24.8% and 35.1% above before.

## B12 allocation and segmented memory

| Measurement | Before | After | Result |
| --- | ---: | ---: | --- |
| size 256 DHAT total bytes | 45,493,109,524 | 87,109,782,358 | +91.48% |
| size 256 DHAT total blocks | 259,118,488 | 496,747,903 | +91.71% |
| 16-segment p50 per process | 1,639,758,600 ns | 1,595,086,700 ns | 2.7% lower |
| 16-segment p95 per process | 1,712,528,400 ns | 1,698,619,000 ns | 0.8% lower |
| maximum working set | 1,387,507,712 bytes | 1,387,270,144 on confirmation; 1,388,716,032 on first run | ranges across baseline |

Working set is peak process memory, not cumulative allocation. The two after maxima straddle the baseline within run-to-run spread. Keep engine-side timeline ownership/history representation as follow-up; WP4b changes only the PostgreSQL materialization copy.

## B13 WP4b borrowed/owned allocation probe

This isolated in-process probe does not measure the complete PostgreSQL commit path.

| Size | Borrowed bytes / blocks | Owned bytes / blocks | Byte reduction |
| ---: | ---: | ---: | ---: |
| 100 | 4,781,268 / 11,955 | 2,978,745 / 10,929 | 37.70% |
| 1,000 | 39,567,664 / 74,986 | 21,564,629 / 65,859 | 45.50% |
| 10,000 | 472,508,468 / 705,026 | 292,424,433 / 614,899 | 38.11% |

The 40% target passes at 1,000 and misses at 100 and 10,000. Do not claim this target for the PostgreSQL path from the isolated probe.

## PostgreSQL results

| Lane | Size | Before p50 / p95 ns | After p50 / p95 ns | Before view / event / output bytes | After view / event / output bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| commit_bytes | 50 | 5,644,100 / 54,813,900 | 3,312,200 / 3,730,200 | 2,560 / 186,461 / 189,021 | 2,521 / 114,409 / 116,930 |
| commit_bytes | 200 | 54,554,900 / 109,749,900 | 99,110,200 / 109,294,000 | 4,386 / 1,145,511 / 1,149,897 | 4,426 / 651,523 / 655,949 |
| commit_bytes | 800 | 65,647,900 / 114,091,400 | 98,737,600 / 109,517,800 | 11,813 / 10,619,213 / 10,631,026 | 11,861 / 5,594,999 / 5,606,860 |
| visibility_commit | 100 | 3,790,000 / 4,171,100 | 3,521,600 / 4,170,600 | — | — |
| visibility_commit | 1,000 | 5,840,800 / 7,466,400 | 3,321,500 / 3,523,000 | — | — |
| visibility_commit | 10,000 | 36,224,700 / 60,324,700 | 3,612,300 / 3,879,800 | — | — |

At 800 commits, event JSON bytes fell 47.31% to 52.69% of before, meeting the 55%-of-before target. The focused PostgreSQL test verifies definition_json is unchanged across ordinary commits. B15 p50 is higher at 200/800 while p95 is near or below before; no broad latency improvement is claimed.

B16 after p50 is flat (k=0.0055; before k=0.49). The recorded previous-attribute lookup uses Index Scan for the pending update and execution-index fallback; its executed pending branch returned two rows with five shared buffer hits and no disk reads. No migration was added. The separate cardinality check remains for new or changed values.

## Validation and follow-up

- PostgreSQL measurement test with FLEKTOR_BENCH_LANE=commit_bytes: 1 passed; emitted three clean records.
- The same test with FLEKTOR_BENCH_LANE=visibility_commit: 1 passed; emitted three clean records and the 10,000-row EXPLAIN.
- API synchronization failed on Windows at D17: ./scripts/sync_generated.sh --write --only api reached flektor-assemble, which reports include path in <redacted> is not a workspace file: <redacted>. No API snapshot was generated.
- The Windows postgres_job_outbox run passed the outbox lease test but failed the queue-fencing and quarantine tests; individual reruns reproduced both failures. Linux repeat commands and final check outcomes are in the RFC.
- The release benchmark target occupied 2,808,376,342 bytes (2.62 GiB); cargo clean --target-dir target/perf02-benchmarks removed 4,291 files / 2.6 GiB. Raw measurements were retained.

## Repository validation

- scripts/check.sh docs passed: the permanent-documentation language check and 1,441 local Markdown links.
- scripts/check.sh api and the API synchronization failed at D17 in flektor-assemble; no API snapshot was generated.
- scripts/check.sh generated found authoring semantic artifact drift. The suggested generated-file repair would update authoringSchemaDigest and was not run because it changes a committed hash outside this RFC.
- The full scripts/check.sh passed its disk guard and stopped at the same D17 SDK assembly failure before the remaining suite.
- Focused tests already run: host-api timeline 15 passed, materialization 2 passed, and event omission 1 passed; runtime reference 12 passed; PostgreSQL visibility and migration focused tests 1 each passed; PostgreSQL conformance 4 passed; visibility suite 5 passed/1 ignored with one stale assertion passing on focused rerun; benchmark materialization 2 passed and lane smoke 4 passed.
- postgres_job_outbox ran 3 tests and failed under parallel execution. Individual runs passed the lease test and reproduced the queue-fencing and quarantine failures.
- Pending Linux commands are listed in RFC-PERF-02 under Windows validation.