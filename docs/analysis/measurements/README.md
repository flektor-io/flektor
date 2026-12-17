# Measurement records

This directory records reproducible before and after measurements for performance RFCs and standalone
baselines for feature RFCs. Performance comparison sessions use the template below; standalone
baselines follow their RFC's evidence requirements. Each session is a separate file named
`YYYY-MM-DD-<rfc-id>-<short-name>.md`.

Performance comparison template:

```markdown
# Measurement: <rfc-id> <lane IDs>

- Commit: <full sha> (dirty: false)
- Toolchain: <rustc -V>, target <triple>, profile release
- Machine: <cpu model, cores, RAM, OS>
- Features: <cargo features>
- Command: <exact command line, including environment variables>
- Phase: before | after

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |

Scaling slope k: <value> (sizes n0..n2)
Verdict: <confirmed | rejected | improved | no change>
Notes: <anything unusual>
```

Use release mode, the same machine, toolchain, features, and workload digest for before and after
comparisons. Do not record runs whose `git.dirty` value is `true`. Keep raw JSON output under the
ignored `target/profiling/` directory; this directory stores only the summary table and context.

For a one-sided qualification gate with no before/after claim, a dirty candidate may be recorded
when a clean implementation checkpoint is not available yet. Preserve the report's dirty flag,
identify the base commit and exact candidate configuration, and label the result candidate-only;
never present it as a clean comparison. A clean committed-source rerun remains CI evidence when the
candidate contains changes that have not yet landed in a commit.

For a size dimension `n`, calculate the scaling slope from the first and last recorded sizes:
`k = log(t2/t0) / log(n2/n0)`. Interpret `k < 1.2` as linear or better, `1.2 <= k < 1.7` as
super-linear, and `k >= 1.7` as quadratic-like. Record the measured p50 and p95 values even when
the sample is too noisy to support a scaling conclusion.

Allocation-focused lanes use the `alloc-profile` feature and a separate process invocation from
timing runs. Store DHAT output under `target/profiling/` and record `total_bytes` and `total_blocks`
from that output alongside the timing results. The DHAT allocator distorts timing, so do not use
allocation-profile runs for latency comparisons. When call sites are not needed, the B39
`decision_stages` lane's `alloc-count` feature reports bytes and blocks per execution without
backtraces; it also distorts timing, so take only allocation counts from those runs.

The TypeScript envelope lane reports `heapUsed` deltas from the Bun process; this excludes typed
array backing-store bytes on runtimes that account for those buffers outside the managed heap. The
encoded output size is reported separately. Its 2 MiB payload case passes a 2 MiB plus 13-byte
encoded-size limit because the codec's default limit applies to the complete envelope. The 16 MiB
case verifies rejection under the default limit.

## Sessions

- [TEST-01 cluster evidence (2026-12-11)](2026-12-11-test-01-cluster-evidence.md) — a containerized
  Linux aarch64 harness run records 17/20 ordinary tests passing, all three ignored campaigns, and
  the limits of a short open-load smoke and recovery soak; no capacity claim.
- [SDK-02 Code workflow call (2026-11-25)](2026-11-25-sdk-02-code-workflow-call.md) — clean macOS WP4 characterization; the Code child adds 248.786 ms at p50 over Graph mapping. Its Bun heap delta is a proxy and does not include Rust/native allocations.
- [CONN-01 HTTP connector B32-B34 (2026-11-24)](2026-11-24-conn-01-http.md) — clean macOS after-characterization of request round trip, streaming, and pool reuse; no pre-change comparison or HTTP/2 latency claim.
- [PERF-09 payload ownership before (2026-11-24)](2026-11-24-perf-09-payload-ownership-before.md) — clean `77065a1` baseline: view clones scale with payload allocations, while journal clone allocation scales linearly through 100,000 commands.
- [PERF-09 payload ownership after (2026-11-24)](2026-11-24-perf-09-payload-ownership-after.md) — clean isolated `ce935d3` implementation checkpoint: immutable payload sharing and typed append-only journals reduce clone allocation across all five workloads.
- [PERF-08 stateless runtime baseline (2026-11-23)](2026-11-23-perf-08-stateless-macos.md) — six clean release workloads on an Apple M5 Pro and a separate notification-completed DHAT profile; p50 scaling is super-linear or quadratic-like, with failures under the offered load.
- [PERF-10 current PERF-08 baseline (2026-11-29)](2026-11-29-perf-10-current-baselines.md) — clean archived baseline on the same Apple M5 Pro/toolchain; workload digests match PERF-08, and failure-heavy 64-KiB percentiles are explicitly marked as overload.
- [PERF-10 Linux characterization (2026-11-29)](2026-11-29-perf-10-linux-smokes.md) — clean aarch64 cgroup-v2 Rust B39 overload runs and compact B40 cells at 1/2/4 vCPU; all overload and miss the p99 target.
- [PERF-10 TypeScript B41 Linux characterization (2026-11-30)](2026-11-30-perf-10-typescript-b41.md) — clean aarch64 cgroup-v2 `in_process` and `process` cells at 1/2/4 vCPU; all overload, and all six p99 results miss the target.
- [PERF-10 B39 minimum workload CPU sweep (2026-11-30)](2026-11-30-perf-10-b39-minimum-cell.md) — clean aarch64 cgroup-v2 40-node, 10-KiB, 25/s cells at 1/2/4 vCPU; all overload and miss the p99 target.
- [PERF-10 B39 100-KiB response at 100/s (2026-11-30)](2026-11-30-perf-10-b39-100k-100s.md) — clean aarch64 120-node 4-vCPU cell; 47,488 `HOST_MEMORY_PRESSURE` failures and 28.1-s p99 overhead.
- [PERF-10 B39 100-KiB response at 25/s (2026-11-30)](2026-11-30-perf-10-b39-100k-25s.md) — clean aarch64 120-node 4-vCPU cell; 12,051 `HOST_MEMORY_PRESSURE` failures and 36.2-s p99 overhead.
- [PERF-10 B39 100-KiB response at 25/s with 25 clients (2026-11-30)](2026-11-30-perf-10-b39-100k-25s-25clients.md) — smaller pool lowers p99 to 8.6 s but still records 12,540 `HOST_MEMORY_PRESSURE` failures.
- [PERF-10 WP10 compact reference cell (2026-12-02)](2026-12-02-perf-10-wp10-reference-cell.md) — three clean Rust runs per allocator/rate confirm that 10/s passes p99 and 25/s overloads both allocators. B41 service-profile passes rate/p99 but memory does not plateau in 10 minutes. PERF-10 is closed as an evidence-only characterization with no capacity claim; the full matrix and native x86_64 characterization were not run.
- [SDK-05 WP7 sustained service run (2026-12-02)](2026-12-02-sdk-05-wp7-sustained-run.md) — the complete 30-minute dirty-candidate run fails RSS plateau, throughput stability, and generator-rate gates; zero-decay jemalloc does not stabilize memory.
- [PERF-11 B42/B43 host-operator cost (2026-12-03)](2026-12-03-perf-11-b42-b43.md) — full one-run macOS matrices and a reduced one-batch Linux cgroup-v2 matrix show latency growth and high-concurrency start failures; timeline queries fail with status 3, so stage attribution and a capacity claim remain unavailable.
- [PERF-10 B39 120-node 100-KiB repeated cell (2026-11-30)](2026-11-30-perf-10-b39-120n-100k-25s-repeats.md) — three clean runs confirm a median of 12,548 `HOST_MEMORY_PRESSURE` failures and 8.47-s p99 overhead.
- [PERF-10 B39 120-node repeated cell (2026-11-30)](2026-11-30-perf-10-b39-120n-10k-25s-repeats.md) — three clean 4-vCPU runs confirm 2.590/s median throughput and 12.47-s median p99 overhead.
- [PERF-10 B39 120-node 50-KiB repeated cell (2026-11-30)](2026-11-30-perf-10-b39-120n-50k-25s-repeats.md) — three clean runs confirm 2.558/s median throughput and 11.70-s median p99 without memory-pressure errors.
- [PERF-10 B39 10-KiB response at 25/s with 25 clients (2026-11-30)](2026-11-30-perf-10-b39-10k-25s-25clients.md) — no memory-pressure errors, but 10,942 offers are rejected and p99 is 13.5 s.
- [PERF-10 B39 50-KiB response at 25/s with 25 clients (2026-11-30)](2026-11-30-perf-10-b39-50k-25s-25clients.md) — no memory-pressure errors, but 10,904 offers are rejected and p99 is 13.7 s.
- [PERF-10 B39 50-KiB response at 25/s with 100 clients (2026-11-30)](2026-11-30-perf-10-b39-50k-25s-100clients.md) — p99 rises to 98.0 s and 129 failures report `HOST_MEMORY_PRESSURE`.
- [PERF-10 B39 10-KiB response at 25/s with 100 clients (2026-11-30)](2026-11-30-perf-10-b39-10k-25s-100clients.md) — p99 rises to 79.6 s without memory-pressure errors.
- [PERF-10 B39 10-KiB response at 50/s (2026-11-30)](2026-11-30-perf-10-b39-10k-50s.md) — actual rate falls to 39.46/s, 22,457 offers are rejected, and p99 is 35.1 s.
- [PERF-10 B39 120-node 10-KiB cell at 100/s (2026-11-30)](2026-11-30-perf-10-b39-120n-10k-100s-repeats.md) — three runs reach only 64.46/s actual offers and 1.72/s success throughput; p99 overhead is 83.91 s median.
- [Tenant record conflicts and the 120-node 30-minute cell (2026-12-05)](2026-12-05-perf-12-tenant-record-conflicts-and-120n-gate.md) — overload `EXECUTION_CONFLICT` errors come from the per-organization tenant record; a backoff cuts them to 0–1 per 10-minute 100/s cell with no measured cost at 50/s; the 120-node cell at 10/s passes memory and stability but fails p99 at 1.69 s.
- [Per-pod gate, 120-node cell and overload conflicts (2026-12-05)](2026-12-05-perf-12-per-pod-gate-and-120n.md) — the compact cell passes every per-pod gate at 50/s for 1,800 seconds; the 120-node cell stays CPU-bound at about 12.5 successes/s; overload `EXECUTION_CONFLICT` errors are exhausted CAS retries returned as HTTP 400.
- [PERF-12 WP8 HTTP destination limits on the compact cell (2026-12-05)](2026-12-05-perf-12-wp8-http-destination-compact-knee.md) — clean 10-minute 4-vCPU cells: with no spacing and 64 concurrent requests per destination, 25/s and 50/s complete every request with p99 26 and 23 ms; 100/s is CPU-bound at 83.5 successes/s.
- [PERF-15 WP1 worker-slot occupancy attribution (2026-12-02)](2026-12-02-perf-15-wp1-occupancy.md) — a 50-execution candidate probe attributes 60.98% of slot interval to external waits; the raw report was removed by `cargo clean`, so only the preserved summary remains.
- [PERF-15 WP8 sustained B39 load (2026-12-02)](2026-12-02-perf-15-wp8-sustained-load.md) — the 25/s attempt is rejected because its closed-loop client pool and offer clock cannot sustain the requested rate; the 10/s, 1,800-second candidate qualification passes all local gates, with a clean committed-source rerun pending in CI.
- [PERF-15 WP2 worker permit release on the B39 120-node cell (2026-12-01)](2026-12-01-perf-15-wp2-worker-permit-release.md) — with 16 workers, WP2 reaches 11.952 successes/s and 2.91-s p99 (6.437/s and 4.39 s before), matching a 64-worker Host, but rejected starts (`ADAPTER_FAILED`) rise to 11.2% against 3.5%; they came from the global stateless cleanup start gate, and after its fix no admitted execution fails (11.578/s, 3.32-s p99).
- [PERF-12 WP8 queue wait and worker slots without HTTP destination spacing (2026-12-01)](2026-12-01-perf-12-wp8-worker-slots-b39-120n.md) — the remaining 468-ms queue wait comes from 16 worker slots held during HTTP I/O; 64 workers reach 13.537 successes/s and 2.26-s p99 at 3.64 of 4 cores.
- [PERF-12 WP8 B39 120-node cell without HTTP destination spacing (2026-12-01)](2026-12-01-perf-12-wp8-http-destination-limits-b39-120n.md) — setting `requestsPerSecond: 0` through `flektor-http` provider settings raises success throughput 65% (3.866/s to 6.372/s) and cuts p99 to 4.45 s; 64 concurrent adds 1%, and the 25-client closed loop now bounds the cell.
- [PERF-12 WP8 queue wait and HTTP destination spacing (2026-11-30)](2026-11-30-perf-12-wp8-http-destination-spacing.md) — activations wait about 1 s in the queue because each HTTP call waits about 90 ms for the provider's fixed 10-ms per-origin spacing; B39 uses one origin and the limit is not configurable.
- [PERF-12 WP8 stage timers under load (2026-11-30)](2026-11-30-perf-12-wp8-stage-timers-under-load.md) — engine stage time per execution is unchanged under load while latency rises from 0.40 s to 6.1 s; earlier stage runs included the SDK `testing` journal.
- [PERF-12 WP8 off-CPU profile under load (2026-11-30)](2026-11-30-perf-12-wp8-offcpu-profile.md) — Tokio workers are parked with no ready task 91% of the time and the cell gives the same 4.0 successes/s with 1-ms external latency; an asynchronous wait lets about one execution progress at a time.
- [PERF-12 WP8 scoped state and bound search (2026-11-30)](2026-11-30-perf-12-wp8-scoped-state-and-bound-search.md) — grouping volatile state by scope leaves throughput unchanged (3.742/s); 16–64 workers give 3.78–4.04/s at about one core used, so the remaining wait is not CPU, worker slots, or the HTTP destination limit.
- [PERF-12 WP9 B39 120-node cell with jemalloc (2026-11-30)](2026-11-30-perf-12-wp9-jemalloc-b39-120n.md) — `tikv-jemallocator` as the global allocator raises success throughput 41% (3.866/s) and cuts CPU per execution 69% and p99 overhead to 7.4 s; peak RSS rises 11%.
- [PERF-12 WP9 allocator comparison (2026-11-30)](2026-11-30-perf-12-wp9-allocator-comparison.md) — preloaded jemalloc cuts container CPU per execution 58–65% at 40–160 nodes and mimalloc 46–52%; jemalloc has the best throughput and p99 at 120–160 nodes with RSS within 8% of glibc.
- [PERF-12 B39 120-node container profile and allocator A/B (2026-11-30)](2026-11-30-perf-12-b39-120n-container-profile.md) — glibc malloc dominates container CPU; a jemalloc preload cuts CPU per execution 62% (0.883 s to 0.334 s) and raises throughput 34%, after which shared-state waits bound latency.
- [PERF-12 B39 120-node load profile on the host (2026-11-30)](2026-11-30-perf-12-b39-120n-load-profile.md) — with 25 executions in flight the host uses under 2.2 of 18 cores and 16 or 72 workers give the same 3.65 successes/s; blocked time concentrates on the global `VolatileStateStore` mutex and the per-tenant quota record.
- [PERF-12 WP7 B39 120-node container cell (2026-11-30)](2026-11-30-perf-12-wp7-b39-120n-container.md) — single 4-vCPU run after WP7: 2.734 successes/s (2.480/s before) and CPU per execution down 19%, with 2.74 of 4 cores used; p99 overhead stays at 13.2 s.
- [PERF-12 WP7 compiled redaction plan per definition (2026-11-30)](2026-11-30-perf-12-wp7-redaction-plan-cache.md) — sequential before/after runs on the macOS host: CPU per execution falls 43% at 120 nodes and 50% at 160, and the CPU slope falls from 1.60 to 1.32.
- [PERF-12 WP1 B39 stage attribution (2026-11-30)](2026-11-30-perf-12-wp1-stage-attribution.md) — sequential 40–160-node runs on the macOS host: CPU per execution grows with `k = 1.64`, redaction plan building is 34% of CPU at 120 nodes (`k ≈ 2`), and an execution allocates 1.3 GiB in 10.3 M blocks at 120 nodes.
- [PERF-10 WP8 Host tuning sweeps (2026-11-30)](2026-11-30-perf-10-wp8-host-tuning-sweeps.md) — single 120-node runs at 4 vCPU: worker concurrency 32–128 lowers throughput (2.480/s at 16 to 0.900/s at 128) with about 3 of 4 cores used; a 1-GiB retained-payload budget removes the 100-KiB `HOST_MEMORY_PRESSURE` failures at about 2.1 GiB RSS.
- [PERF-10 B39 40 nodes, 10-KiB response at 25/s (2026-11-30)](2026-11-30-perf-10-b39-40n-10k-25s.md) — throughput is 10.83/s with 2.32-s p99 overhead; the workload remains overloaded.
- [PERF-10 B39 40-node repeated cell (2026-11-30)](2026-11-30-perf-10-b39-40n-10k-25s-repeats.md) — three clean 4-vCPU runs confirm 10.955/s median throughput and 2.29-s median p99 overhead.
- [PERF-10 B39 80 nodes, 10-KiB response at 25/s (2026-11-30)](2026-11-30-perf-10-b39-80n-10k-25s.md) — throughput is 4.51/s and p99 overhead is 5.82 s; the workload remains overloaded.
- [PERF-10 B39 80-node repeated cell (2026-11-30)](2026-11-30-perf-10-b39-80n-10k-25s-repeats.md) — three clean 4-vCPU runs confirm 4.516/s median throughput and 6.20-s median p99 overhead.
- [PERF-10 B39 160 nodes, 10-KiB response at 25/s (2026-11-30)](2026-11-30-perf-10-b39-160n-10k-25s.md) — throughput falls to 1.62/s and p99 overhead reaches 21.43 s; the workload remains overloaded.
- [PERF-10 B39 160-node repeated cell (2026-11-30)](2026-11-30-perf-10-b39-160n-10k-25s-repeats.md) — three clean 4-vCPU runs confirm 1.659/s median throughput and 22.12-s median p99 overhead.
- [TEN-00 Host-per-tenant measurement (2026-11-23)](2026-11-23-ten-00-host-per-tenant.md) — local debug-build observation: 49,568 KiB RSS, 19 threads, and 3 PostgreSQL sessions after 30 and 60 seconds idle; clean Linux release sizing remains pending.
- [AUTH-03 B29 offline semantic validation (2026-11-22)](2026-11-22-auth-03-semantic-validation.md) — 4,096 nodes measured at p50 4.100 ms and p95 4.388 ms; the separate DHAT run records 8,880,913 allocated bytes in 92,747 blocks. B29 has no threshold or before sample.
- [AUTH-00 two-model authoring baseline (2026-12-11)](2026-12-11-auth-00-two-model-baseline.md) — both local models evaluated the full 100-task corpus; per-level validity, behavior and policy rates, diagnostic classes, token counts, and latency are recorded without a pass-rate gate.
- [AUTH-00 original baseline attempt (2026-11-22)](2026-11-22-auth-00-authoring-baseline.md) — historical record of the initial local-runtime blockers; superseded by the completed 2026-12-11 session.

- [DEV-00 Windows D17 current-head rerun (2026-11-18)](2026-11-18-dev-loop-windows-d17.md) — D17 passed in 150.118 s on clean commit `f9c2fbc`; both SDK packages assembled with the same counts as the prior clean run.
- [DEV-00 Windows D17 revalidation (2026-11-17)](2026-11-17-dev-loop-windows-d17.md) — D17 passed in 147.732 s on clean commit `9fe9bac1`; assembly produced both SDK packages.
- [DEV-00 Windows development-loop baseline (2026-11-16)](2026-11-16-dev-loop-windows.md) — D01-D13 measured on a clean worktree; D14/D15 stop on the Windows SDK assembly failure, D16 remains pending on an existing CI run, and D17's include paths are redacted by the assembler error type.
- [DEV-04 baseline and X1 rust-lld (2026-11-17)](2026-11-17-dev04-baseline.md) — D03/D10 before timings and Windows `rust-lld` treatment; X1 is rejected below 15%.
- [DEV-04 X2 baseline and line-tables profile (2026-11-17)](2026-11-17-dev04-x2-baseline.md) — matched D01/D03/D10 baseline and `line-tables-only`; treatment is rejected because gains miss the common threshold.
- [DEV-04 X2 debug-zero profile (2026-11-17)](2026-11-17-dev04-x2-debug-zero.md) — D10 improves 20.8%, but D01/D03 do not; treatment is rejected.
- [DEV-04 X2 D01 baseline (2026-11-17)](2026-11-17-dev04-x2-baseline-d01.md) — separate cold D01 baseline for the X2 treatments.
- [DEV-04 X2 line-tables baseline (2026-11-17)](2026-11-17-dev04-x2-line-tables.md) — matched D01/D03/D10 results for the line-tables treatment; rejected.
- [DEV-04 X3 baseline (2026-11-17)](2026-11-17-dev04-x3-baseline.md) — D03/D04 owner-check baseline before incremental compilation was disabled.
- [DEV-04 X3 incremental-off treatment (2026-11-17)](2026-11-17-dev04-x3-incremental-off.md) — D03 regressed beyond the allowed 25%; treatment is rejected.
- [DEV-04 X4 SDK target grouping (2026-11-17)](2026-11-17-dev04-x4-windows.md) — grouped candidates preserve six tests but cold D10 improves only 0.5%; treatment is rejected.
- [DEV-04 X5 Windows test parallelism (2026-11-17)](2026-11-17-dev04-x5-windows.md) — the 1,551-test Host API suite passed 20/20 at 1, 2, 4, and 8 threads; four threads were adopted for that family.
- [DEV-04 X6 Windows cargo-nextest (2026-11-17)](2026-11-17-dev04-x6-windows.md) — nextest passed D12 with equal counts but was slower; full SDK runner parity is unavailable because both runners stop at SDK test compilation errors.
- [DEV-04 X7 Windows sccache (2026-11-17)](2026-11-17-dev04-x7-windows.md) — cold/warm D01 produced no Rust cache hits; D03 with incremental off improved locally, but D01 missed the adoption threshold and CI D16 remains pending.
- [DEV-04 X8 Windows Host API feature alignment (2026-11-17)](2026-11-17-dev04-x8-windows.md) — the aligned D01+D05 command set was 11.3% slower and was rejected.
- [DEV-04 X9 Windows Cargo job count and memory (2026-11-17)](2026-11-17-dev04-x9-windows.md) — jobs 4/8/16 showed no 15% improvement; sampled process-tree working set peaked at 6.74 GiB.
- [DEV-05 Phase 1 Windows disk inventory (2026-11-16)](2026-11-16-dev-05-windows.md) — the checkout inventory matches an independent PowerShell sum within 0.1%; the junction test passes and nested Cargo output routes externally. The Windows scripts suite and full check were attempted; Linux/WSL2 validation remains pending.
- [DEV-05 Phase 2 gate snapshot (2026-11-17)](2026-11-17-dev-05-phase2-gate.md) — a Windows refresh after `cargo clean` records an empty checkout target and 78.24 GiB free; the two-week gate is not met.
- [PERF-00 Windows baseline (2026-11-16)](2026-11-16-perf-00-windows.md) — 67 timing rows, nine
  PostgreSQL measurements, 23 allocation profiles, segmented B12 for 4,096 mapping nodes, and
  Bun B27; B28 release artifact sizes remain pending on CI.
- [PERF-01 Windows after measurements (2026-11-16)](2026-11-16-perf-01-windows.md) — B01-B06
  were rerun on the clean implementation commit; B02, B04, B05 and B06 meet their measured targets,
  B03 is rejected from its before slope, and B01 misses its allocation-reduction target.
- [PERF-02 Windows after measurements (2026-11-16)](2026-11-16-perf-02-windows.md) — B12-B16; B14/B15 event bytes/B16 meet target, while B12
  latency/allocation and B13 WP4b allocation targets are recorded as misses.
- [PERF-03 Windows after measurements (2026-11-17)](2026-11-17-perf-03-windows.md) — B08/B10 timing and B08 allocation targets pass; B09 `append_from` is linear, while `append` remains quadratic-like. Windows API generation/full checks stop at D17; generated artifacts also report a registry mismatch. Linux API snapshots and checks remain pending.
- [PERF-04 Windows after measurements (2026-11-16)](2026-11-16-perf-04-windows.md) — B18 meets its timing and allocation targets; B17's process-wide allocation profile does not meet its target, and B19 is rejected because its before lane uses `CountingRecorder` instead of the OTLP recorder.
- [PERF-05 Windows after session (2026-11-16)](2026-11-16-perf-05-windows.md) — B23 improves at batch sizes 64 and 1,000; B20/B22 after timing and B21's matched 1 ms latency comparison remain pending because the installed `protoc.exe` cannot start.
- [PERF-06 Windows measurements (2026-11-16)](2026-11-16-perf-06-windows.md) — B24 is rejected at `k=1.68`; the supplemental B27 UTF-8/JSON comparison records zero encoded bytes after rejection. B25/B26, resolver allocations, and DataFrame digest timing remain pending because `protoc.exe` exits with Windows error 623.
- [CAP-00 Windows capacity measurements (2026-11-17)](2026-11-17-cap-00-windows.md) — the timeline lane is linear or better over 100–49,999 entries (`k=0.971`), with the standard 100–10,000 range at `k=0.944`; PostgreSQL backlog observations are recorded at 1, 64, and 1,000 pending rows.
- [PERF-07 Windows host artifacts (2026-11-17)](2026-11-17-perf-07-windows.md) — Windows bridge and CLI raw binaries and the bridge `opt-level="s"` experiment were measured; assembler, Wasm tooling, npm package, and CLI composition blockers are recorded.
- [PERF-07 Windows authoring profile (2026-11-17)](2026-11-17-perf-07-authoring-windows.md) — `authoring` resolves 123 unique packages versus 199 for `graph` (38.19% fewer); both fixture parity tests pass, while all-features OpenSSL and D17 assembly checks remain blocked.
- [MATH-00 Windows decimal math (2026-11-19)](2026-11-19-math00-windows.md) — release fast/wide timing and separate DHAT runs; both decimal evaluation lanes allocate zero bytes after compilation. The temporary clean worktree required a compile-only `BatchRecovery*` reexport correction, documented in the session.
- [EVO-00 Windows pin validation (2026-11-18)](2026-11-18-evo-00-pin-validation-windows.md) — the required schema-compatibility proof adds 0.906 μs per validation on average; the RFC defines no latency threshold.
- [EVO-01 Windows projection write cost (2026-11-18)](2026-11-18-evo-01-windows.md) — matched PostgreSQL visibility_commit runs show no consistent p50 regression across 100–10,000 executions; no secondary pin index was added.
- [EXPR-00 Windows baseline (2026-11-19)](2026-11-19-expr-00-windows.md) — clean baseline B01-B06 timings and DHAT allocation totals; WP8 after measurements are deferred under the session performance scope, with no after result or performance claim.
- [PERF-19 WP3 and WP6 microbenchmarks (2026-12-06)](2026-12-06-perf-19-wp3-wp6-microbenchmarks.md) — canonical digest costs 110 µs at 100 rules and 12.9 ms at 10,000 rules (owner decision still gated); the redaction key scan costs 18 ns per key with default names, so no change.
- [PERF-19 WP1 and WP5 (2026-12-06)](2026-12-06-perf-19-wp1-wp5-linker-and-broker-select.md) — Wasm linker construction costs 0.9 µs per call and broker selection 15 µs at 256 workers with a 64 KiB task; neither is material.
- [PERF-19 WP2, WP4 and remaining WP6 (2026-12-06)](2026-12-06-perf-19-wp2-wp4-wp6-remaining.md) — SQL DSN parsing costs 3.8 µs, warm validation 0.8–0.9 µs at 128 schemas, a plan cache hit 53 ns, and HTTP labels 38 ns; none is material.
- [PERF-19 WP2 remote secret resolution (2026-12-13)](2026-12-13-perf-19-wp2-remote-secret-resolution.md) — a warm Vault resolution costs 174 to 179 µs at p50, but connectors read secrets through the synchronous, preloaded resolver, so no remote round trip reaches the per-query SQL path; WP2 adds no cache.
- [PERF-12 WP11 Host CPU split (2026-12-06)](2026-12-06-perf-12-wp11-host-cpu-split.md) — the fixture and the client call layer are 1.4% (120 nodes, 0.197 CPU-s per execution) and 3.7% (compact) of CPU; the rest runs in the Host runtime including its loopback Worker, so Host-only CPU is bounded but not isolated.
- [PERF-12 WP10 wakeup count and WP11 sizing bound (2026-12-14)](2026-12-14-perf-12-wp10-wp11-closure.md) — the source-backed in-memory monitor path has at most one terminal wakeup; WP11's client-adjusted CPU figures give an upper bound and sizing arithmetic, not measured capacity.
- [Telemetry and storage volume baseline (2026-12-14)](2026-12-14-telemetry-storage-volume-baseline.md) — with real lease and acknowledgement of every job, purge still retains the execution because of undelivered execution outbox copies; journal-to-view stored ratio of 26–155 at 50–200 transitions, compressible against incompressible payloads, and dead tuple and WAL bytes; one dirty-tree run.
- [OPS-02 telemetry volume (2026-12-15)](2026-12-15-ops-02-telemetry-volume.md) — record counts and encoded bytes by scenario, event kind, profile, and storage composition.
- [PERF-12 WP11 aarch64 CPU guard reference (2026-12-14)](2026-12-14-perf-12-wp11-cpu-guard.md) — one dirty-tree 4-vCPU B39 reference run passes the 20% CPU guard with 1,800 successes; it is not an isolated Host CPU measurement or capacity evidence.
- [PERF-12 WP11 attribution and WP12 first change (2026-12-06)](2026-12-06-perf-12-wp11-wp12-attribution-and-base-drop.md) — transport and client are about 1% of on-CPU samples; the Timeline copy is 8.5%; dropping the transition base before the store commit showed no CPU effect distinguishable from noise in four interleaved cells (1.2% apart; earlier 5.6–9.2% was drift); the wider differential test is still pending.
- [PERF-12 WP12 allocated bytes (2026-12-06)](2026-12-06-perf-12-wp12-allocated-bytes.md) — a counting allocator shows the transition-base drop lowers bytes allocated per execution by 2.5% at 40 nodes and 6.0% at 120 nodes (about 49 MB), repeats within 0.5%; no CPU claim.
- [PERF-18 WP1 commit shape (2026-12-06)](2026-12-06-perf-18-wp1-commit-shape.md) — a plain durable commit issues 10 PostgreSQL statements, fencing adds 1 and one visibility attribute adds 6; database time is about 14% of wall time per commit; the durable Host claim-renewal count is in the next record.
- [PERF-18 WP1 claim renewals (2026-12-06)](2026-12-06-perf-18-wp1-claim-renewals.md) — one claim renewal per activation in a durable 40-node chain (2 of about 10 statements); runs with two or more concurrent executions stall for the 60 s job lease in the harness.
- [PERF-18 WP3 definition parse (2026-12-13)](2026-12-13-perf-18-wp3-definition-parse.md) — parsing a stored PERF-10 definition costs 0.14 ms at 40 nodes and 0.41 ms at 160 nodes per PostgreSQL view load, 5% to 16% of a plain commit; a parsed-definition cache hit replaces it with a byte comparison of about 1 µs.
- [PERF-14 allocation count noise (2026-12-07)](2026-12-07-perf-14-allocation-count-noise.md) — allocation counts differ by at most 0.67% between runs; growth exponent 1.47–1.56 between 40 and 120 nodes.
- [PERF-16 WP1 in-process lane (2026-12-07)](2026-12-07-perf-16-wp1-in-process-lane.md) — the B39 graph runs through the in-process kernel at 40 and 120 nodes; no Host comparison because the Host lane fails to start on `dev`.
- [PERF-12 WP5 accounted payload bytes (2026-12-12)](2026-12-12-perf-12-wp5-accounted-payload-bytes.md) — storing the bytes charged per view and queued job shortens the B39 store commit stage by 10–21% in interleaved cells; CPU per execution does not change beyond noise; both builds dirty, clean rerun open.
- [PERF-12 WP9 allocator PERF-08 lanes (2026-12-14)](2026-12-14-perf-12-wp9-allocator-perf08-lanes.md) — at 10/s, jemalloc lowered CPU per success and p99 in all six 10/20/40-node by 1/64-KiB cells; 600 requests per cell completed without errors or client drops, with peak RSS at most 50 MiB higher.
- [PERF-12 WP5 incremental payload accounting (2026-12-14)](2026-12-14-perf-12-wp5-incremental-payload-accounting.md) — two interleaved B39 repetitions at 120 nodes/50 KiB showed no measurable throughput or CPU-per-success gain; the step-2 candidate was rejected and removed.
- [PERF-12 WP2 shared commit handle (2026-12-14)](2026-12-14-perf-12-wp2-shared-commit-handle.md) — interleaved B39 repetitions showed 9.35% lower throughput and 10.87% higher CPU per success; the candidate was rejected and removed.
- [PERF-12 WP13 delivery view read (2026-12-12)](2026-12-12-perf-12-wp13-delivery-view-read.md) — reading only status, definition, and deployment pin around each job shortens the B39 store load stage by 33–41% and lowers CPU per execution by 11–15% at 120 nodes in interleaved cells; candidate uncommitted when measured.
- [PERF-12 WP13 step 2 claim and monitor reads (2026-12-12)](2026-12-12-perf-12-wp13-claim-and-monitor-reads.md) — claiming from the view `handle_job` loaded and reading only status in the terminal monitor shortens the B39 store load stage by 45% and the claim stage by about 40% at 120 nodes; CPU per execution unchanged beyond noise at 120 nodes.
- [B39 120-node container remeasure (2026-12-12)](2026-12-12-b39-120n-container-remeasure.md) — clean interleaved 4-vCPU rerun of the December PERF-12 work: no errors, peak RSS 8–9% lower and total CPU 2–4% lower, throughput change within noise; also records the B39 harness defect that ignored HTTP destination limits after ARCH-01.
- [PERF-20 WP1 tenant record contention (2026-12-12)](2026-12-12-perf-20-wp1-tenant-record-contention.md) — on the volatile store, one tenant record update costs 3.6 µs empty, 0.94 ms at 1,000 and 13 ms at 10,000 in-flight executions; added workers lower throughput and every concurrent cell exhausts some CAS retries.
- [PERF-20 WP2 split tenant layout (2026-12-13)](2026-12-13-perf-20-wp2-split-tenant-layout.md) — on the volatile store, the split layout exhausts no retries and writes about 250 bytes per update at any in-flight count, about 12–17 times the baseline throughput at 1,000 and 10,000 in flight with 64 workers; on PostgreSQL, conflicts fall from 25–30 to about 3.7 attempts per update at 64 workers, and an empty organization's single update is slower (248 against 395 per second).
- [EMB-01 WP4 session transport (2026-12-13)](2026-12-13-emb-01-wp4-session-transport.md) — serving a managed Rust session's Host in memory saves about 0.27 ms and 29 KB to 35 KB per SDK call against the loopback listeners: registration 25% and a snapshot about 50% faster at p50, a single-node run 1.6–2.0% faster because about 13.5 ms of it is outside the transport.
- [PERF-21 stress baseline (2026-12-15)](2026-12-15-perf-21-stress-baseline.md) — two rounds of the
  ramp, soak, spike, and fault profiles at 40 and 120 nodes on the volatile store; the reference for
  stress comparisons, with the durable profiles still open.
- [PERF-14 allocation gate baseline (2026-12-15)](2026-12-15-perf-14-allocation-gate-baseline.md) —
  blocks and bytes per execution of the sequential stage lane at 40, 80 and 160 nodes, with the
  growth exponents the gate checks.
- [PERF-21 WP1 workflow-size curve (2026-12-15)](2026-12-15-perf-21-wp1-workflow-size-curve.md) —
  CPU, allocation and stage attribution from 40 to 1000 nodes, with fitted exponents and the
  B39 container cell.
- [PERF-21 WP2 join-width curve (2026-12-15)](2026-12-15-perf-21-wp2-join-width-curve.md) — an
  `All` join of 10, 100 and 1000 branches: readiness counters are linear in the width and the
  super-linear time is in the persist phase.
- [PERF-21 WP4 delayed-job curve (2026-12-15)](2026-12-15-perf-21-wp4-delayed-job-curve.md) —
  receive latency of the volatile queue with 0, 10 000 and 100 000 delayed jobs: linear in the
  delayed count, about 8.8 ms per receive at 100 000.
- [PERF-21 WP5 allocation slope guard (2026-12-15)](2026-12-15-perf-21-wp5-slope-guard.md) —
  the PERF-14 gate re-baselined at 40, 80, 160 and 320 nodes, with the 40 to 320 exponent as the
  guarded slope.
- [PERF-22 WP1 state-store mutation baseline (2026-12-15)](2026-12-15-perf-22-wp1-state-mutation-baseline.md)
  — updates per second at 0, 1 000 and 10 000 in flight on the volatile and PostgreSQL stores, and the
  consumer inventory of `StateStorePort::apply`.
- [PERF-22 `apply_touched` on the volatile and PostgreSQL stores (2026-12-15)](2026-12-15-perf-22-wp2-wp4-touched-mutation.md)
  — volatile 10 000 in flight from 366 to 121 149 updates per second with one worker; PostgreSQL from
  67 to 231, slope reduced from 84% to 38%.
- [PERF-18 WP5 gate, commit cost against history length (2026-12-15)](2026-12-15-perf-18-wp5-gate-history-length.md)
  — commit shape at 512 and 2 048 commits: event bytes grow 5.9 times but the event insert stays under
  6% of a commit, so the WP5 gate is not met.
- [PERF-20 validation, compact cells (2026-12-15)](2026-12-15-perf-20-validation-compact-cells.md)
  — compact 50/s and 100/s cells, head against the pre-split tree: no `EXECUTION_CONFLICT` at 100/s
  and no regression at 50/s.
- [PERF-13 gate, completion-reducer terms at 320 and 1,000 nodes (2026-12-15)](2026-12-15-perf-13-gate-320-1000-nodes.md)
  — the terms are 4.2% of on-CPU samples at 320 nodes and 7.4% at 1,000, so the 5% gate is met at 1,000 only.
- [PERF-13 WP5, borrowed output-reference walk and O(1) initial planner index (2026-12-15)](2026-12-15-perf-13-wp5-reference-walk-and-index.md)
  — planner construction falls 88–94%, `prepare` 18% and CPU per execution 5% at 1,000 nodes.
- [PERF-23 WP5, due-time index in the volatile job queue (2026-12-16)](2026-12-16-perf-23-wp5-due-time-index.md)
  — a receive costs 0.33 µs instead of 8.5 ms at 100,000 delayed jobs; enqueueing a delayed job costs up to 26% more.
- [PERF-17 kernel short suite and the snapshot hypothesis (2026-12-16)](2026-12-16-perf-17-kernel-short-suite.md)
  — Rust baseline in 4.8 s; node-scoped input snapshots cut kernel run time 20–28% at 50–200 nodes.
- [PERF-16 WP1 gate, in-process runner against the Host (2026-12-16)](2026-12-16-perf-16-wp1-gate.md)
  — in-process CPU is 0.98 of the Host's at 120 nodes (gate 0.25); the RFC closes.
- [PERF-23 gate for WP1–WP4 and WP6 (2026-12-16)](2026-12-16-perf-23-gate-wp1-wp4-wp6.md)
  — every term is 0.00–0.28% of on-CPU samples at 320 and 1,000 nodes; the work packages are rejected.
- [PERF-21 WP3 in-flight curve end to end (2026-12-16)](2026-12-16-perf-21-wp3-inflight-curve.md)
  — admission cost is flat from 0 to 30,000 held executions on the volatile store.
- [PERF-24 WP1, fixed cost per activation at 120 nodes (2026-12-16)](2026-12-16-perf-24-wp1-fixed-activation-cost.md)
  — 70% of activations are pure; the operator is 4.3% of on-CPU samples; the upper-bound saving of inlining is 24–38%.
- [PERF-21 durable B39 lane, restart hook and first durable ramp (2026-12-16)](2026-12-16-perf-21-durable-b39.md)
  — the lane composes a PostgreSQL Host and restarts it mid-window; no sustainable rate at or above 5/s for 40 nodes.
- [PERF-21 why the durable B39 lane does not scale with concurrency (2026-12-16)](2026-12-16-perf-21-durable-concurrency-limit.md)
  — one tenant-state row lock taken twice per node caps the lane at about 0.7 executions/s; the whole-view load and rewrite is the second limit.
- [PERF-21 `faults-durable` at 40 nodes (2026-12-16)](2026-12-16-perf-21-faults-durable.md)
  — 600 s at a manual 1/s with injected faults and a mid-run restart: 600 admitted, 600 terminal exactly once, 0 duplicated, 0 missing.
- [PERF-25 WP1, fan-out with a join (2026-12-17)](2026-12-17-perf-25-wp1-fan-out-with-join.md)
  — journal 9.8 and 30.6 times the final view at fan-out 8 and 32 through a Host.
- [PERF-24 WP3 and WP4, inlined pure successors on PostgreSQL (2026-12-17)](2026-12-17-perf-24-wp3-wp4-inline-chain.md)
  — CPU per execution −43% and engine overhead −44% at 120 nodes; 1,800 differential comparisons with no mismatch.
- [PERF-25 WP1, storage growth by transitions, payload size, and compressibility (2026-12-16)](2026-12-16-perf-25-wp1-storage-growth-matrix.md)
  — journal grows with the square of the transitions (81x the final view at 160 x 16 KiB incompressible); dead tuples match the journal.
- [PERF-25 WP3, share of the duplicated view fields (2026-12-16)](2026-12-16-perf-25-wp3-view-field-share.md)
  — dropping the duplicated fields saves 8.4% of the journal and 23% of the final view (about 4 to 5% of an execution); not adopted.
- [PERF-25 WP1 (partial), bytes per execution of the B39 workflow (2026-12-16)](2026-12-16-perf-25-wp1-b39-bytes-per-execution.md)
  — the journal stores 28× the final view at 41 transitions and 70× at 121; `definition_json` is under 0.5% of an execution.
