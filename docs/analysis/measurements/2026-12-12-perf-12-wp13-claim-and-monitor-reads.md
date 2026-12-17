# Measurement: PERF-12 WP13 step 2 (claim and terminal monitor reads)

**Status:** Improved store load and claim stages, no CPU claim. A `Run`, `Compensate`, or
`ExtensionWake` job now claims from the view that `handle_job` has just loaded and validated, instead
of loading it again. A `Wake` job looks up its hook in that view too. The Host terminal result
monitor reads only the status until the execution is terminal. In two interleaved rounds per size,
the B39 store load stage is 45% shorter at 120 nodes and 54–57% shorter at 40 nodes. The claim stage
is 39–45% shorter at both sizes. Process CPU per execution does not change beyond noise at 120 nodes
and is 6–10% lower at 40 nodes.

## Source and environment

- Baseline: commit `a8d28739c` (WP13 step 1). Candidate: the same commit plus the change below,
  uncommitted when measured. Both binaries ran from a directory outside the repository, so the
  reports show `git.commit: null`.
- Toolchain, machine, features, workload, and command: as in the
  [step 1 record](2026-12-12-perf-12-wp13-delivery-view-read.md), with the cells interleaved as
  round 1 and 2 × 40 then 120 nodes × baseline then candidate.

## Change

- `Engine::claim_from` starts from a view the caller has just loaded. `handle_job` passes its
  snapshot when it committed nothing in between, that is, when it neither refreshed pins, paused
  for a pin error, nor cancelled for a cancelled parent. The claim's existing revision check reloads
  the view if another commit happened after that load, so a stale snapshot is never returned.
- `Orchestrator::load_status` (doc-hidden) authorizes as `load` does and reads the status through
  `load_delivery_view`. Unlike `load`, it does not validate execution pins.
- `FlektorRuntimeReadHandle::load_terminal_execution_with_invocation` reads the status first and
  loads the complete view only for a terminal execution. The terminal monitor uses it, so its full
  load and pin validation run once, at terminal. Injected load failures, retries, and the
  exhaustion path still apply to that full load.

## Results

Per execution, mean of 50 samples after 5 warmup executions.

| Nodes | Round | Build | Store load ms | Loaded timeline entries | Claim ms | Process CPU ms | End-to-end p50 ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 40 | 1 | baseline | 18.37 | 5,621 | 17.3 | 44.38 | 76.61 |
| 40 | 1 | candidate | 7.84 | 3,691 | 9.9 | 39.76 | 76.48 |
| 40 | 2 | baseline | 18.12 | 5,636 | 16.9 | 43.64 | 76.58 |
| 40 | 2 | candidate | 8.36 | 3,692 | 10.4 | 41.16 | 76.15 |
| 120 | 1 | baseline | 63.89 | 48,830 | 76.6 | 206.60 | 220.95 |
| 120 | 1 | candidate | 34.88 | 31,849 | 42.2 | 206.66 | 222.26 |
| 120 | 2 | baseline | 56.19 | 48,917 | 73.9 | 190.50 | 223.29 |
| 120 | 2 | candidate | 30.73 | 31,947 | 45.0 | 186.88 | 225.02 |

Loaded timeline entries fall by 35% at both sizes. The sequential stage lane does not separate the
monitor's share from the claim's. End-to-end latency is set by the fixed HTTP latency and does not
change.

Verdict: improved (store load and claim stages); CPU: no change distinguishable from noise at 120
nodes.

## Tests

- `claiming_from_a_current_preloaded_view_makes_no_store_load` and
  `claiming_from_a_stale_preloaded_view_reloads_the_stored_view` (`flektor-runtime`).
- `terminal_reads_return_the_full_view_only_for_a_terminal_execution` (`flektor-host`).
- The authorized worker operation inventory includes `load_status`, which fails closed like the
  other operations.
- The embedded Host monitor tests with injected load failures (transient, exhausted, and shutdown)
  pass unchanged in `flektor-sdk`. Totals: `flektor-runtime` 1,192, `flektor-host` 1,139 plus the
  new test run on its own, and `flektor-sdk` 478 tests passed.

## Limits

- Candidate measured uncommitted; native macOS only; no container or `decision_load` cell.
- `NodeRun::prepare` and the transition commit path still work from full views; WP2 and WP12 cover
  those.
