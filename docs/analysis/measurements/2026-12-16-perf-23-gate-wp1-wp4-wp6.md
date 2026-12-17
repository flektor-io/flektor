# Measurement: PERF-23 gate for WP1–WP4 and WP6 at 320 and 1,000 nodes

- Commit: `6e0499b5a` for the analysis; the samples are the PERF-13 gate profiles taken at `46ad92043`
  with the macOS `sample` profiler on the `decision_load` host binary built with
  `CARGO_PROFILE_RELEASE_STRIP=none CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`
  (see the [PERF-13 gate record](2026-12-15-perf-13-gate-320-1000-nodes.md) for the command).
- Machine: Apple M5 Pro, macOS, native run, 320 and 1,000 nodes, 10-KiB responses.
- Method: inclusive share of the outermost matching frame divided by on-CPU samples (idle waits
  excluded), as in the PERF-13 gate.
- Phase: gate measurement (no before/after claim).

| Term (RFC WP) | Frame | 320 nodes | 1,000 nodes |
| --- | --- | ---: | ---: |
| Join readiness (WP1) | `trigger_satisfied` and readiness | 0.21% | 0.28% |
| Input-plan identity (WP2) | `resolve_values_with_function_resolution`, `dependency_names` | 0.09% | 0.04% |
| Compiled preconditions (WP3) | `failed_precondition` (any precondition frame at 1,000 nodes: 0.03%) | 0.00% | 0.00% |
| Values-only input resolution (WP4) | `resolve_input` | 0.08% | 0.05% |
| Indexed schema cache (WP6) | `CompiledSchemaCache` | 0.00% | 0.00% |

Every term is under 0.3% of on-CPU samples at both sizes, so none reaches the 5% bar used for the
PERF-13 terms, and together they are under 0.5%. The PERF-21 WP2 join curve already showed linear
readiness counters; the profile now shows that the readiness frames are a negligible share of the
1,000-node cell too.

Verdict: rejected by measurement for WP1, WP2, WP3, WP4, and WP6 on the B39 workload; no work package
started. A workload with joins wider than 1,000, thousands of distinct input shapes, or many distinct
schemas per execution could change this, and PERF-21 WP2 is the lane that would show it first.

Limits:

- B39 has no wide join and few distinct schemas, so the `CompiledSchemaCache` term is zero here and
  its cost for a schema-heavy workload is unmeasured.
- One profile per size; the samples predate the PERF-13 WP5 and PERF-23 WP5 changes, which do not
  touch these frames.
