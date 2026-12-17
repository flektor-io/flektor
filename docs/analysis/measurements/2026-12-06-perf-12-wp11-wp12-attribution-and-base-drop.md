# Measurement: PERF-12 WP11 on-CPU attribution and WP12 first change (drop the transition base)

**Status:** Diagnostic. On a healthy native cell, the client call layer and the transport are about
1% of on-CPU samples; the remainder is Host work, split among connectors and plugins, the engine,
and hosting. `Timeline::push` and `extend` account for 8.5% of on-CPU samples in that cell, above the
5% gate in WP12. The first WP12 change (drop `transition_base` before the store commit) is implemented and its
CPU effect is not demonstrated: two non-interleaved cells showed 5.6% to 9.2% lower CPU per
successful execution, but four interleaved cells run later show a difference of about 1%, inside the
run-to-run range, so the earlier gap was machine drift. The
second WP12 step (a representation change) is not pursued here. A seeded unit test covers the delta
materialization; the wider differential test over fixture workflows and PERF-10 seeds is not done.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` (`dirty: true`: the harness changes
  recorded in the [WP11 split](2026-12-06-perf-12-wp11-host-cpu-split.md), the Host map and trace
  changes under PERF-12 WP10, and, for the candidate cells only, the change below)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile
- Container cells: `aarch64-unknown-linux-gnu`, Docker Desktop LinuxKit on an Apple M5 Pro, cgroup v2,
  4 vCPU and 8 GiB, features `decision-workflow,alloc-jemalloc`
- Native profiles: macOS on the same machine, release build with `strip = none` and
  `debug = line-tables-only` set through environment variables (not committed)
- Workload: 120 nodes, seed 39, 10,240-byte HTTP responses, 10 offers per second with 20 clients,
  HTTP destination concurrency 64 with spacing disabled, 2 `bench-client` threads, 30-second warmup
  and 180-second window, as in the WP11 record

## WP11: on-CPU attribution

The macOS `sample` tool ran for 30 seconds against the 120-node cell, and a script attributed each
leaf sample outside wait calls to the nearest owning crate layer on its stack (`flektor_runtime`,
application, domain, expressions and adapters as "engine"; `flektor_hosting`; connector and plugin
crates; hyper, h2, tonic, tower, and `flektor_transport` as "transport"; `flektor_sdk` as client).
Shared libraries such as serde_json and the allocator count toward their nearest caller.

| Run | Outcome | Engine | Connectors and plugins | Hosting | Transport | HTTP provider client | SDK client | `bench-client` on-CPU |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Native, 1 ms interval | overloaded: 357 of 888 offers rejected, p99 overhead 10.2 s | 54.7% | 32.6% | 11.9% | 0.3% | 0.3% | n/a | 74 samples |
| Native, 10 ms interval | healthy: 750 of 750 succeeded, 0 errors | 38.7% | 43.7% | 16.2% | 0.4% | 0.6% | n/a | 12 samples |

Shares are of on-CPU samples in the Tokio worker threads. The first run is kept as a failed cell: it
was saturated, so its mix reflects lock waits (most samples were in `__psynch_mutexwait`) and should
not be used. The healthy run's CPU per successful execution was 0.246 CPU-s (native macOS, not
comparable to the container figures).

Reading: the loopback transport and the client call layer are about 1% of CPU, so the container
figures of 0.197 CPU-s per execution are, to within that, Host work. The Host's share by layer is
workload dependent: connectors and plugins are the largest slice in the healthy run.

## WP12: Timeline copy share

In the healthy native run, on-CPU samples with `Timeline::push` or `extend` on the stack were 574 of
6,748 (8.51%), and 557 (8.25%) had a `make_mut`, clone, or `to_vec` below them. The overloaded run
gave 4.71%, but its samples were dominated by lock waits and are not used for the gate. The gate
(over 5% of Host-only CPU) is met by the healthy run.

## WP12 first change

`commit_with_lane` now passes `transition_base` to `commit_mutation` by value, which drops it right
after `TransitionDelta::from_transition` and before `commit_delta`. The incident derivation and the
timeline diff already finish before that point, and `from_transition` does not retain the base, so
the stored view's `Arc` of the timeline is unique when `materialize_owned_recoverable_move` extends
it unless a concurrent reader holds a clone. The first copy, made when the transition appends to the
working view, remains.

| Cell | Revision | Successes | Errors | Parent CPU-s per execution | cgroup CPU-s per execution | Engine overhead p50 / p99 | RSS peak |
|---|---|---:|---:|---:|---:|---:|---:|
| Baseline, clients on main runtime | without the change | 1,800 | 0 | 0.1989 | 0.2002 | 35.9 / 61.7 ms | 1,167 MB |
| Baseline, 2 client threads | without the change | 1,800 | 0 | 0.1970 | 0.1986 | 35.3 / 56.8 ms | 1,183 MB |
| Candidate 1, 2 client threads | with the change | 1,800 | 0 | 0.1859 | 0.1871 | 34.2 / 54.8 ms | 1,204 MB |
| Candidate 2, 2 client threads | with the change | 1,800 | 0 | 0.1805 | 0.1816 | 32.9 / 53.3 ms | 1,201 MB |

Against the two-client-thread baseline (0.1970), the candidates are 5.6% and 8.4% lower in parent
CPU per execution; against the other baseline (0.1989) they are 6.5% and 9.2% lower. No cell rejected
a request or returned an error.

These four cells ran one after another on a drifting machine and are superseded by the interleaved
cells below.

### Interleaved repeat

Same image recipe and command, run in the order baseline, candidate, baseline, candidate, with the
change reverted and reapplied between runs (the container image was rebuilt each time).

| Order | Revision | Successes | Errors | Parent CPU-s per execution | Engine overhead p50 / p99 | RSS peak |
|---:|---|---:|---:|---:|---:|---:|
| 1 | without the change | 1,800 | 0 | 0.2453 | 42.5 / 73.0 ms | 1,192 MB |
| 2 | with the change | 1,800 | 0 | 0.2303 | 41.7 / 66.7 ms | 1,180 MB |
| 3 | without the change | 1,800 | 0 | 0.2378 | 41.1 / 69.1 ms | 1,175 MB |
| 4 | with the change | 1,800 | 0 | 0.2468 | 44.3 / 71.8 ms | 1,198 MB |

The two baselines average 0.2416 and the two candidates 0.2386, a difference of 1.2% with a spread
between runs of the same revision of 3.1% (baseline) and 6.9% (candidate). The change shows no CPU
effect distinguishable from noise at this cell. Absolute CPU is also 20% to 25% higher than in the
earlier cells, which shows how much the machine state alone moves the figure. The change is kept
because it removes a copy by construction and costs nothing measurable, not because a gain was
shown; a gain would need a quieter machine, more repeats, or a stage-level counter such as copied
timeline bytes.

## Correctness checks

- `cargo test -p flektor-runtime --lib --locked commit`: 33 passed.
- `cargo test -p flektor-runtime --lib --locked`: 974 passed and 56 failed, with the same 56 failing
  tests (for example `administrative_permission_catalog_matches_the_contract_source` and the control
  command tests that fail with "node id must not be empty") on the checkout without this change, so
  they are not caused by it.
- A new unit test, `delta_materialization_matches_with_shared_and_unique_timeline_handles` in
  `engine/runtime/src/local/volatile/tests.rs`, materializes a transition delta over 1,000 seeded
  timelines of 0 to 8 entries with 1 to 5 appended entries. It compares the timeline, boundary, and
  revision when the base timeline handle is shared with a live reader and when it is unique, checks
  both against the expected after view, and checks that the reader's timeline is unchanged (1 passed).
  It covers the copy-on-write behavior the change relies on.
- A second unit test, `chained_delta_materialization_matches_with_and_without_live_readers`, chains
  1 to 12 transitions per seed over 1,000 seeds, once while a reader snapshot is kept at every step
  and once with a unique handle, and checks both final views against the expected view and every
  snapshot's length (1 passed). It is a seeded differential over timeline chains. The RFC's wider
  differential test over every fixture workflow and the PERF-10 generator, including incident
  derivations, is still not written: it needs the whole engine, not only delta materialization.

- `cargo test --release --locked -p flektor-app-playground --no-fail-fast`: the binary's unit tests
  gave 91 passed and 1 failed (`catalog_integrity_is_pinned_to_eighty_two_scenarios`: "expected 82
  scenarios, found 83"). That test reads the scenario catalog, and this change touches nothing under
  `apps/playground/src`, so the failure is not caused by it. The integration targets (recovery,
  replay restart, promises, batch recovery, ingress) all passed; the Postgres targets are
  skipped without `FLEKTOR_TEST_SERVICES`. The 83 catalog scenarios and the other unit tests that run workflows
  through the in-process engine passed against their pinned expectations, so this is engine-level
  regression evidence for the commit path with the change in place. 

### Differential over the PERF-10 generator

A new lane, `FLEKTOR_BENCH_LANE=decision_differential` in `decision_workflow_benchmark`, runs the
generated workflow through the in-process Host for 60 seeds in each of six cells (40, 80 and 160
nodes, full and compact) against the fault fixture with 10,240-byte responses, and hashes the status,
output, error code and stored revision of each result. The lane ran on the revision with the change and again with
`commit.rs` reverted (same tree otherwise, native `aarch64-apple-darwin`, release).

| Cells | Seeds per cell | Executions compared | Mismatching digests | Distinct digests per cell |
|---:|---:|---:|---:|---:|
| 6 | 60 | 360 | 0 | 60 |

A later run added the stored revision to the digest and repeated the 12-cell comparison with the same
result (360 comparisons, no mismatch). A second run extended the lane to 12 cells of 30 seeds: the same six cells with all routes healthy,
and six cells where every third HTTP route answers 500. The 6 healthy cells (180 executions) and the 6
failing cells (180 executions) gave 360 comparisons and no mismatching digest between the revision
with the change and the one without. In the failing cells all 30 seeds produce one digest, because
the workflow fails the same way for every seed; those cells show that the failure result is
unchanged but say little about seed variation.

In the first run every pair of digests is equal, and each cell's 60 digests are distinct, so the comparison is not
trivially constant. Limits: the failing cells cover one failure shape (HTTP 500 on some routes) and not incident
derivations as such, and the digest covers the result returned to the caller rather than the stored
view. The stored view is covered by the next section.

### Differential over the stored view

The `decision_differential` lane now also fetches each execution's snapshot through
`executions().get` and hashes a canonical form of its stored view: status, revision, state, the
timeline entries (kind, node, terminal status, error message), the incidents (type, node, state,
message), and each node's status, attempts, error and output. Timestamps, identifiers, trace ids and
the definition hash are left out because they differ between processes (the fault server's port is
part of the definition). Timeline entries and incidents are sorted before hashing, because nodes of
one layer complete in a different order from run to run: two runs of the same binary differ in
timeline order but agree on this form (checked first on 12 cells, no difference).

| Comparison | Cells | Seeds per cell | Executions compared | Mismatching digests | Distinct digests per cell |
|---|---:|---:|---:|---:|---:|
| With the change against without it | 12 | 30 | 360 | 0 | 30 |
| With the change, two separate processes (control) | 12 | 30 | 360 | 0 | 30 |

The cells are the 40, 80 and 160-node workflows, full and compact, with healthy routes and with
every third route answering 500. The 6 failing cells each store one incident, and their stored views
are equal between the two revisions. Source: commit `f4597a4a6` plus the lane change, built twice in
a clean worktree (one build with `commit.rs` restored from `577228d14`), native
`aarch64-apple-darwin`, release. Limits: the canonical form does not include the order of concurrent
timeline entries, the timestamps, or the `timeline_boundary` digest, because those depend on
scheduling and on the definition hash; it compares what each entry is, not when it ran.

## Limits

- Four interleaved cells (two per revision) plus four earlier non-interleaved cells; the machine
  was also used for builds during some of them. The interleaved cells are the evidence; they show
  no effect.
- On-CPU attribution comes from the macOS sampler on one healthy cell and does not transfer to Linux
  cgroups; the 10 ms sampling interval gives about 6,700 on-CPU samples.
- Peak RSS differs by under 2% between revisions in the interleaved cells; the cells are 180 seconds
  and make no memory claim.
