# Workflow performance campaign

This study screens [PERF-29 through PERF-36](https://github.com/flektor-io/flektor/pull/38)
against a fresh build. The proposals were read at
`e34a724ed545b8a486d3c1b0272301c7207dd50b` while that PR was open.
Initial timing and allocation controls used clean
`1baed4727b7563ac99bd9431965850055e1bc3df`,
tree digest `sha256:e8545d1773050d3f2274e1fa373991589ffbcc904f3bc49764a77ee3f6513b1b`.
The diagnostic build adds local counters and a differential experiment to that base.
No production change qualified. There is no combined candidate. All final deltas
remain unmeasured. The comparisons below vary existing settings or isolate costs.

## Follow-up in the Host

The [second experiment series](workflow-performance-integrated.md) exercises
the Host and disposable PostgreSQL stores. It includes per-run data, direct
snapshot comparison, versioned output storage, grouped journal publication,
native recovery, shadow reads, queue windows and provider waits. Its controls
are newer than the initial build. Compare inside each series. No production
candidate passed all criteria, so cumulative validation remains pending.

## Decision rule and method

Target at least 25% less end-to-end latency or 30% less CPU, allocated bytes,
peak live heap, WAL or 30% more sustainable throughput. A material complexity
improvement also qualifies for review. Investigate repeated control regressions above 5%.
Require equivalent results, ordering, quotas and recovery plus five alternating pairs
before accepting a production change. No gate was edited. Rejection below applies to
the named experiment. Blocked proposals still need evidence.

Windows 11 Pro x86-64 build 26300, Ryzen 7 7700X (8 cores, 16 threads), about 11.4 GiB
free physical memory at setup. Rust 1.100.1 MSVC, release, LTO off, 16 codegen units,
system allocator, separate counting build. The feature graph includes the provider testkit
but excludes SDK and Runtime testing and campaign-metrics. Docker exposed 16 CPUs and
13.48 GiB. PostgreSQL 16.16 Alpine ran on loopback in disposable databases with fsync
and synchronous_commit on and pg_stat_statements loaded. One Host, default retention
and limits, no injected database latency. The derived Host default on 16 available
threads is 64 workers and 65,537 queue entries. Explicit 1–8 workers use 16,384
and 16 uses 16,385. These are configuration formulas, not sampled occupancy.

B39 uses seed 39, layered maps, independent HTTP branches, validation, decisions,
decimal work and a terminal join. Responses contain repetitive padding. Default HTTP
limits are 16 in flight per destination and 10 ms between permissions. Unless noted,
all delay percentiles were 1 ms and bodies 10 KiB. Two warmups precede each sequential
cell. CPU is process CPU, including in-process fixtures. Stage totals can overlap.
Small-sample p95 is descriptive only. Peak is process-wide live heap, not RSS.
See the [cell data](workflow-performance-cells.csv) for digests, samples, stages,
maxima and allocations. The stage harness reports summaries, not individual timings.

## Baseline

Times in ms. Allocation numbers in decimal MB from separate five-execution volatile
and three-execution durable cells. A dash indicates missing evidence.

| Store | Nodes | Chain limit | Runs | p50 | p95 | Max | CPU/run | Allocated/run | Peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Volatile | 40 | 0 | 11 | 107.8 | 110.1 | 110.2 | 76.7 | 106.9 | 24.1 |
| Volatile | 80 | 0 | 11 | 202.6 | 204.8 | 208.2 | 159.1 | 241.5 | 38.6 |
| Volatile | 160 | 0 | 9 | 390.4 | 405.2 | 406.4 | 314.2 | 591.6 | 71.4 |
| Volatile | 320 | 0 | 7 | 776.0 | 780.1 | 788.0 | 817.0 | 1591.1 | 136.5 |
| PostgreSQL | 40 | 0 | 5 | 680.7 | 706.1 | 712.8 | 347.0 | — | — |
| PostgreSQL | 80 | 0 | 5 | 1780.3 | 1785.2 | 1796.8 | 871.8 | 735.2 | 35.7 |
| PostgreSQL | 80 | 33 | 5 | 1234.9 | 1283.9 | 1331.3 | 625.0 | 686.5 | 65.8 |
| PostgreSQL | 160 | 33 | 5 | 3856.3 | 3857.0 | 3972.8 | 1856.2 | — | — |

Repeat volatile medians at 40 and 320 were 108.1 and 776.2 ms. CPU at 320 varied
from 817 to 920 ms. Over 8× more nodes the first round used 14.9× allocated bytes,
22.1× transition time (12.3 to 271.9 ms), 44.9× name lookups and 41.0× scanned
timeline entries. Empirical log ratios are 1.30, 1.49, 1.83 and 1.79. Caller p50 grew
only 7.20× under spacing. The inline 80-node reference took 280.6 ms and 168.3 ms CPU.
Its scheduling differs and it cannot stand in for a Host.

SQL counters below include startup, warmup and background work divided by total
executions in each database. They include utility commands. They do not count wire trips.
WAL is attributed statement WAL, not a physical replication measurement.

| Nodes / limit | Calls | COMMIT | Full reads | Updates | Read ms | Update ms | Update + event WAL MB | All WAL MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 / 0 | 1676 | 250 | 143 | 40 | 153 | 63 | 0.72 | 1.12 |
| 80 / 0 | 3389 | 524 | 282 | 80 | 493 | 209 | 1.91 | 2.61 |
| 80 / 33 | 2025 | 293 | 196 | 80 | 329 | 213 | 1.86 | 2.32 |
| 160 / 33 | 4189 | 630 | 391 | 160 | 1064 | 736 | 5.55 | 6.42 |

## Refresh and experiments

After [PR 38](https://github.com/flektor-io/flektor/pull/38) merged, a fast-forward
brought in Host lifecycle, control and telemetry changes. Rebuilt clean at
`924ffd411997a564a954ea77a39dc9c73caef8b8` with tree digest
`sha256:2b9e3b9d4f84b5191583aa3dc6bd7defb41d8cb15718cd8bf6b3cd416d2dc4a8`.
Repeated p50 controls in ms were 108.2, 405.4 and 752.1 at 40, 160 and 320 volatile
and 656.8, 1297.7 and 3705.7 at 40, 80 and 160 durable (limits 0, 33 and 33).
These are refresh checks. Use the same-revision pairs below to assess changes.

### PERF-29

[The reducer](../../engine/runtime/src/transition.rs) creates an after-view and
derives a delta. [Completion](../../engine/runtime/src/engine/completion/policy.rs)
materializes the view and applies late policy changes before
[commit](../../engine/runtime/src/engine/commit.rs) computes the definitive delta.
The original-base diagnostic recorded 320 first and 320 final differences,
about 66438 first-pass after-map entries for only 495 status changes per execution.
For 40, 80, 160 and 320 nodes, first difference took 2.3, 5.4, 16.0 and 53.5 ms,
application 3.2, 7.9, 24.3 and 80.8 ms and final difference 1.7, 4.3, 13.3 and
45.9 ms per run including warmups. These are separate sections. Never add them
to inclusive transition time. Probe p50 at 320 shifted from 776 to 747 ms and
from 464 to 556 ms without spacing. Treat attribution as directional.

An ordered merge over both node maps matched the original ordered status,
output, set and removal vectors on 2520 transitions across 40 and 320 nodes.
It took 3.25 ms per unpaced 320-node run for just that subset. It reduces lookup
work from O(N log N) to O(N) per difference but still visits all keys on every
completion. It cannot eliminate repeated snapshot construction.

The isolated candidate on 924ffd4 kept the original validation and first delta.
It returned the owned after-view alongside that delta, copied its validated
timeline boundary and skipped applying the delta for views without workflow
extension patches. Other views took the old path. This bounds the value of
removing one materialization before changing the validation contract.
The public reducer and late policy code were left intact. Tree digest
`sha256:e64c97e13a35ef2461df3425db4d89caa6493338dbf1e0b75fad0c7a93dfadd4`
identifies the uncommitted experiment. The baseline executable was saved before
editing. Both binaries report the same parent SHA and the launch-time working
tree was dirty during paired timing. Compare base and trial tags by round.

A separate oracle compared serialized views at each eligible completion for
40 and 320 nodes volatile and 40 durable, three samples plus two warmups each.
No mismatch surfaced. This is limited to successful B39. The oracle was off
during the five paired rounds (AB, BA, AB, BA, AB), five measured executions
each in memory and three durable, chain limit zero. Cells matched by digest.
The table reports medians of round p50s, change relative to baseline, baseline
divided by candidate, and medians of process CPU per execution in ms.

| Target | Before ms | After ms | Difference ms | Change | Factor | CPU before / after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Volatile 320, unpaced fixture | 477.64 | 424.42 | −53.23 | −11.1% | 1.125 | 771.8 / 765.6 |
| Volatile 320 | 763.96 | 765.23 | +1.28 | +0.2% | 0.998 | 756.2 / 681.4 |
| Volatile 40 | 107.85 | 108.73 | +0.88 | +0.8% | 0.992 | 59.4 / 47.0 |
| PostgreSQL 40 | 633.61 | 637.44 | +3.83 | +0.6% | 0.994 | 338.7 / 333.3 |

Unpaced paired savings ranged from 10.8 to 13.4%. At normal spacing the 320-node
change ranged from −0.9 to +1.3%. The durable +6.8% first-round regression did
not repeat (−2.8%, +0.2%, −7.4%, +0.7%). CPU was noisy, especially at 40 nodes.

Separate counting builds used three measured executions and two warmups per
round with the same five-pair order (refmem vs candmem). At 320 nodes allocated
MB fell from 1604.77 to 1250.92 (−353.85, −22.1%, 1.28×), a reduction of
21.8–22.5% across pairs. Blocks fell 16.1% from 7.77 to 6.52 million.
Peak live MB moved from 119.28 to 118.87 (−0.35%). At 40 nodes allocated MB
fell from 107.02 to 97.93 (−8.5%) and peak moved from 21.43 to 21.45.

**REJECTED as an independent optimization.** This removes one copy but retains
both global differences and extends the lifetime of a boxed view. It missed
the threshold, did not reduce peak materially and lacks fault coverage.
The experiment was removed. Combine ownership changes with complete touched-key
tracking only after testing retained readers, patches, retries and late policy
changes against the original reducer. Keep [IMP-10](../RFC/RFC-IMP-10-snapshot-attribution.md)
and REF-01 in scope for that work.

### PERF-30

**BLOCKED for production.** The first 80-node comparison at limit 33 vs zero saves
545.4 ms (30.6%, 1.44×) and 246.8 ms CPU (28.3%) using existing code. Allocated
bytes fall 6.6% but blocks grow from 2.78 to 3.30 million and peak grows 84%.
A second sweep at 2, 5, 9, 17 and 33 yielded 1577, 1385, 1262, 1238 and 1358 ms.
The second 33 result differs by 10%. Limit 17 is a useful control. The data provide
no case for silently changing a default.

[commit_delta_chain](../../hosting/src/storage_postgres_implementation/execution.rs)
loops over commit_delta_on. The lock precedes a separate position query so a waiting
writer sees committed events. Duplicate results can refer to an earlier view. Claim,
epoch, expiry, fence, mutations, receipts, outbox and visibility still belong to each
step. [Journal encoding](../../hosting/src/storage_postgres_implementation/journal.rs)
uses the previous stored text and a cumulative patch budget. A final-only update
cannot simply suppress intermediate writes while continuing to query this row.
A correct experiment must carry the previous document and position together, validate
each step, and roll back on a late conflict. Compare duplicate prefixes, two Hosts,
lost replies and final-step expiry against the ordinary loop before exposing it.
Even one write per bounded group leaves quadratic bytes for linearly growing state.

### PERF-31

**REJECTED for global worker tuning.** On the 320-node synthetic unpaced control,
the two automatic medians were 464 and 495 ms. A single execution gives a useful
contention signal but changing worker count cannot demonstrate fairness.

| Workers | p50 ms | CPU ms | Sum lane wait s | Sum queue wait s |
| --- | ---: | ---: | ---: | ---: |
| Auto, first | 464 | 739 | 9.73 | 4.90 |
| 1 | 561 | 572 | 0.00 | 18.13 |
| 2 | 481 | 719 | 0.19 | 14.28 |
| 4 | 419 | 645 | 0.69 | 11.07 |
| 8 | 458 | 697 | 1.57 | 12.44 |
| 16 | 471 | 694 | 3.03 | 11.60 |

Against the first automatic run four workers save 45.6 ms (9.8%, 1.11×) and 12.7%
CPU. One worker saves 22.6% CPU but costs 20.8% latency. The queue absorbs waiting.
A pre-claim per-execution window remains unproven. It must rotate independent jobs
without acquiring leases for blocked siblings. Preserve global admission from
[PERF-15](../RFC/RFC-PERF-15-volatile-admission.md), readiness and tenant limits.

### PERF-32

**REJECTED for the B39 dispatch-only path.** The volatile store uses the default
false capability. With a configured chain limit of 33 the 80-node volatile run
took 203.1 ms vs 202.6 at zero. This is a negative control. Do not enable atomic
chains by changing a flag.

The [dispatch predicate](../../engine/runtime/src/engine/completion/policy.rs)
accepted 175 successor jobs at 320 nodes. Of 320 completions per run, 280
emitted none, five emitted one and the remaining 35 emitted two to eight.
Eligibility is a necessary condition and says nothing about actual claim availability.
Dispatch accounted for 27.6 ms summed at 776 ms p50. Even removing that entire
counter suggests only 3.6% at this scale. Atomic publication would also change
visibility for readers, pauses and control commands. Preserve individual commits.
A dedicated mapping line with a slow observer is still needed before generalizing.

### PERF-33

**BLOCKED for a separate coordination schema.** The [storage adapter](../../hosting/src/storage_postgres_implementation/storage.rs)
already projects status, definition hash, deployment and incidents for delivery.
Claims require fresh node status, pending invocation IDs and stream membership
under row lock. [Claim reload](../../engine/runtime/src/engine/lifecycle/start.rs)
can fetch a new view after a revision change. The commit path needs actual contents.
Do not count every full read as removable coordination work. Scheduling reads the
current document, deployment and registry queries use pins, visibility can inspect
history, and purge can rewrite the document independently. Any shadow index must
also cover start, migration, control, ingress and purge, with fallback on missing
facts or stale revisions.

In the seven-run 40-node 100 KiB cell, exporting complete terminal views used
4,996,596 text bytes vs 90 for revision and status from either the existing row or
a temporary shadow table. Timings include docker exec and client startup.
The shadow revealed no additional byte savings over selecting existing columns.
It lacks the facts needed by claims. At 80 nodes and limit 33 aggregate claim SQL
time varied from 1.38 to 6.57 s per execution, longer than elapsed time due to
concurrent waits. Isolate pool and lock waits and test invalidation races before
adding any write amplification.

### PERF-34

At 80 nodes in memory, 10 to 100 KiB changed p50 from 202.6 to 201.5 ms,
allocated MB from 241.5 to 269.9 and peak MB from 38.6 to 44.9. At 40 nodes
on PostgreSQL with no chain, p50 went from 680.7 to 1231.3 ms and terminal
view text from 161 to 714 kB. In the large cell, node outputs occupied about
618 of 707 kB of compact final JSON. Retaining only scores would lose inspection
data. The planner already shares outputs. Scope any body to execution, node and
version and keep old versions pinned for active readers, hooks and compensation.

### PERF-35

**REJECTED for quota bypass or coalescing.** On synthetic loopback only, removing
spacing reduced volatile p50 from 202.6 to 68.8 ms at 80 and 776.0 to 464.3 ms
at 320. These requests have distinct paths. Without a supplier equivalence
contract there is no valid reduction in request count. A 40-node graph issues
six calls, so 100 permissions/s would cap an ideal single destination at 16.7
workflows/s before retries or other limits. Timer granularity and service time
can reduce realized capacity.

Diagnostic decision_load runs used the original release executable with 25 clients,
one warmup second and six measured seconds. Git reported a dirty working directory
because the independent timing probe was present when launching the saved binary.
All 432 offered workflows succeeded without rejections. These short runs cannot
establish sustainable throughput or tenant fairness.

| Workers | Offered/s | Fixture ms | Allowed calls/s | p50 ms | p95 ms | Drain ms | Completed/s including drain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 6 | 1 | 100 | 98 | 113 | <1 | 5.99 |
| 8 | 6 | 1 | 100 | 99 | 113 | <1 | 6.00 |
| 4 | 6 | 25 | 100 | 115 | 131 | <1 | 6.00 |
| 8 | 6 | 25 | 100 | 129 | 132 | <1 | 5.99 |
| 4 | 12 | 1 | 100 | 335 | 740 | 615 | 10.88 |
| 8 | 12 | 1 | 100 | 471 | 786 | 738 | 10.68 |
| 4 | 12 | 1 | 200 | 90 | 135 | 13 | 11.95 |
| 8 | 12 | 1 | 200 | 82 | 92 | 1 | 11.99 |

At 12 arrivals/s a larger worker pool worsened the median under the lower budget
and improved it under the higher one. The quota interaction argues against global
worker tuning. Do not increase production limits based on this fixture.

### Storage experiment

After the refresh on 924ffd4 a separate PostgreSQL model replayed the longest
synthetic execution in each cell. It decoded complete after-images or applied
ordered set/remove paths to the previous image, including array appends.
Only executionDurationMs fields differed from stored heads in a Python JSON
comparison (seven at 80 nodes and one at 40). For example, 0.024300000000000002
vs 0.0243. This comparison across decoders cannot establish a Rust replay defect.
It also cannot certify byte equivalence. Check with the native decoder before
changing persistence.

For PERF-34 the model replaced each output above 4096 JSON characters with a
private version number keyed by node and exact serialized contents within
one execution. All references were resolved and checked against the source.
One run retained the repeated padding. A second replaced runs of at least
1000 padding characters with seeded alphanumerics of equal length (seed 39,
same replacement per length). Separate logged tables held the current JSONB
document and immutable bodies. This comparison excludes journal writes,
reader costs, protection, cleanup and publication coordination. Five trials
alternated raw and split order. Values are median WAL insert position differences
in bytes, including body inserts. Logical workflow data was never truncated.

| Nodes / KiB | Padding | Inline | Split | Reduction | Bodies |
| --- | --- | ---: | ---: | ---: | ---: |
| 40 / 100 | Repeated | 818496 | 482744 | 41.0% | 6 |
| 40 / 100 | Random | 23466880 | 1133256 | 95.2% | 6 |
| 80 / 10 | Repeated | 1611816 | 1344344 | 16.6% | 12 |
| 80 / 10 | Random | 6616656 | 1475728 | 77.7% | 12 |

**BLOCKED for persisted references.** This is the strongest payload-specific
lead. The 40-node random case reduces table plus index footprint from 22.27
to 1.23 MB in the model. Results depend on compressibility. Test a native
transaction-local side table with version pinning, mixed readers, fault injection
and cold hydration costs before proposing a storage change. Keep inline values
authoritative until recovery and rollback are verified.

### PERF-36

**BLOCKED for compaction.** Using the same captured streams, write every original
event to a fresh logged journal and vary a second logged table. Replay in one
transaction per strategy with integer primary keys. Full replaces the view on
every event. Pair and fixed intervals write on multiples of two and eight.
Geometric writes at zero and powers of two. Always include the final view.
Groups models one observed 80-node sequence of 33 steps, 38 singletons and nine
steps. Fragment appends only changed top-level map entries, array positions or
scalar fields plus deletion keys, indexed by revision. It leaves all versions
in place. Five measurements per strategy, first forward then four reverse.
These are physical WAL bytes in a simplified database, without Flektor's real
indexes, concurrent clients or durable command effects.

| Strategy | 40 nodes / 100 KiB | 80 nodes / 10 KiB |
| --- | ---: | ---: |
| Full | 946520 | 1808968 |
| Groups | — | 1132944 |
| Pair | 546328 | 1013088 |
| Every eight | 246472 | 418840 |
| Geometric | 253720 | 339648 |
| Fragment | 216656 | 343144 |

The PERF-30 group model saves 676024 bytes (37.4%, 1.60×) while retaining
every event. Model full WAL at 80 ranged from 1808968 to 1809032 bytes,
groups from 1132944 to 1132984. Transaction-local processing cannot be
inferred safe from this table. The real 80-node database had 10.25 MB
of TOAST for seven executions, plus 254 kB of execution indexes.

The fragment model cuts WAL 81.0% at 80 nodes but reads now require assembly.
Fixed spacing retains quadratic total image bytes for linear state growth.
Geometric spacing gives linear image bytes at the cost of a growing replay
tail. Retain the existing bounded patch decoder. Require an independently
verified reconstruction at every cut, a cold recovery budget, fenced compaction,
pinned readers and crash tests before any migration or reclamation.

## Reproduction and open work

Use the same commands on a clean worktree at the SHA for the cell. Run the benchmark
at repository root with an unused output path. Example in Git Bash on the measurement host.

```bash
export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
cargo build --release --locked -j 8 -p flektor-app-benchmarks \
  --features decision-workflow,stage-metrics,postgres-state --bin decision_workflow_benchmark
export FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_STORE=volatile
export FLEKTOR_BENCH_NODES=320 FLEKTOR_BENCH_INLINE_CHAIN=0
export FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_SEED=39
export FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25
export FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1
export FLEKTOR_BENCH_STAGE_WARMUP=2 FLEKTOR_BENCH_STAGE_SAMPLES=7
target/release/decision_workflow_benchmark --output target/volatile-320.json
```

Cell names encode tag, store, node count, chain limit, KiB and samples.
Use decision_inline_stages for kernel. Set FLEKTOR_BENCH_WORKER_CONCURRENCY for
w-number tags, FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 for fast tags on loopback only.
For pg use postgres and FLEKTOR_BENCH_POSTGRES_URL for a fresh disposable
database with pg_stat_statements created before the run. Sum calls, total_exec_time
and wal_bytes by database before inspection. Select full reads by SELECT view_json
and updates by WITH updated AS ( UPDATE flektor_executions. Rebuild separately
with alloc-count for mem tags. Probe tags are diagnostic only. First, apply and
final columns are counts and sums per execution including warmups. Suffix 0
denotes elapsed ns for those three fields. Stage counters come from the unmodified
harness. A blank is unavailable. CPU and duration in counting runs are excluded
from conclusions.

The [original roadmap](../RFC/README.md#workflow-performance-roadmap) remains the
source of dependencies. The [second round](../RFC/RFC-PERF-second-round.md)
already covers readiness, planner inputs, inline ownership, journal patches,
delivery projections, terminal waits, SQL batching, replay memory and encoding.
Preserve CQ-1 ownership and STORAGE-01 through STORAGE-04 modularity. Do not
reopen planner caching or weaken admission, fencing, deadlines or provider limits.

Remaining evidence includes pure lines and diamonds, retries and compensation,
larger graphs, retained readers, long mixed arrivals, client visibility, RSS after
drain, isolated server CPU, pool and lock waits, multi-Host contention, network
latency, vacuum, cold and warm native recovery and crash injection. The measured
subsets do not certify any of these. No integrated optimization build exists.
Do not add independent percentages. Sustainable rate remains for
[PERF-28](../RFC/RFC-PERF-28-maximum-throughput-baseline.md).
