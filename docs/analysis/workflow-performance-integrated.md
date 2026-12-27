# Workflow performance experiments in the Host

This follow-up to [the initial screening](workflow-performance-campaign.md)
tests narrower changes in isolation. None of the experimental paths is enabled
in the product. No migration, public option or change to admission was shipped.
The [measurements](workflow-performance-integrated.csv) identify individual
runs. A reduction in PostgreSQL writes does not establish lower caller latency.

## Method

Use the [same build, machine and decision workflow](workflow-performance-campaign.md#decision-rule-and-method).
Use Rust 1.100.1 on Windows x86-64, release with LTO off and 16 codegen units,
stage metrics on and allocation counting off. Use seed 39, 25 configured clients,
rate 25, synthetic loopback HTTP at 1 ms and the existing destination limits
except where indicated. Stage runs measure individual executions. They do not
establish sustainable throughput. Use two warmups and three measured executions
per PostgreSQL timing process, five measured executions on the volatile path.
Checks and single samples are diagnostics. Do not infer tails from these samples.

Run each paired comparison in five fresh process pairs, alternating AB and BA,
starting with AB. Report the median of process medians in milliseconds and the
relative change of those medians. For CPU use the median of process means in
milliseconds per execution. Sum pg_stat_statements calls and WAL bytes for
the disposable database before diagnostic queries, then divide by executions
including warmups. This includes setup and excludes WAL outside those statements.
Measure total relation size including indexes and TOAST for the execution and
journal tables plus the body table when present, on the same denominator.
Use PostgreSQL 16.16 with fsync and synchronous commit enabled. Each cell uses
a fresh database. Data size here measures the short run before steady-state vacuum.
No maximum-rate, crash safety or compatibility claim follows from these tests.

## PERF-34

**Reject eager rehydration.** In the [output ownership experiment](../RFC/RFC-PERF-34-output-ownership.md)
the Host adapter split node outputs above 4096 bytes by PostgreSQL column size
into immutable rows keyed by execution, run, node and revision. Equal bodies reuse
the previous reference. Update references and the current view in one transaction.
Rehydrate full reads and keep the original journal. Verify JSONB equality after
each write, reject missing bodies, roll back a failed replacement and read the
old version after a successful replacement. The checks covered 40 nodes at 100 KiB
and 80 nodes at 10 KiB with chain limit 33. The timing runs omit equality assertions.

| 40 nodes, chain off | p50 before | p50 after | Change | WAL | Space |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 KiB repeated | 661.65 | 815.83 | +23.3% | −8.6% | −14.6% |
| 100 KiB repeated | 1258.37 | 1454.74 | +15.6% | −21.9% | −31.4% |
| 100 KiB seeded | 1390.12 | 1463.31 | +5.3% | −87.5% | −88.7% |

For the third row generate the same low-compressibility body in both arms with
a seeded xorshift generator and a 64-character alphabet. WAL went from 23.61 to
2.96 MB per execution. Three of five pairs exceeded 5% latency regression.
The implementation still walks every node and rebuilds the entire view on reads.
Test selective hydration before considering a storage format. A safe design also
needs version negotiation, retention across readers and repair for missing bodies.

## PERF-30

**Keep the storage result under investigation.** For an eligible chain, lock the
head once. Keep journal-position reads after locking, fencing and individual
effects. For each intermediate event return the next JSONB view from its insert,
decode it for the following step and publish the head only in the final conditional
update. Exclude migrations, control receipts, message updates, state mutations
and lock fences. See [chain publication](../RFC/RFC-PERF-30-chain-persistence.md).

| 10 KiB | p50 before | p50 after | CPU before | CPU after | WAL | Space |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 nodes, limit 0 | 656.50 | 653.61 | 333.33 | 312.33 | +0.3% | +1.3% |
| 80 nodes, limit 33 | 1204.56 | 1250.27 | 630.33 | 687.33 | −31.2% | −38.0% |

Head writes fell from 80 to 40 in every chained pair. Each deferred write still
requires an event insert, so total statement calls fell only 2.6%. WAL fell
from 2.36 to 1.62 MB per execution. CPU rose 9.0% with paired changes from
−25.4% to +34.6%. Three pairs regressed by over 5% in latency. Claim statement
time varied sharply under contention. With one worker, five more pairs
gave 2128.00 to 2048.07 ms p50 (−3.8%), unchanged median CPU at 583.33 ms,
−29.7% WAL and −40.6% space. Every single-worker pair improved latency.
The CPU increase did not repeat under this control. This does not establish
causation or make one worker competitive with the automatic baseline.

Three existing PostgreSQL chain tests and a new 33-step test passed with
services enabled. The latter rejected invalid final fencing, verified rollback,
retried the entire chain and a duplicate prefix with a fresh suffix, and checked
replay after compaction. Invalid fencing does not simulate lease expiry during
a blocked commit. A duplicate following a fresh step takes a conflict branch
in the prototype. Establish equivalence for malformed inputs, audit effects
that read the intermediate head and test two competing Hosts before rollout.

## PERF-36

**Recovery parity on the sampled histories only.** Test the original 40-node
writer without a chain and the grouped writer with limit 33. Use three histories
per writer, including warmups. Compare native replay with current state using
independent pools, repeat replay, compact successively at every nonzero cut and
compare each surviving suffix with the original events. Retain the first replay
throughout. Both tests passed, covering 246 event views and 240 compaction cuts.
The reader used the same diagnostic Host build for both writers.

A separate temporary table stored changed node, state and variable entries plus
other changed top-level fields, including tombstones. For each field and subkey
select the latest row at or before the requested sequence. Reconstruction in
reverse cut order matched every native view, with 357 rows per 41-event history.
First native replays took 45.8–96.1 ms, repeat replays 46.9–59.1 ms in debug
builds. These are functional diagnostics with warm database caches. The shadow
uses already decoded events, retains all generations and rolls back its temporary
transaction. It cannot establish durable publication, garbage collection safety,
gap detection, cold recovery or a speedup. See [partial checkpoints](../RFC/RFC-PERF-36-partial-checkpoints.md).

## PERF-33

**Reject a generated JSONB projection per revision.** Compute a stored column
in PostgreSQL from status, definition hash, pins, incidents, node statuses,
pending invocations and stream runs. Read it in both delivery and claim
queries, retaining the original row lock and subquery. Verify final columns
against recomputation. The two [projection](../RFC/RFC-PERF-33-operational-projection.md)
comparisons used five pairs each and all recorded successful terminal states.

| Workload | p50 before | p50 after | CPU change | WAL | Space |
| --- | ---: | ---: | ---: | ---: | ---: |
| 80 nodes, limit 33, 10 KiB | 1367.58 | 1295.59 | −19.5% | +18.4% | +29.1% |
| 40 nodes, limit 0, 100 KiB | 1212.05 | 1247.43 | −15.5% | +15.6% | +27.8% |

The second case regressed in latency in every pair. SQL calls changed by less
than 1% in both cases. A generated column walks the node map on every write,
still quadratic over a growing workflow. Updating only affected claim keys
would address that cost. It would also require consistency across cancellation,
generation changes and restart. Recomputing a column from its own expression
does not prove every projection is semantically sufficient.

## PERF-29

**Direct snapshot handoff.** The [first trial](workflow-performance-campaign.md#perf-29)
still built a delta. This private completion path skips that intermediate delta
and its materialization. It checks execution identity, revision, feature decisions,
timestamp and timeline boundary and falls back on changed extension state.
Public reduction and the actual storage commit stay on the normal path.
A separate oracle compared serialized snapshots for 400 volatile completions
and 120 durable completions with no differences. That covers successful B39
histories, not the entire [delta contract](../RFC/RFC-PERF-29-incremental-deltas.md).

| Workload | p50 before | p50 after | Change | CPU change |
| --- | ---: | ---: | ---: | ---: |
| Volatile 320, unpaced | 474.92 | 381.07 | −19.8% | −10.7% |
| Volatile 80, paced | 203.97 | 204.68 | +0.3% | −1.9% |
| Volatile 320, paced | 760.14 | 769.18 | +1.2% | −21.6% |
| PostgreSQL 40, paced | 636.88 | 644.19 | +1.1% | +9.9% |

Keep the original path. Four of five PostgreSQL pairs used over 5% more CPU.
WAL changed by +0.3%. Fewer allocations in volatile mode did not predict
durable CPU or end-to-end latency under normal destination pacing.

A separate [allocation run](workflow-performance-memory.csv) used five alternating
pairs, two warmups and three measured executions with synthetic pacing off.
At 320 nodes allocated bytes per execution fell from 1525.79 to 1147.73 MB
(−24.8%) while peak live heap rose from 100.99 to 103.29 MB (+2.3%).
At 40 nodes allocations fell from 106.67 to 93.73 MB (−12.1%) and peak
changed by −0.6%. Exclude counter runs from timing. Eliminating an intermediate
scan leaves full snapshot construction and final diffing. The overall growing
history can still require quadratic work. Avoid duplicating validation rules in
production. A shared, validated transition builder also needs negative tests for
feature conflicts, history limits, cancellation, retries and extension patches.

## PERF-31

**Reject a fixed window as a general default.** Track active deliveries per
execution in the volatile queue. Exclude exhausted executions at selection
and release slots on delivery control drop. Leave the global worker limit
unchanged. Each active execution adds one counter. Skipping blocked keys can
increase the scan cost. See [execution windows](../RFC/RFC-PERF-31-execution-window.md).

In an unpaced 320-node screen, ordinary p50 was 475.89 ms. Caps 1, 2, 4, 8
and 16 gave 1105.86, 559.69, 446.95, 447.70 and 457.44 ms. The best result
saved about 6%. Restricting a workflow to one delivery more than doubled latency.

Then compare ordinary delivery with cap four in five alternating load pairs
per fixture, 40 nodes, eight workers, 25 clients, six arrivals per second,
one second of warmup and six measured seconds. The 720 measured admissions
all terminated once with zero errors, duplicates or missing results.

| HTTP ms | Ordinary p50 | Cap four p50 | Ordinary p99 | Cap four p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 98.18 | 98.03 | 99.69 | 114.84 |
| 25 | 114.65 | 128.36 | 131.27 | 130.43 |

The median observed throughput stayed between 5.98 and 6.00 completions per
second and median drain was about 0.1 ms. The p99 values summarize short
runs of 36 completions each. The 25 ms fixture regressed by 12% at p50.
Do not tune on these small samples. Timed jobs, blocked siblings, retention
of delivery controls and fairness across different tenants remain unverified.

## PERF-32

**Reject a dispatch-only shortcut for these shapes.** Replace the 79 nonterminal
nodes with pure mappings in one chain, alternating layers of width one and two,
or a single fan-out. Preserve the terminal join over all mappings. Supply one
unused loopback route because the fixture rejects an empty route table. No node
references that route. The stock workload digest does not encode the new shape.
Use the definition digest and shape tag to distinguish the three documents.

| Shape | Limit 0 p50 ms | Limit 33 p50 ms | Dispatch ms at 0 | Claims at either limit |
| --- | ---: | ---: | ---: | ---: |
| Line | 43.68 | 43.26 | 0.37 | 80 |
| Diamonds | 41.76 | 40.90 | 0.41 | 80 |
| Wide | 57.41 | 54.73 | 5.48 | 80 |

Each cell is a screening run. The volatile store did not collapse activations
when the configured limit changed. Dispatch accounts for less than 1% of
elapsed time on the line. Its summed duration is under 10% even for the wide
graph. This does not bound unmeasured queueing or the benefit of a different
commit algorithm. Keep the [per-step visibility requirement](../RFC/RFC-PERF-32-volatile-segments.md).

## PERF-35

**Keep the provider limits.** Instrument the destination limiter around mutex
acquisition plus minimum spacing, then around semaphore acquisition. The
[budget experiment](../RFC/RFC-PERF-35-destination-budgets.md) measured
84 permits in each 80-node run, including the two warmups. The table sums
waiting across 12 requests per execution. Concurrent waits overlap and can
exceed elapsed time. These are instrumented single-process diagnostics.

| Starts/s | Slots | Fixture ms | p50 ms | Spacing and mutex ms | Semaphore ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 16 | 1 | 204.11 | 1002.88 | 0.035 |
| 200 | 16 | 1 | 173.57 | 818.41 | 0.028 |
| 100 | 1 | 25 | 393.62 | 1026.50 | 1048.60 |
| Unpaced | 16 | 1 | 70.65 | 0.60 | 0.014 |

At 16 slots the wait precedes semaphore acquisition. At one slot and 25 ms
both waits matter. The unpaced loopback result isolates the engine. It is
not an authorized production rate. Moving admission earlier would still have
to preserve permit lifetime, cancellation, retry accounting and fairness.
No scheduler, quota, provider default or asymptotic work changed.

## Cumulative status

No production optimization met both the evidence and safety requirements.
There is no integrated candidate SHA. The [initial baseline](workflow-performance-campaign.md)
remains the reference. Final stateless and durable latency, CPU, allocated
bytes, peak heap, sustainable throughput, SQL calls, WAL and recovery deltas
are pending. No independent savings have been added. Keep [PERF-28](../RFC/RFC-PERF-28-maximum-throughput-baseline.md)
for the sustainable-rate baseline after a candidate qualifies.

## Reproduction and interpretation

Start with [the campaign build commands](workflow-performance-campaign.md).
The experiments are disposable patches. The repository contains observations,
not runnable production switches. Use the local campaign evidence bundle
for exact candidate sources. Match the binary to the source below. The harness
records Git state at invocation, which can differ when running a saved binary.
The CSV uses the build base in the sha column and identifies the variant.
These historical build bases precede the release snapshot b2180b3. The measurements
do not validate later changes in that snapshot. Tree digests are SHA-256 from
the repository evidence command.

| Variant | Source base |
| --- | --- |
| baseline, split, random, splitrandom | `415c76e487fc635666b39fd204ba0f2e97939251` |
| base30, group, replay | `1fd489f71d00f00e61cacdc949f2062d86c51ba6` |
| lab, pure and allocation counter | `a45c1b53a60cfe6e219cb442b175ea4528b6c5f8` |

```text
split       ac22c38c873f2ab956b5021f7e59b3be75328ad0dd662b74ca67888405589bbe
random      7326edf498516e1f7d8ed513b30e39e3c46edecf96cf4ba04311ecdf1ae8bee9
splitrandom 86889a17d17546d5416cfb88589e1c8858ccfe24643a6ecb1c4b7df8bcb53d8b
base30      2355053a5365731058482dee1684fc655bdbbb1fc07e21c4231c5ee4290b2499
group       8f342ec668497572b5fcac387775214e64d3ca0a4465bf26202e74f53b3c33ce
replay      d4ea59724667cd80da6638afe40811e336b4dda6ab0cb162914d561abbb1d2d3
lab         54ab4182d19e932cb5ff8beaf086289991e81599f17573373a44b620829cee0d
pure        3813f32ff8110c236870add6a6b8724938fc97b14774a267a9bd102ceff7cc07
```

On a clean disposable checkout per variant, unpack evidence into target/phase2.
Use Windows with the original Python, Git Bash, Cargo and Docker setup.
Build clean controls without the patch step. For the memory binary use the lab
patch and add alloc-count to features. For replay use the replay patch and
copy the resulting PostgreSQL integration test executable to pgtest.exe.
Use a fresh local PostgreSQL container per series. Never point the diagnostic
builds at an existing database.

```bash
variant=group
git apply "target/phase2/$variant.patch"
bash ./scripts/check.sh evidence
CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  cargo build --release --locked -j 8 -p flektor-app-benchmarks \
  --features decision-workflow,stage-metrics,postgres-state --bin decision_workflow_benchmark
cp target/release/decision_workflow_benchmark.exe "target/phase2/$variant.exe"
# After preparing the named binaries
python target/phase2/splitpairs.py
python target/phase2/pairs.py group pg-80-33-10-3 pg-40-0-10-3
FLEKTOR_TEST_SERVICES=1 cargo test --locked -p flektor-host --features postgres,protocol \
  --test postgres -- postgres_delta_chain:: postgres_journal_patches::chain_retry_replay_and_compaction_lab --test-threads=1
python target/phase2/exercise.py base30_replay-pg-40-0-10-1 group_replay-pg-40-33-10-1
python target/phase2/suite.py
python target/phase2/memory.py
python target/phase2/further.py
python target/phase2/extra.py
python target/phase2/extra.py 4
python target/phase2/more.py
python target/phase2/rollup.py
```

Stage names end in store, nodes, chain limit, KiB per response and samples.
For generated graphs, use definitionDigest alongside the workload digest.
The fast qualifier disables synthetic destination pacing. The w1 qualifier
sets one worker. Legacy uses the same diagnostic code with all candidate
paths inactive. Pair digits identify the repetition. Cap names encode the
local window, fixture delay and repetition. Blank fields indicate unavailable
metrics. SQL times are summed milliseconds, WAL and size are bytes, stage
counters named Nanos are nanoseconds, throughput is completions per second
and drain is seconds. Keep warmups out of caller metrics.
