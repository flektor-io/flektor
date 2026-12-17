# Flektor algorithmic performance review

## Status and scope

This document consolidates six rounds of static analysis and follow-up source review. It records
code patterns that can affect asymptotic cost, allocation volume, memory growth, or contention. It
does not claim measured latency or throughput. The review did not run benchmarks, tests, SQL
`EXPLAIN`, or production workloads.

The reviewed areas include workflow hashing and graph validation, expression evaluation, planning
and runtime transitions, replay and persistence, queues and streams, worker transport, plugin
management and hosting, selected connectors, Connect-JSON conversion, telemetry, local in-memory
stores, PostgreSQL outbox leasing, Redis control-plane cleanup, plugin activation, selected external
providers, and TypeScript WASM/port-bridge paths. It is not a complete audit of every workspace
package. Several providers, infrastructure adapters, TypeScript modules, and external library
internals remain outside the review.

Source verification: the [implementation RFCs](../RFC/README.md) re-checked these findings against
commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`. Where an RFC contradicts this review, the
correction is applied below and listed under "Corrections and claims not carried forward".

### Confidence labels

- **Code-confirmed:** the source shows the described traversal, clone, serialization, lock, or I/O
  pattern. Its practical impact still depends on workload size and frequency.
- **Conditional:** the path is feature-gated, configuration-dependent, or requires a particular
  data shape.
- **Measure first:** the proposed change may help, but the expected gain or safe semantics have not
  been established.
- **Excluded:** the claim was incorrect, too weak to prioritize, or depended on assumptions not
  supported by the repository.

### Notation

| Symbol | Meaning |
| --- | --- |
| `B`, `s` | Serialized bytes and in-memory size of a JSON value or payload |
| `N` | Items in an expression or JSON array |
| `V`, `E`, `A` | Workflow nodes, edges, and readiness-adjacency entries |
| `H`, `T` | Replay events and timeline entries |
| `S` | Size of an execution or replay state |
| `P`, `d`, `Cand` | Packages in an index, average dependencies per package, and candidate versions |
| `Ws`, `Bt` | Registered workers and task payload bytes |
| `Wp` | In-flight or pending stream windows |
| `K`, `Lm` | Flow-control keys and grants/leases in a record |
| `Ci`, `J` | Redis cache-index members and jobs returned by one durable outbox lease batch |
| `I_tot`, `En` | Retained entity-inbox commands and in-memory entities |
| `Rl`, `Rr` | Input and comparison rows in `reconcile` |

Complexities involving JSON include the cost of traversing and comparing the contained bytes. Hash
maps are described with expected lookup costs; ordered maps include key comparison and ordering
costs. A size limit bounds input dimensions but does not make expensive work free.

## Executive assessment

The strongest candidates for profiling are concentrated in paths that repeatedly process growing
history or large values:

1. **Durable commit and replay history:** persisted events contain before/after snapshots and
   timelines; timeline copy-on-write can copy a growing vector; full replay validation reserializes
   and hashes state for each event.
2. **Expression collections:** `$distinct` performs repeated deep canonical comparisons; `$sort`
   rebuilds canonical string keys during sorting.
3. **Worker activation and execution:** broker selection parses the same task once per worker
   candidate; execution snapshots and job inputs are cloned per attempt; successful deliveries load
   execution state before and after handling.
4. **Repeated work in configured subsystems:** flow-control cleanup scans a namespace, Redis
   cleanup makes one call per key, PostgreSQL outbox leasing updates rows sequentially, in-memory
   entity operations scan retained history, and decision-table invocation rechecks and reparses
   assets.
5. **Streaming and payload memory:** stream credit validation revisits pending windows; window
   commits reread bytes for integrity; large protobuf byte fields pass through JSON number arrays;
   HTTP GraphQL checks and WASM envelope encoding allocate full-size temporary buffers.

These are workload-specific findings, not a universal ranking. For example, plugin resolution is a
cold control-plane path, entity inbox growth concerns the in-memory implementation, and PostgreSQL
query costs require an actual query plan. Operational frequency and representative payload sizes
are needed before assigning product-wide severity.

## Findings by execution path

### 1. Canonical JSON, fingerprints, and workflow graphs

**Canonicalization and hashing — code-confirmed, repeated CPU and allocation cost.**

`CanonicalJson` recursively rebuilds JSON objects in canonical key order and materializes the
canonical byte representation. Workflow semantic fingerprints additionally convert to `Value`,
remove trigger identifiers, canonicalize, apply semantic normalization for set-like arrays, encode,
and hash. These passes are linear in the value size plus object-key sorting; the repeated full-tree
materializations increase allocation and memory traffic. `canonicalize_set` sorts with serialized
keys, so serialization can be repeated across sort comparisons.

Relevant sources: [`canonical_json.rs`](../../engine/host-api/src/domain/utils/canonical_json.rs),
[`hash.rs`](../../engine/host-api/src/domain/workflow/document/hash.rs).

Some explicit key sorting may be redundant with the current `serde_json::Map` configuration, which
uses ordered maps in this workspace. Do not remove it without checking feature unification in the
assembled/public SDK and preserving canonical hash bytes. Fingerprints and serialized digests are
compatibility-sensitive.

**Readiness graph — mostly linear, with weighted-edge fan-out.**

Adjacency construction, reachability, and cycle detection are normally `O(V + A)` expected work.
Endpoint fan-out can make `desugar` proportional to the emitted formulas. For weighted groups with
`m` arms and multiple targets, the implementation recomputes the weighted arms and edge digest per
target while each output marker itself contains the arms. The produced representation can therefore
be `O(m²)`; hoisting repeated calculations can reduce extra work, but cannot remove the output-size
cost without changing the representation.

The DFS is recursive and allocates owned node identifiers during traversal. A node/edge limit exists
in the codebase, but the review did not establish that it is enforced before every graph traversal.
Reachability queues may also contain duplicate entries. These are lower-priority constant-factor or
stack-depth concerns compared with repeated canonicalization.

Relevant sources: [`edges.rs`](../../engine/host-api/src/domain/workflow/document/edges.rs),
[`readiness.rs`](../../engine/host-api/src/domain/workflow/graph/readiness.rs),
[`deep.rs`](../../engine/core/src/application/validate/deep.rs).

The planner already uses compact structures in several hot paths: CSR-style dependency adjacency,
bitset-based `ReadyNodeSet`, and incremental status counters. Preserve those designs when changing
graph code.

### 2. Expressions and JSON Schema

**`$distinct` — high-confidence algorithmic hotspot.**

The current implementation scans all previously accepted elements and canonicalizes both operands
for equality. For `N` distinct values of average size `M`, work is approximately `O(N² · M)` and
temporary canonical values are repeatedly allocated. A hash-based index of canonical keys can
reduce expected work to `O(N · M)` while preserving first-seen output order. Use full canonical
keys, or verify equality on hash collisions; a bare fixed-width hash is not an exact replacement.

**`$sort` — repeated key construction.**

Sorting uses canonicalized JSON rendered to strings as sort keys. Key generation can recur during
the sort, adding up to `O(N log N)` canonicalizations and allocations. `sort_by_cached_key` computes
each key once at the cost of retaining keys; a direct canonical comparator can avoid key strings
but may repeat traversal during comparisons. Benchmark both for realistic element sizes.

**`$count` — avoid collecting values when only a count is needed.**

The shared aggregate path materializes selected values, including clones, before returning a count.
A count-only path can increment an integer while applying the same filter. Treat `$sum` separately:
streaming reduction is possible, but numeric conversion, errors, and accumulation semantics must be
preserved.

Relevant sources: [`aggregate.rs`](../../engine/core/src/expressions/aggregate.rs).

**Compiled expression evaluation — clone and re-resolution costs.**

Compiled references return owned `Value`s and clone referenced subtrees; namespace references can
clone whole maps. Generic operator evaluation can resolve an already evaluated argument again,
causing a second traversal and copy. A borrow/`Cow`-based interface could avoid some copies, but
requires careful review of reference interpretation, depth accounting, and error behavior. The
observed issue is the repeated work; changing evaluation semantics is not a mechanical optimization.

Expression arrays are bounded per level and recursion has a depth limit, but nested collection
operators can multiply work. The theoretical `O(N^d)` shape should be treated as a stress case, not
as a claim about normal workflow cost.

Relevant sources: [`durable.rs`](../../engine/core/src/expressions/plan/durable.rs),
[`operators.rs`](../../engine/core/src/expressions/operators.rs),
[`resolve.rs`](../../engine/core/src/expressions/resolve.rs).

**Plan cache — measure contention, not just operation counts.**

An LRU hit allocates owned cache-key strings and takes a mutex because a hit updates recency. The
global cache is bounded. `ExprPlanCache` has no caller inside the repository: it is an exported
public type only (`flektor-expressions` and the SDK re-export), and the planner uses plans compiled
once per node (`Node.input_plan`). There is therefore no demonstrated hot path; it is **excluded**
from implementation unless a consumer measurement shows contention.

**JSON Schema — quadratic uniqueness under a work budget.**

`uniqueItems` compares pairs of elements, giving `O(N² · M)` deep-comparison work. A validation step
budget caps the number of comparisons, which limits total work but can still permit a costly
validation. Pattern lookup is linear in the compiled pattern list; `$ref` resolution and JSON
pointer reporting allocate temporary strings/vectors. These are secondary candidates because
validation has explicit budgets and input limits.

Relevant source: [`evaluation.rs`](../../plugins/api/src/api/json_schema/evaluation.rs).

Short-circuiting `$all`, `$any`, or `$coalesce` could reduce work, but also changes whether later
expressions are evaluated and whether their errors occur. The first report's unconditional
short-circuit recommendation is **not accepted without a contract-level decision**.

### 3. Planner, transitions, and runtime state

**Execution snapshots and input materialization — repeated per attempt.**

`execution_snapshot_for` copies statuses for all nodes and execution metadata. The executor invokes
it per execution attempt, and the path also clones the node and its input. Retries multiply this
work. `resolve_values_with_generation` clones referenced outputs for the evaluation environment.
The cost scales with graph size, identifier lengths, input size, and referenced output size; it is
not simply constant per node.

Relevant sources: [`planner.rs`](../../engine/core/src/application/plan/planner.rs),
[`executor.rs`](../../engine/runtime/src/execute/executor.rs).

**Readiness scheduling — not a finding.**

`ready_scheduled_for` constructs a `ReadyNodeSet` sized to the graph (`ceil(V/64)` words per call,
128 words at `V = 8,192`) and reads `node.spec.clone()` for each candidate. `Node.spec` is
`Arc<NodeDefinition>`, so that clone is a reference-count increment, not a copy of the definition.
Neither cost is material; this item is **excluded**.

Relevant sources: [`readiness_formula.rs`](../../engine/core/src/application/plan/readiness_formula.rs),
[`types.rs`](../../engine/core/src/application/plan/types.rs).

**Transition deltas — whole-map scans and deep comparisons.**

`TransitionDelta::from_transition` traverses node state to identify status and output changes. Deep
output equality makes work proportional to nodes plus the compared JSON payloads, even if only one
node changed. A delta containing changed node identifiers could avoid some comparisons, but must be
derived from a trustworthy source and preserve replay behavior.

Relevant source: [`effects.rs`](../../engine/host-api/src/ports/execution/effects.rs).

**Timeline copy-on-write — `Arc` clone is cheap; mutation may not be.**

`Timeline` stores an `Arc<Vec<TimelineEntry>>`, so cloning an `ExecutionView` does not itself copy
the timeline. When code clones a view and then calls `push` or `extend` while another owner still
holds the `Arc`, `Arc::make_mut` copies the timeline. In the reviewed transition paths this can make
an append `O(T)`; repeated transitions with a growing timeline can accumulate quadratic copying.
Other `ExecutionView` fields, including maps and JSON values, still clone deeply.

Relevant sources: [`durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs),
[`keys.rs`](../../engine/host-api/src/domain/state/keys.rs),
[`effects.rs`](../../engine/host-api/src/ports/execution/effects.rs).

**Incident derivation and restart reuse — history scans.**

Some commit paths can derive incidents from the timeline when snapshots do not already carry them,
which scans historical entries. Restart occurrence derivation scans node snapshots for events and
computes fingerprints per occurrence; the projected-node limit is applied after occurrence
derivation. These paths are conditional on execution state and restart workload. Memoizing a node
fingerprint within one plan or deriving from a verified delta can reduce repeated work, but only if
the event snapshots are authoritative for that delta.

Relevant sources: [`commit.rs`](../../engine/runtime/src/engine/commit.rs),
[`incident.rs`](../../engine/host-api/src/domain/state/incident.rs),
[`reuse.rs`](../../engine/runtime/src/restart/reuse.rs).

**Redaction and artifact scans.**

The local runner can serialize a workflow definition to build a redaction view for completed items;
when this occurs per completed node, caching an immutable redaction plan per workflow/run can avoid
repeated definition-sized work. Snapshot offload and artifact provenance scans also visit existing
node outputs. `collect_artifact_refs` (`wiring.rs`) calls `serde_json::from_value(value.clone())`
at **every** JSON node it visits, so a subtree at depth `d` is cloned `d` times (`O(s · depth)`), and
its callers first copy each `node.output` into a `Value::Object`. This is code-confirmed and is
stronger than a threshold test. Restricting
those scans to changed nodes is attractive if the transition's changed-node set is authoritative.

Relevant sources: [`runner.rs`](../../engine/runtime/src/local/runner.rs),
[`redaction.rs`](../../engine/runtime/src/policy/redaction.rs),
[`wiring.rs`](../../engine/runtime/src/engine/wiring.rs).

### 4. Durable commits, replay, and visibility

**PostgreSQL commit payloads — high potential for long histories.**

The reviewed durable commit path loads and decodes the current view, writes a full `view_json` and
`definition_json`, and appends an event containing before/after state. Timeline data is part of the
serialized snapshots. If the timeline grows with event count `H`, storing complete before/after
snapshots can produce cumulative history proportional to `sum(T_i)`, or `O(H²)` when `T_i` grows
linearly. JSONB compression, TOAST behavior, actual row sizes, WAL, and query latency were not
measured. Avoid changing persisted event shapes without a versioned migration and replay-compatibility
plan.

Relevant sources: [`execution.rs`](../../hosting/src/storage_postgres_implementation/execution.rs),
[`models.rs`](../../engine/host-api/src/ports/execution/models.rs),
[`durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs).

The unconditional `definition_json` update is another possible source of write amplification. It is
a candidate for conditional update only after checking migration behavior, readers, triggers, and
`updated_at` semantics.

**Replay state — full-state patch conversion and hashing.**

Applying a JSON patch serializes the entire `ReplayState` into `Value`, applies the patch, and
deserializes it again. State hashing converts and canonicalizes the full state before encoding and
SHA-256. Therefore each replay event costs at least the current state size; full validation and
cursor construction cost approximately `O(sum(S_i))`, bounded by `O(H · S_max)`, plus canonical
object-key ordering and checkpoint sorting.

`append` replays all prior events before applying the new one, so each append is `O(H · S_max)` and
building a history incrementally can be `O(H² · S_max)`. The repository benchmark currently builds
its fixture by pushing to the public `events` vector; no production caller of `append` or
`add_checkpoint` was found in the reviewed tree. Treat those methods as expensive public API
operations, not as demonstrated hot runtime paths.

`ReplayCursor::advance` and `previous` each patch and hash the current state; `goto` costs the number
of steps traversed times the state work. `state_at` replays patches up to a sequence but is not a
substitute for full validation. Any incremental state/cache design must account for the public,
mutable `ExecutionReplay` fields and persisted hash compatibility.

Relevant source: [`model.rs`](../../engine/runtime/src/adapters/replay/model.rs),
[`replay_benchmark.rs`](../../apps/benchmarks/benches/replay_benchmark.rs).

The Windows PERF-03 after run confirms the same linear slopes for validation and cursor traversal
(`k=0.962` and `k=1.001`) while reducing the 10,000-event p50 by 4.29x and 4.45x. DHAT records
70.5% fewer allocation blocks for validation. The existing `append` remains quadratic-like
(`k=1.884`); the additive `append_from` lane is linear over 50–800 events (`k=0.987`). State-size
timings improve at every measured size, while the full-state hash still makes total work grow with
serialized state size. See the [PERF-03 Windows measurement session](measurements/2026-11-17-perf-03-windows.md).

**Visibility queries — conditional on feature and query plan.**

Visibility is disabled by default and limits distinct values, with a maximum cardinality of 1,000
and a maximum of 16 attributes. Those limits do not bound the number of rows sharing a value. The
commit path updates a per-scope sequence row and can count distinct values by attribute; whether the
JSONB predicate uses an index must be checked with the actual schema and `EXPLAIN`. If the only
relevant GIN index is `jsonb_path_ops`, PostgreSQL does not support the key-exists `?` operator with
that operator class ([PostgreSQL JSON types](https://www.postgresql.org/docs/current/datatype-json.html)).
The performance impact remains workload- and plan-dependent.

Relevant sources: [`visibility.rs`](../../hosting/src/storage_postgres_implementation/visibility.rs),
[`visibility.rs` port limits](../../engine/host-api/src/ports/visibility.rs).

### 5. Workers, queues, scheduling, and streams

**Worker broker — repeated task parsing under a lock.**

Worker selection checks registered sessions while holding a Tokio mutex. The candidate-matching
path parses the same task payload for each session, giving `O(Ws · Bt)` parsing work per activation.
Parsing once before the candidate loop can reduce this to `O(Bt + Ws)` while preserving candidate
order. The channel is bounded, providing backpressure. The reviewed pending-waiter path also takes
the mutex in separate check and insert steps; that is a concurrency correctness issue to review
separately from complexity.

Relevant source: [`broker.rs`](../../hosting/src/transport_impl/engine_service/engine_worker/broker.rs).

**Production worker loop — bounded concurrency, non-constant delivery work.**

Admission permits and batch size bound the number of in-flight deliveries. A successful delivery
loads the execution view before handling and again after handling, and clones the job passed to the
engine. End-to-end cost depends on the store, view size, job size, and engine work. Describing it as
`O(1)` per delivery omits the dominant state and I/O work.

Relevant source: [`loop.rs`](../../engine/runtime/src/worker/loop.rs).

**PostgreSQL outbox leasing — one update per leased row.**

`lease_pending` selects and locks a bounded candidate batch, then decodes and validates each job
inside the transaction. Each accepted job gets a separate `UPDATE` to assign its attempt count,
owner, fencing token, and expiry. A full batch therefore performs `O(J)` sequential SQL updates
and keeps the transaction open across those round trips; `J` is capped at 1,000. A set-based lease
update could lower round trips, but must preserve invalid-payload quarantine, attempt limits, and a
distinct fencing token for each job. Profile transaction duration before changing this path.

Relevant source: [`job_outbox.rs`](../../hosting/src/storage_postgres_implementation/job_outbox.rs).

**Fair scheduler — sort before truncation (no production caller).**

`FairScheduler` is referenced only by its own tests and by a name string in
`contract_engine/artifact.rs`; no production code constructs it, and `max_queues_per_round` defaults
to 64. The observation below is accurate for the code but is **excluded** from implementation.

The scheduler sorts all `S` eligible queues before selecting `M`; cost is `O(S log S)` even when
`M` is small. A partial selection followed by sorting only the selected `M` can approach
`O(S + M log M)` when `S >> M`, provided ordering and fairness tie-breaks remain identical.
Glob-pattern matching also scales with the number and length of configured patterns.

Relevant source: [`scheduler.rs`](../../engine/runtime/src/queue/scheduler.rs).

**Stream credit accounting — bounded repeated scans.**

Credit calculation revisits and deserializes pending windows (cloning each window `Value` first);
sequence validation scans pending windows for each new window. The set is hard-bounded:
`STREAM_MAX_IN_FLIGHT_WINDOWS = 64` and effective limits above it are rejected, so the per-step cost
is a bounded constant, not unbounded quadratic growth. Only the avoidable `Value::clone` is worth
removing; incremental credit counters are not justified. Artifact source reads are chunked and hash incrementally, keeping read memory near one
chunk. Commit then rereads and hashes the same range for integrity. That second pass is a real I/O
cost; removing it would weaken an integrity guarantee unless the verification model is redesigned.

Relevant sources: [`stream.rs`](../../engine/runtime/src/engine/control/stream.rs),
[`stream.rs` artifact adapter](../../engine/runtime/src/adapters/stream.rs).

**Flow-control store — namespace scans and record rewrites.**

`release_execution` and debounce flushing list keys and fetch records individually, so they perform
`O(K)` state reads. Batched `get_many` can reduce round trips without changing asymptotic work; a
secondary index can reduce scans but changes persisted adapter state and requires migration and
consistency rules. Admission serializes and deserializes a record containing grants or leases, with
up to 16 CAS attempts; work grows with `Lm`. Splitting grants into separate keys or replacing exact
grant history changes idempotency semantics and needs a contract review.

Relevant source: [`flow_control.rs`](../../engine/runtime/src/adapters/flow_control.rs).

**Redis control plane — per-key network calls during cleanup.**

The Redis flow-control release scans the provider's entire `flow_control` key family in `SCAN`
batches of 128 and invokes its Lua release script once for every returned key. Cleanup therefore
has `O(K)` key work and `O(K)` sequential Redis calls, even when most keys belong to other
executions. The adapter is restricted to standalone Redis for this scan. An execution-to-key index
or a semantics-preserving batched script could reduce work, but would need atomic index maintenance
and the same release idempotency. Redis cache invalidation has a similar round-trip pattern: it
loads up to 4,096 index members and sends one `DEL` per member. Chunked multi-key deletes can reduce
round trips because these keys share the scope hash tag; retain the generation bump, `Ci ≤ 4,096`
member bound, and invalidation behavior.

Relevant sources: [`flow_control.rs`](../../infrastructure/control/redis/src/flow_control.rs),
[`cache_store.rs`](../../infrastructure/control/redis/src/cache_store.rs),
[`plane.rs`](../../infrastructure/control/redis/src/plane.rs).

**In-memory entity store — retained history and global lock.**

Inbox claim, enqueue, and stats scan retained commands, including terminal entries, so they scale
with `I_tot` rather than pending commands. The reviewed implementation does not prune the terminal
history; the active-entry cap does not cap all retained history. A single mutex protects all
entities, and outbox lease/ack paths can scan across entities (`En`). These findings apply to the
in-memory implementation; they do not establish behavior for the durable store. Retention must
preserve command-id deduplication and receipt semantics.

Relevant source: [`in_memory.rs`](../../engine/runtime/src/entity/in_memory.rs).

### 6. Plugins, hosting, and telemetry

**Plugin index validation and resolution — cold path with large-index sensitivity.**

Index dependency validation scans all packages for each dependency and reparses matching versions,
approximately `O(P² · d)` for average dependency count `d`. PERF-00 B24 measured a `k=1.68` slope
from 100 to 8,000 packages, below the RFC's `k>=1.7` trigger, so PERF-06 WP1 was rejected and this
validation path remains unchanged. Candidate selection scans the index and sorts compatible
candidates, `O(P + Cand log Cand)`. PERF-06 WP2 now indexes entries by package id once per target
selection and borrows selected index entries, artifacts, and verified indexes instead of cloning
them per candidate. A 50-case, two-target differential test preserves lock bytes, consent requests,
and errors; the 80% allocation target remains unmeasured. Backtracking has an exponential worst case
for deep conflicting candidate trees; memoizing failures is plausible but can alter deterministic
candidate preference if designed carelessly.

These are package-management operations, not per-node runtime operations. No universal package-count
limit was established. The 8 MiB read cap found in the local cache is not proof that all verification
entry points enforce the same byte cap.

Relevant sources: [`manager.rs`](../../hosting/src/plugin_manager/manager.rs),
[`resolver.rs`](../../hosting/src/plugin_manager/resolver.rs),
[`verification.rs`](../../hosting/src/plugin_manager/verification.rs).

Package file verification materializes file contents in memory and hashes each file. Artifact cache
loads reread and rehash bytes. These remain linear in bounded package/artifact size. Wasm component
loads hash bytes and permissions before cache lookup; the LRU uses a `VecDeque`, making touch/lookup
`O(Cc)`. Wasmtime compilation cost is external and was not assessed.

`verify_index_at` also clones and persists the trust ledger during verification. That adds work
proportional to ledger size and persistence latency on this cold path. Persisting only when the
ledger changes could help repeated verification, but only if rollback, sequence, and durability
semantics remain identical; this is a measure-first candidate rather than a general quick win.

Relevant source: [`verification.rs`](../../hosting/src/plugin_manager/verification.rs).

**Compiler usage correction.**

`WorkflowCompiler::get_or_compile` has production call sites in the application planner, local
runner, runtime start/transition/wiring paths, and Host workflow registration. The earlier report's
claim that only `read_handle` and benchmarks call it is incorrect. The compiler and its synchronous
wait path remain relevant. Host registration calls validation/compilation synchronously inside an
`async` function before its next await; benchmark compilation misses and contention separately from
cache hits.

Relevant sources: [`planner.rs`](../../engine/core/src/application/plan/planner.rs),
[`runner.rs`](../../engine/runtime/src/local/runner.rs),
[`workflow.rs`](../../hosting/src/host/product/workflow.rs),
[`cache.rs`](../../engine/core/src/application/plan/compiler/cache.rs).

`wait_for_exit` in stale-plugin cleanup runs under `spawn_blocking`, which removes the direct risk
of blocking a Tokio worker thread. Blocking-pool saturation remains a theoretical concurrency
concern, not a confirmed bottleneck.

**Telemetry registration — inline macros can take the registry lock per emission.**

The custom OTLP recorder's `register` builds a key and locks the global series map. Flektor invokes
metrics macros inside frequently called helper methods; the `metrics` macro expansion registers
through the recorder each time the expression is evaluated. Thus, with the metrics feature and
recorder enabled, these call sites can pay key construction, dynamic-label allocation/sorting, and
the global mutex per emission. Holding a metric handle amortizes registration, but dynamic labels
need bounded handle caching or another appropriate design. The handle's atomic update path is
separate from this registration cost. Histogram bucket lookup is `O(log B)`; its floating-point
CAS loop can retry under contention, so it has no strict constant worst-case retry bound.

OTLP queues are bounded by record count (2,048 by default per signal), not by bytes. A byte bound
also depends on payload sizes. Queue overflow is handled by dropping/recording a drop rather than
blocking producers.

Relevant sources: [`metrics.rs` recorder](../../infrastructure/telemetry/src/metrics.rs),
[`metrics.rs` instrumentation](../../engine/host-api/src/telemetry/metrics.rs),
[`otlp.rs`](../../infrastructure/telemetry/src/otlp.rs).

**Plugin Host `Describe`.**

Each call parses descriptor JSON and computes the descriptor digest, work proportional to descriptor
bytes plus canonicalization. Caching the parsed descriptors and digest is safe if the server config
is immutable. Frequency is likely much lower than workflow execution; rank this as startup/control
plane work until call counts show otherwise.

Relevant source: [`server.rs`](../../hosting/src/plugin_host/server.rs).

### 7. Selected connectors and transport

**Decision table.** Each invocation resolves the resource and recomputes its canonical digest before
cache lookup. PERF-06 WP3 caches successfully parsed assets by that verified digest in an eight-entry
FIFO per handler; each distinct digest parses once while present. Size checks use a counting writer
instead of a serialized `Vec`, and a prebuilt input-name set avoids scanning every input for each
provided value. Parsing/evaluation remain `O(A_dt + R_rules · c)` on a cache miss and
`O(R_rules · c)` on a hit, within configured rule/match limits. The 21-test suite passes. B25's
before p50 at 10,000 rules was 50,162,300 ns; the after timing is pending because the Windows
`protoc.exe` exits with error 623 while building the benchmark SDK.

Relevant sources: [`provider.rs`](../../connectors/decision-table/src/provider.rs),
[`evaluation.rs`](../../connectors/decision-table/src/evaluation.rs).

**Reconcile.** The sorted-map merge is algorithmically appropriate. Building JSON row keys and
comparing them costs approximately `O((Rl + Rr) log(Rl + Rr) · key_bytes)` and uses `O(Rl + Rr)`
auxiliary storage. PERF-06 WP6 replaces `contains_key` followed by `insert` with one `entry` lookup
while preserving duplicate-row policy and key ordering; all 23 package tests pass.

Relevant source: [`contract.rs`](../../connectors/reconcile/src/contract.rs).

**SQL and Redis cache.** SQL result conversion is proportional to rows times columns and streams
within configured row/byte limits, keeping memory bounded by the configured maximum. Redis cache
serialization/compression and SHA-256 verification are linear in payload bytes and use payload-sized
memory; no stronger algorithmic defect was established in the reviewed paths.

Relevant sources: [`postgres.rs`](../../connectors/sql/provider/src/postgres.rs),
[`redis_provider.rs`](../../connectors/cache/provider/src/redis_provider.rs).

**DataFrame input.** The provider streams/verifies artifact bytes and now reuses that verified
SHA-256 digest instead of hashing the buffer again; inline input still hashes once. This removes one
`O(B)` pass from the artifact path. Polars materialization and execution remain external-library
costs and were not assigned a complexity beyond the visible input and configured memory limits.
The focused test and 30% digest-time target remain pending because the dependent
`flektor-plugin-host` build cannot run the installed `protoc.exe` (Windows error 623).

Relevant source: [`polars_engine.rs`](../../connectors/dataframe/provider/src/polars_engine.rs).

**S3 snapshot export.** The snapshot is serialized into one in-memory byte buffer, split into a
vector of borrowed chunk references, hashed per part, and uploaded one part at a time. Upload
latency therefore includes a round trip for each part. `chunk.to_vec()` creates a part-sized copy
for the current write; the chunk-reference vector is not a second full snapshot copy. Bounded
concurrency may reduce round-trip latency, with additional memory roughly proportional to
`concurrency × part_size`. `ArtifactStorePort::write_part` takes `(context, handle, bytes)` with no part index, so part order is
implied by call order and concurrent calls cannot express it. Concurrency is **not available**
without a port change; the opportunity is excluded.

Relevant source: [`snapshot.rs`](../../hosting/src/objects_s3/snapshot.rs).

**HTTP GraphQL response sizing — temporary full serialization.** PERF-06 WP4 now serializes the
already materialized response `Value` through a counting writer, keeping the same `O(B)` traversal
and configured byte limit without allocating a full serialized copy alongside the JSON value. The
configured response limit can be as high as 512 MiB. The B26 64 MiB before result was p50
34,650,200 ns with 537,052,929 allocated bytes; after timing and the focused package test are
pending because `protoc.exe` exits with Windows error 623.

Relevant source: [`adapter.rs`](../../connectors/http/provider/src/provider/adapter.rs).

**TypeScript WASM envelope encoding — retained payload buffers and late size rejection.**

`encodeEnvelope` still retains accepted field payloads before allocating the final envelope and
copying each payload. PERF-06 WP7 now computes UTF-8/JSON text first and checks the lower bound
`size + 7 + text.length` before `TextEncoder.encode`, while keeping the exact post-encoding check.
The accepted byte layout remains identical. In a clean Windows worktree, five 16 MiB rejected
calls per kind made zero `TextEncoder` calls after the change; baseline encoded 16,777,216 bytes
per UTF-8 call and 16,777,232 bytes per JSON call. The original PERF-00 B27 oversized lane used
`bytes`, so its 33,600 ns result is not comparable to this text/JSON measurement.

Relevant sources: [`envelope.ts`](../../sdk/typescript/packages/wasm/src/envelope.ts),
[`abi-catalog.ts`](../../sdk/typescript/packages/wasm/src/abi-catalog.ts).

**Connect-JSON conversion.** Response conversion can materialize a full JSON value, clone it, and
rebuild camel-cased structures. Recursive message canonicalization clones subtrees at each level,
costing up to `O(s · D_msg)` for message depth `D_msg`. Protobuf `bytes` become JSON numeric arrays
before base64 encoding, creating a high per-byte temporary-memory factor. Request field validation
searches descriptors linearly and allocates candidate names; a prebuilt field-name index can help
large descriptors.

Relevant sources: [`json_codec.rs`](../../hosting/src/transport_impl/connect_json/json_codec.rs),
[`proto_json.rs`](../../hosting/src/transport_impl/connect_json/proto_json.rs).

### 8. Scheduling, caches, and lower-priority observations

- `InMemoryScheduler::cancel_execution` and `pending_for` scan all timers (`O(P)`); a secondary
  execution index can help when many timers exist. Timer creation also creates one Tokio task.
- Durable schedule helpers reparse cron/calendar values for repeated occurrences. Backfill limits
  bound total work; cache parsed schedules if profiling identifies repeated parse cost.
- Redaction-plan and Wasm component LRUs use `VecDeque` operations with `O(Cc)` lookup/touch. Replace
  with a map-backed LRU only if cache capacities and profiles justify it.
- `ShardedMap` hashes keys and locks one of a fixed number of shards for ordinary access;
  `len`/`drain_all` take all shard locks. These are not leading concerns for normal point access.
- `BacklogPolicy::expire_candidates` sorts expired references using keys that clone `item_id`; a
  comparator over borrowed fields can avoid those key allocations. `BTreeSet` lookup in `admit` is
  `O(log K)`, effectively bounded here because `WorkClass` is a fixed four-variant enum.
- `batching_model.rs` and the volatile queue/scheduler are fixtures/benchmark helpers, not the
  production worker loop. They are excluded from production hot-path ranking.
- The TypeScript `runtime-api.ts` review covered selected ranges only. No conclusion is made about
  the full module or about `Array.shift()` performance.
- This pass also checked plugin activation/supervisor startup, the Linux sandbox, the TypeScript
  port-bridge stream loop, and HTTP, SSH, Shell, Docker, and Kubernetes providers. The inspected
  stream keeps one pending source event and command; the process and transfer providers enforce
  output, transfer, or time bounds. Sequential plugin startup is a cold lifecycle path. Other than
  the separately documented GraphQL and WASM envelope findings, these paths produced no additional
  finding strong enough to retain.

## Corrections and claims not carried forward

- The original suggestion to replace `serde_json::Map` broadly with `FxHashMap`/`IndexMap` and expect
  a 2–3x gain is unmeasured and risks deterministic serialization/hash behavior. It is not accepted.
- Replacing the custom admission controller with `tokio::sync::Semaphore` is not justified by a
  generic claim that a semaphore is lock-free. The current controller may encode resizing, fairness,
  cancellation, and queue ordering; compare behavior and benchmark before changing it.
- A `String` to `OperatorKind` representation change is a plausible compactness improvement, not an
  established bottleneck. Treat it as a small benchmark candidate.
- `Subscriptions::trim_settled_history` rebuilds indexes after trimming, but settled history is capped
  at 64 entries. This is bounded work and does not rank as a large-input asymptotic risk.
- In-memory event objects share snapshots through `Arc`; do not describe their in-memory journal as
  duplicating every before/after snapshot. The durable serialized event format is a separate path.
- Cloning an `ExecutionView` does not itself deep-copy the `Timeline`; the `Arc::make_mut` copy
  occurs when mutating a shared timeline.
- The compiler call-site correction and inline telemetry registration correction above supersede
  earlier claims that those paths were unused or that handle registration was purely hypothetical.
- OTLP record-count limits do not provide a byte-size bound. S3 retains the serialized snapshot
  buffer and a vector of chunk references; it does not create another full snapshot copy per part.
- `wait_for_exit` is in `spawn_blocking`; direct Tokio worker blockage is not supported by the
  inspected code.
- `ExprPlanCache` has no in-repository caller, and the readiness `spec.clone()` is an `Arc` clone;
  neither is a finding (see their sections).
- `FairScheduler` has no production caller, and stream pending windows are capped at 64; both
  findings are downgraded as described above.
- S3 part concurrency cannot be expressed through `ArtifactStorePort::write_part` (no part index).
- `collect_artifact_refs` clones at every visited JSON node, which is stronger than the original
  "clone to test thresholds" wording.

## Workload-based priority

| Workload | First paths to profile | Why |
| --- | --- | --- |
| Frequent workflow execution | Runtime transition clones, per-attempt snapshots, metrics registration, offload/redaction scans | Repeated per-node/per-attempt work can dominate at scale |
| Long-running durable executions | PostgreSQL event/view writes, timeline copy-on-write, incident derivation, replay validation | Costs grow with history and serialized state |
| Large expression inputs | `$distinct`, `$sort`, expression reference clones, JSON Schema `uniqueItems` | Deep JSON work repeats across elements/pairs |
| Many worker sessions | Broker task parsing and lock hold time | The same `Bt` payload is currently parsed per candidate session |
| High-throughput durable queues | PostgreSQL outbox lease batch size and transaction duration | Each accepted row is updated with a separate sequential statement |
| Large plugin registries | Index validation, candidate scans/sorts, backtracking clones | Package count and version conflicts determine work |
| Streamed large artifacts | Window credit scans, integrity rereads, S3 part round trips | I/O and in-flight-window limits determine latency/memory |
| Large HTTP or WASM payloads | GraphQL size validation and WASM envelope encoding | Full-size temporary serialization buffers raise peak memory |
| Local/in-memory entity workload | Inbox scans/history retention, global mutex, outbox scans | Cost grows with retained commands and entity count |

Do not combine these into one global severity score without representative call frequencies and
payload distributions.

## Optimization candidates and safeguards

| Candidate | Expected effect | Compatibility or correctness gate |
| --- | --- | --- |
| Cache canonical keys during `$distinct` and `$sort` | Removes repeated JSON traversal/serialization; `$distinct` expected `O(N²)` to expected `O(N)` | Preserve exact JSON equality, first-seen order, stable sort behavior, and collision correctness |
| Stream `$count` aggregation | `O(1)` auxiliary memory instead of collecting/cloning values | Preserve filtering, projection, and error semantics |
| Reuse immutable redaction plans and decision-table parse results (decision-table asset cache implemented in PERF-06) | Avoid repeated definition/asset parsing | Keep asset digest verification; key caches by trusted identity/digest; bound cache memory |
| Parse a broker task once per activation | `O(Ws · Bt)` to `O(Bt + Ws)` | Preserve worker selection order and deployment/placement checks |
| Cache metric handles or bound dynamic label handles | Avoid recorder mutex and key construction per emission | Preserve label cardinality/normalization and work with optional metrics feature |
| Index plugin package versions and retain shared references (resolver references implemented in PERF-06; WP1 index validation rejected at `k=1.68`) | Reduce validation scans and deep copies | Preserve signature trust, candidate ordering, deterministic resolution, and memory bounds |
| Remove the `Value::clone` in stream window inspection | Removes a clone per pending window per step | Keep `deny_unknown_fields` validation and error behavior; incremental counters are not adopted (set is capped at 64) |
| Batch flow-control reads; add execution/token secondary indexes | Reduce N+1 latency and namespace-wide scans | Version/migrate persisted adapter state and keep CAS/idempotency semantics |
| Batch PostgreSQL outbox lease updates | Reduce sequential SQL round trips and lock duration for large batches | Preserve per-job fencing tokens, attempt limits, payload validation, and quarantine |
| Batch Redis cleanup commands and index flow-control keys by execution | Reduce cleanup round trips and namespace scans | Preserve release idempotency, generation invalidation, standalone support, and bounded indexes |
| Count HTTP GraphQL output bytes without materializing a check buffer (implemented in PERF-06; after measurement pending) | Avoid a full serialized copy for large responses | Enforce the same configured byte limit and JSON serialization semantics |
| Bound WASM field encoding before allocating payloads (early UTF-8/JSON rejection implemented in PERF-06) | Cap rejected-input allocations and reduce accepted-input peak memory | Preserve ABI bytes, field ordering, and exact UTF-8/JSON encoding |
| Index or expire in-memory entity history | Make claim/stats depend on pending commands | Decide retention policy while preserving command deduplication and receipt lookups |
| Avoid unchanged definition writes and persist event deltas | Reduce commit I/O and history growth | Requires feature/contract review, migration design, replay compatibility, and verification of readers |
| Bounded concurrency for S3 part uploads | Reduce round-trip latency | Not available: `write_part` has no part index; requires a port change first |
| Replace linear LRU/timer scans | Improve large-capacity operations | Benchmark only at realistic capacities; the `FairScheduler` item is excluded (no production caller) |

Structural sharing (`Arc`, persistent collections), hash-map substitutions, cache sharding, and new
dependencies should be justified by measured allocation or contention profiles. Avoid adding
clones, locks, shared ownership, or abstraction layers without a concrete ownership or performance
reason.

## Measurement plan

Use release-mode benchmarks, identical machine/toolchain, warmup, and repeated samples. Report both
latency and allocation/peak-memory data where possible. Vary one size dimension at a time and record
the active feature/configuration.

| Area | Suggested workload |
| --- | --- |
| Replay | `H = 10², 10³, 10⁴`; vary `S`; compare full validate, cursor, `state_at`, and a new incremental-append lane. The existing benchmark fixture pushes to `events`, so it does not measure `append`. |
| Expressions | `$distinct`/`$sort` with 10²–10⁴ values and scalar vs nested JSON; include duplicate-heavy and all-unique arrays. |
| Planner/transition | `V = 10²–8192`, growing timeline, large outputs, retries; measure CPU and allocated bytes per transition/attempt. |
| Worker broker | `Ws = 1, 16, 64, 256`, task payloads from small to 64 KiB; measure time and lock duration. |
| Plugin manager | Indexes with increasing `P`, dependency density, candidate counts, and conflict depth; enforce any actual ingress byte limits. |
| PostgreSQL outbox | `J = 1, 16, 256, 1,000`; record query count, transaction duration, and lease throughput with valid and quarantined rows. |
| Decision table | 100 KiB–4 MiB assets, repeated invocation, 1–10,000 rules; separate digest, parse, and evaluation time. |
| Flow control/entity store | `K`, `Lm`, `I_tot`, and `En` from 10² to 10⁴; use both in-memory and latency-injected ports. |
| Redis cleanup | Vary flow-control namespace size and cache-index members through 4,096; measure Redis command count and elapsed time. |
| Streams/S3 | Window sizes and pending-window counts; simulated store latency; compare one vs bounded concurrent part writes only after client contract review. |
| HTTP/WASM payloads | GraphQL and envelope payloads near 2 MiB and configured HTTP limits; measure peak heap and allocated bytes, including oversized rejected fields. |
| Telemetry | Multi-thread inline macro emission vs cached handles, static vs dynamic labels, metrics enabled/disabled. |
| Storage/visibility | Measure serialized bytes and DB timings; run `EXPLAIN (ANALYZE, BUFFERS)` on representative plans with visibility enabled. |

Use existing benchmark lanes where applicable (`replay_benchmark`, `activation_cost_benchmark`,
`authoring_benchmark`, `stream_runtime_benchmark`, and `ipc_benchmark`). Do not infer speedups from
asymptotic improvement alone.

## Compatibility and repository constraints

Any change affecting canonical bytes, hashes, serialized state, event history, replay order, stable
errors, API surfaces, plugin verification, stream credits, cancellation, idempotency, or fencing
must be reviewed against the owning contracts and architecture. Check public Rust baselines under
`api/public-api/`; read feature 24 before changing persisted or published behavior. Prefer the owning
layer and keep internal errors typed. These findings do not justify `unsafe` or a dependency by
themselves.

The workspace prioritizes deterministic replay and bounded resource use. Performance changes must
preserve those properties and should be validated with the relevant focused benchmark and tests
when implementation work is requested.
