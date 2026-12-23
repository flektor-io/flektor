# RFC CQ-1: Runtime memory ownership

**Status:** complete, 2026-12-23. WP0, WP1, WP2, and WP4 are implemented and measured. WP3 phases 2
and 4 were already in the baseline; phase 3 is closed with three targeted fixes in place of the
type migration; phase 1 is closed as not adopted, because no workload shows its cost. WP1b, WP5, and
WP6 are closed without source changes. See [Measurements](#measurements) and
[the WP3 decision](#wp3-decision-2026-12-23).

**Owners:** `engine/host-api` (`ExecutionView`, identifier newtypes, error types), `engine/runtime`
(commit loop, transition closures, control and stream commands), `hosting` (storage adapters that
build and persist `ExecutionView`), and `apps/benchmarks` (evidence).

**Code baseline:** commit `9986c0e62` on `dev`.

**Evidence:** [Code quality, memory ownership, and simplification analysis](../analysis/code-quality-memory-and-simplification.md),
findings M1 to M5.

**Related:** [CQ-2](RFC-CQ-2-rust-behavior-ownership.md) enables the clippy lints that find the
mechanical cases of this RFC. [Feature 24](../features/24-versioning-compatibility-and-contracts.md)
governs every serialized type touched here.

## How to use this RFC

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md) (persistence, replay,
and determinism), and [feature 24](../features/24-versioning-compatibility-and-contracts.md) before
starting. Run `git status --short` first and preserve other authors' changes.

Implement one work package (WP) per commit, in the order below, each with its tests and its
benchmark evidence. A WP must record a "before" and "after" measurement on the same machine with
the same command. If the "before" measurement does not show the cost this RFC claims, close the WP
as not adopted and record that here instead of implementing it. Comparison runs after the baseline
must be short, and no heavy build may run during a measurement.

## Summary

The engine copies more than its ownership requires on its hottest path. Each state transition
makes at least two deep copies of the execution snapshot, and WP0 found four on the node
completion path. Identifiers are owned `String` values that are
cloned into every closure and record. Some signatures allocate for values they only read. This RFC
reduces those copies in seven work packages, without changing any serialized byte, digest, protobuf
field, or stable error code:

| WP | Change | Expected effect | Compatibility risk |
| --- | --- | --- | --- |
| WP0 | Baseline measurements | evidence only | none |
| WP1 | Stop copying the owned view on the completion path (done) | −9 % to −12 % allocated blocks and −8 % to −9 % bytes on B39 (measured) | none (internal) |
| WP1b | Mutate the owned snapshot in other transition closures instead of cloning it (closed; not adopted) | no allocation reduction in the B39 gate workload | none (internal) |
| WP2 | Copy-on-write `nodes`, `state`, `variables`, and `TimelineEntry::matched_trigger` (done) | at 320 nodes versus WP1: store loads −57 %, allocated bytes −28 %, blocks −34 %, and end to end −21 % (measured) | public type change (D1 accepted); serialization unchanged |
| WP3 | `Arc<str>`-backed identifier newtypes | phases 2 and 4 already in baseline; phase 3 replaced by targeted fixes: −1.5 % to −3.7 % blocks on B39 (measured); phase 1 not adopted | medium: canonical forms, public API |
| WP4 | Deserialize from `&Value` instead of a cloned `Value` | implementation complete; B39 showed no material allocation change | none |
| WP5 | Borrowing signatures and static error text in internal types | closed; no eligible internal candidates after audit | low (internal only) |
| WP6 | Native `async fn` in traits that are never used as `dyn` (closed; not adopted) | no eligible traits | none (no source change) |

## Motivation

### Two full snapshot copies per transition

`Engine::commit_with_lane` (`engine/runtime/src/engine/commit.rs`) runs, on each attempt:

```rust
current.metadata.now = Some(transition_now);
let transition_base = current.clone();
Metrics::view_cloned(current.timeline.len());
let mutation = mutate(current).await?;
```

`mutate` receives `current` by value. Many mutation closures then start with a second copy:

```rust
let mut next = current.clone();
let mut statuses = StateKeys::status_map(&current.nodes);
statuses.insert(parent_node.clone(), NodeStatus::Waiting);
next.state = StateKeys::state_map_preserving(&current.state, &statuses);
```

There are 40 such sites in 11 production files, for example
`engine/runtime/src/engine/control/stream.rs`. `ExecutionView`
(`engine/host-api/src/domain/state/snapshot/durable.rs`) already shares `definition`, `event`,
`context`, and `config` through `Arc`. Everything else is owned and is copied twice: `state`,
`variables`, `nodes`, `kv_state`, `timeline`, `incidents`, `hook_results`, `control`, `pins`,
`pending_invocations`, and the extension maps. The cost grows with the size of the execution, not
with the size of the change.

### Identifiers are cloned `String` values

Node, control, invocation, delivery, and package identifiers are `String`. In `stream.rs`, a
single commit closure clones `job`, `control_id`, `parent_node`, `configuration_value`, and
`effective_value` before each attempt, and clones `control_id` and `parent_node` eight more times
inside the closure. The workspace has 9,347 `.clone()` calls in production code (3,682 in
`engine/runtime`), 499 `BTreeMap<String, _>`, and 5 `Arc<str>`.

### Allocation for read-only values

The workspace has 3,450 parameters typed `String` and 1,309 typed `Vec<T>`. Internal errors such
as `CoreError::InvalidCommand { reason: "…".into() }` allocate for literals. `stream.rs` line 85
deserializes with `serde_json::from_value(configuration.clone())`.

## Design

### WP0: baseline

Record, on the owner's machine and with a dedicated `CARGO_TARGET_DIR`:

- `allocation_count` and `allocation_profile` for a representative workflow;
- `runtime_benchmark`, `replay_benchmark`, and `stream_runtime_benchmark`;
- the `view_cloned` metric count and the mean timeline length for the same runs.

Store the numbers in this RFC under "Measurements". These are the reference for every later WP.

### WP1: stop copying the owned view on the completion path

WP0 located the copies that the B39 decision workload actually pays. Every node completion runs
the closure of `persist_complete_plain` (`engine/runtime/src/engine/completion/policy.rs`), which
made four deep copies of the execution view per node:

1. `transition_base = current.clone()` in `commit_with_lane` (kept; WP2 makes it cheap);
2. `materialize_view_outputs(…)` ended in `Cow::into_owned`, a full copy even when no blob output
   needed hydration;
3. `RuntimeExecutionState::new(current.clone(), …)` for the reducer;
4. `reduced.delta.materialize(&current)`, which is `materialize_owned(current.clone())`.

WP1 removes copies 2 to 4 without changing any type in `engine/host-api`:

- `Engine::materialize_owned_view_outputs` takes the owned view and returns it unchanged when
  nothing needs hydration. It replaces the copying `materialize_view_outputs` at every call site
  that already owned its view (completion, hooks, saga compensation, decisions, retries, reruns,
  execution control, and wakes), and the copying method is removed.
- The reducer receives the owned view, and the closure takes it back from `ExecutionState::view`.
- The delta is applied with `materialize_owned`. The few base values read afterwards are captured
  first in `CompletionBase` (revision, cancellation and history-warning flags) and `HookJobBase`
  (the identifiers a terminal hook job needs). `finalize_terminal_state` now takes a
  `HookJobScope`, and `HookJobScope::of` replaces two hand-written constructions.

A fifth copy remains inside the kernel: `persist_snapshot_and_timeline` builds an `after` view
that `TransitionDelta::from_transition` compares against the base. It is out of WP1 scope.

### WP1b: mutate the owned snapshot in other transition closures

Each closure that starts with `let mut next = current.clone()` is rewritten to:

1. read the old values it needs from `current` into locals (for example the node status map and the
   claim entry);
2. mutate `current` in place;
3. return `current` as the new snapshot.

`transition_base` keeps the pre-mutation copy for the commit, so the closure never needs a second
one. This is an internal change in `engine/runtime`. Its correctness check is that the existing
transition, replay, and conformance tests pass unchanged, and that committed mutations are
byte-identical, as confirmed by the replay fixtures.

Where a closure reads old values after partial mutation, the rewrite must capture them first. A
helper method on the owning type (for example `NodeStates::status_map`, see CQ-2 shape D) keeps that
capture explicit.

### WP2: copy-on-write subtrees

Wrap the large owned fields of `ExecutionView` in `Arc`:

```rust
pub struct ExecutionView {
    // unchanged scalar and Arc fields …
    pub state: Arc<JsonMap>,
    pub variables: Arc<JsonMap>,
    pub nodes: Arc<BTreeMap<String, NodeState>>,
    pub kv_state: Arc<BTreeMap<StateKey, StateEntry>>,
    pub timeline: Arc<Timeline>,
    pub control: Arc<ExecutionControl>,
    // …
}
```

Writers use `Arc::make_mut(&mut view.nodes)`, which copies a subtree only when it is shared. The
`transition_base` clone then costs one reference-count increment per field, and a transition copies
only what it writes.

Serialization: the workspace `serde` dependency already enables the `rc` feature, so `Arc<T>`
serializes and deserializes exactly as `T`. Field order, `skip_serializing_if`, `default`, and
`with` attributes stay as they are. Fields that use `with =` modules (`kv_state`) need their module
to accept `&Arc<T>`, or a thin adapter.

Field selection: wrap a field only if WP0 shows it is large or frequently copied. Small fields stay
owned, because `Arc` adds an indirection and an atomic operation.

Public API: `ExecutionView` fields are `pub`. Changing their types is a source-breaking change for
any consumer that constructs or matches on them. Before implementation, check whether
`api/public-api/` exposes `ExecutionView` through `flektor-sdk`. If it does, this WP needs owner
decision D1.

Determinism: `Arc` does not change iteration order (`BTreeMap` stays ordered) or values. Replay
fixtures and canonical digests must stay byte-identical.

Implementation: the owner accepted D1. WP0 showed that the in-memory execution store returns an
owned copy of the whole view on every load, and that each node completion loads the view about
three times (claim, claim reload, commit) besides the `transition_base` clone. At 320 nodes the
loads cost more than the transition itself. Because `Timeline` and node outputs were already
`Arc`, the copied weight was the node map and the JSON state maps.

- `flektor-contracts` adds `CopyOnWrite<T>`, a shared handle with `Deref`, and a `DerefMut` that
  calls `Arc::make_mut`. Cloning is a reference-count increment, an unshared write keeps the
  allocation, and a shared write copies the value once. Serialization, equality, and hashing are
  those of `T`, so serialized bytes, digests, and fixtures do not change.
- `ExecutionView::nodes`, `ExecutionView::state`, `ExecutionView::variables`, and
  `TransitionProjection::variables` use it. Call sites that read or mutate through method calls
  compile unchanged. Constructions add `.into()`, and the planner, which owns its variables, keeps
  its existing copy through `(*view.variables).clone()`.
- `kv_state` stays owned: it uses a dedicated serde module, and it is empty in B39.

The measured effect of these fields was below the estimate for allocated bytes (see
[Measurements](#measurements)): they were not the main allocation source.

Timeline follow-up: an allocation probe on a real 319-node B39 view located the main source.
`Timeline::push` calls `Arc::make_mut` on the whole entry vector, so a push on a timeline that the
store or the transition base still shares copies every entry: 4.3 MB and 26,041 blocks for 638
entries. Each entry's `matched_trigger` map accounted for 87 % of those bytes and 96 % of those
blocks. `TimelineEntry::matched_trigger` now uses `CopyOnWrite<JsonMap>`, which reduces a full
timeline copy to about 0.44 MB and 956 blocks. The remaining entry fields and the whole-vector copy
on push are a candidate for a later change (for example, shared entries).

### WP3: shared identifier newtypes

Introduce identifier newtypes backed by `Arc<str>` in `engine/host-api`, next to their owning
domain types:

```rust
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeId(Arc<str>);

impl NodeId {
    pub fn new(value: impl Into<Arc<str>>) -> Result<Self, ContractError> { /* existing validation */ }
    pub fn as_str(&self) -> &str { &self.0 }
}

impl Borrow<str> for NodeId {
    fn borrow(&self) -> &str { &self.0 }
}
```

- `Borrow<str>` keeps lookups such as `map.get("node-a")` working on `BTreeMap<NodeId, _>`.
- Validation moves into the constructor, so adapters stop repeating identifier checks.
- `#[serde(transparent)]` keeps JSON identical. `Ord` on `Arc<str>` compares contents, so ordered
  maps keep the same iteration order and canonical output.

Phasing, one commit per identifier:

1. `ControlId` and `DeliveryId` inside `engine/runtime` control and stream code (internal);
2. `InvocationId`;
3. `NodeId` for runtime maps (`nodes`, `pending_invocations`, status maps);
4. public-facing identifiers, only after owner decision D2.

The existing `String`-backed newtypes (`EntityKey`, `IdempotencyKey`, `DefinitionDigest`, and
others) move to `Arc<str>` only where WP0 shows that they are cloned on a hot path.

Source audit: `InvocationId` and the public `ExecutionId`, `RunId`, `NodeId`, `DefinitionHash`, and
`TransitionId` already use `Arc<str>` in the baseline. Their constructors validate input and expose
`TryFrom` plus `AsRef<str>`; an infallible `From<String>` would bypass that validation. Phases 2 and
4 need no source change. Phase 3's runtime maps still use `String` keys.

Protobuf mapping: generated protobuf types keep `String`. Conversion happens at the transport
boundary, as AGENTS.md requires.

#### WP3 phase 1 gate: `ControlId` and `DeliveryId`

This phase is blocked pending a representative before measurement. The existing
`stream_runtime_benchmark` constructs `StreamRunState` and clones delivery IDs while preparing the
fixture. Its measured loop calls only `stream_credits` and `validate_window_sequence`; it does not
exercise the runtime control or stream closures that the phase would change. Adding internal
wrappers without a measured path would not establish the expected allocation reduction. Resume this
phase when a benchmark covers those closures and records a same-machine before/after comparison.
Phase 2 (`InvocationId`) is already Arc-backed in the baseline, so it needs no source change; B39
continues to provide evidence that the identifier is exercised on the decision path.

### WP4: deserialize from a borrowed `Value`

Replace `serde_json::from_value(value.clone())` with `T::deserialize(&value)`, and replace
`from_value(value)` with `T::deserialize(&value)` where the caller keeps using the value afterwards.
Error mapping stays at the same call site, so error codes and messages do not change.

Implementation: runtime production call sites now deserialize borrowed flow-control records,
stream configuration and windows, control wake records, node definitions, asset pins, pending-gate
records, simulation suites, and tenant operator allow-sets. The remaining `from_value(...clone())`
matches under `engine/runtime/src` are test code. `cargo test --locked -p flektor-runtime --lib`
passed 1,220 tests with one ignored. The B39 before/after comparison is recorded under
[Measurements](#measurements): it did not show a material allocation change or regression.

### WP5: borrowing signatures and static error text

- Change internal functions that only read a `String` or `Vec<T>` parameter to take `&str` or
  `&[T]`. Use `impl Into<String>` where the callee sometimes stores the value. The clippy lint
  `needless_pass_by_value` from CQ-2 WP1 lists the candidates.
- Change internal error fields of the form `reason: String` to `reason: Cow<'static, str>`.
  `Display` output stays identical.
- Leave public error types unchanged unless owner decision D3 accepts the change.
- Replace `.find(…).cloned()` followed by a branch with a borrowed `find` and a clone only in the
  branch that needs an owned value.

### WP6: native async functions in traits

For each `#[async_trait]` trait, check whether any code uses it as `dyn Trait`
(`Arc<dyn …>`, `Box<dyn …>`, `&dyn …`):

- not used as `dyn`: remove `#[async_trait]` and use native `async fn`. If the trait needs
  `Send` futures, declare them with return-position `impl Future<Output = …> + Send`;
- used as `dyn`: keep it. Port traits at composition boundaries stay dynamic by design.

The `large_futures` lint already in the workspace guards against futures that grow too large once
they are no longer boxed.

## Alternatives considered

- **Persistent data structures (`im`, `rpds`).** Cloning becomes O(1) for the whole map, not just
  per subtree. It adds a dependency, changes iteration and serialization code paths, and affects
  `with =` modules. It should be reconsidered only if WP2 is adopted and WP0 shows that copying
  within one written subtree still dominates.
- **Interning identifiers in a global table.** It saves memory for repeated identifiers but adds a
  global lock or a lifetime to every identifier, and it complicates determinism across replays.
  `Arc<str>` gets most of the benefit with no global state.
- **`SmallVec` and `ArrayVec` for small collections.** Deferred. There is no evidence yet, and these
  types add code size.

## Compatibility

| Surface | WP1 | WP2 | WP3 | WP4 | WP5 | WP6 |
| --- | --- | --- | --- | --- | --- | --- |
| Canonical JSON and digests | unchanged | unchanged (serde `rc`) | unchanged (`transparent`) | unchanged | unchanged | unchanged |
| Persisted state and replay | unchanged | unchanged bytes; verify fixtures | unchanged bytes; verify fixtures | unchanged | unchanged | unchanged |
| Protobuf and WIT | unchanged | unchanged | unchanged (boundary conversion) | unchanged | unchanged | unchanged |
| Public Rust API | unchanged | possibly breaking (D1) | breaking for public identifiers (D2) | unchanged | unchanged unless D3 | possibly breaking for public traits |
| Stable error codes | unchanged | unchanged | unchanged | unchanged | unchanged | unchanged |

## Validation

For each WP:

- `./scripts/check.sh fast <package>` during iteration, then
  `./scripts/check.sh affected engine/host-api engine/runtime hosting` (or the touched owners);
- the replay and conformance suites in `engine/runtime`, unchanged;
- `./scripts/check.sh contracts` for WP2 and WP3;
- `./scripts/check.sh api` for every WP that touches a `pub` item in a published crate;
- the WP0 benchmark set, before and after, recorded in this RFC.

## Owner decisions

| ID | Decision | Recommendation |
| --- | --- | --- |
| D1 | Accept a source-breaking change to `ExecutionView` field types if it is exposed publicly | Accept before 1.0 if the public API baseline exposes it; otherwise not needed |
| D2 | Expose `Arc<str>` identifier newtypes in the public SDK API | Already satisfied by the baseline; retain fallible `TryFrom` to preserve constructor validation |
| D3 | Change public error message fields to `Cow<'static, str>` | Defer; internal types first |

## Measurements

### Method

The WP0, WP1, and WP2 numbers below come from the B39 `decision_stages` lane of
`decision_workflow_benchmark`, built with
`--release --features decision-workflow,stage-metrics,alloc-count`, with the same environment as
`./scripts/check.sh perf-gates` (10,240 response bytes, 50 samples, 5 warmup executions, one
round), on the owner's M5 MacBook. Workload digests are identical between runs.

`./scripts/check.sh perf-gates` passed at the baseline commit in 1,321 s, but it rebuilds
`flektor-host`, `flektor-sdk`, and the benchmark crate for every node count (about 5 minutes each),
and it prints only pass or fail. The figures below were therefore produced by building the binary
once with `cargo build --release --locked -p flektor-app-benchmarks --features
decision-workflow,stage-metrics,alloc-count --bin decision_workflow_benchmark` and running it
directly with the gate's environment for each node count. The four cells run in about 75 s.

### WP0 baseline and WP1 result

Baseline: commit `a832d7e40` (clean). WP1: the same commit with the WP1 change applied.

| Nodes | Blocks per execution | Bytes per execution | Peak live bytes | p50 end to end |
| ---: | --- | --- | --- | --- |
| 40 | 820,237 → 719,095 (−12.3 %) | 148.1 MB → 134.1 MB (−9.4 %) | −0.7 % | 79.5 ms → 79.4 ms |
| 80 | 2,348,591 → 2,075,619 (−11.6 %) | 389.2 MB → 353.3 MB (−9.2 %) | −0.6 % | 158.0 ms → 158.6 ms |
| 160 | 7,111,407 → 6,315,734 (−11.2 %) | 1,117.3 MB → 1,013.8 MB (−9.3 %) | −0.4 % | 323.0 ms → 322.5 ms |
| 320 | 22,548,192 → 20,424,088 (−9.4 %) | 3,481.5 MB → 3,191.0 MB (−8.3 %) | +0.3 % | 781.7 ms → 748.2 ms |

Growth exponent from 40 to 320 nodes: blocks 1.594 → 1.609, bytes 1.518 → 1.524. WP1 removes a
constant share of each transition's copies, so the exponent stays near 1.5. At 320 nodes the
`viewCloneTimelineEntries` stage counter reports 116,159 timeline entries copied per execution by
`transition_base` alone (an average of 363 entries per transition), which confirms that the
remaining per-transition copies grow with the execution. WP2 targets that growth.

End-to-end time is dominated by the simulated 1 ms HTTP latency per node, so it changes little.

### WP2 result

Baseline: WP1 (`315414f7c`). Same method and machine; workload digests identical.

| Nodes | Blocks per execution | Bytes per execution | p50 end to end | Store load per execution |
| ---: | --- | --- | --- | --- |
| 40 | 719,095 → 701,894 (−2.4 %) | 134.1 MB → 131.0 MB (−2.3 %) | 79.4 ms → 78.6 ms (−0.9 %) | 46 ms → 26 ms |
| 80 | 2,075,619 → 1,976,666 (−4.8 %) | 353.3 MB → 339.8 MB (−3.8 %) | 158.6 ms → 150.6 ms (−5.1 %) | 136 ms → 65 ms |
| 160 | 6,315,734 → 6,010,461 (−4.8 %) | 1,013.8 MB → 966.2 MB (−4.7 %) | 322.5 ms → 307.7 ms (−4.6 %) | 269 ms → 126 ms |
| 320 | 20,424,088 → 19,278,246 (−5.6 %) | 3,191.0 MB → 3,014.4 MB (−5.5 %) | 748.2 ms → 653.5 ms (−12.7 %) | 544 ms → 232 ms |

The transition stage went from 459 ms to 445 ms at 320 nodes. DHAT profiling of this lane did not
finish within 15 minutes, even at 80 nodes, so the timeline follow-up used a counting allocator on
a captured view instead.

### WP2 timeline follow-up result

Baseline: WP2 fields (`25cd39f77`). Same method and machine; workload digests identical. The last
column compares with the WP0 baseline.

| Nodes | Blocks per execution | Bytes per execution | p50 end to end | Bytes versus WP0 |
| ---: | --- | --- | --- | --- |
| 40 | 701,894 → 615,160 (−12.4 %) | 131.0 MB → 120.4 MB (−8.1 %) | 78.6 ms → 76.2 ms | −18.7 % |
| 80 | 1,976,666 → 1,555,873 (−21.3 %) | 339.8 MB → 288.9 MB (−15.0 %) | 150.6 ms → 146.7 ms | −25.8 % |
| 160 | 6,010,461 → 4,370,134 (−27.3 %) | 966.2 MB → 767.7 MB (−20.5 %) | 307.7 ms → 301.5 ms | −31.3 % |
| 320 | 19,278,246 → 13,428,039 (−30.3 %) | 3,014.4 MB → 2,296.6 MB (−23.8 %) | 653.5 ms → 594.0 ms | −34.0 % |

At 320 nodes the transition stage went from 445 ms to 347 ms, and p50 end to end is 24 % below
the WP0 baseline (781.7 ms).

### WP4 result

The before capture used clean commit `eba8ab1` and the after capture used clean commit `a7568b7`,
on the same Windows 11 Pro x86_64 machine with Rust 1.100.1. Both used 10,240 response bytes, 50
samples, 5 warmup executions, rate 25, and 1 ms simulated HTTP latency, and the same workload
digest for each node count. The release binary was built once per commit and run directly for all
four cells. Raw reports are kept under the ignored
`target/profiling/cq1-wp4-{before,after}-*.json` paths.

| Nodes | Blocks per execution | Bytes per execution | p50 end to end |
| ---: | ---: | ---: | ---: |
| 40 | 703,493 → 703,153 (−0.05 %) | 131.3 MB → 131.3 MB (−0.03 %) | 111.3 ms → 110.1 ms |
| 80 | 1,957,785 → 1,967,344 (+0.49 %) | 338.2 MB → 339.0 MB (+0.26 %) | 218.1 ms → 219.4 ms |
| 160 | 5,891,604 → 5,918,011 (+0.45 %) | 957.3 MB → 959.7 MB (+0.25 %) | 394.4 ms → 392.9 ms |
| 320 | 18,749,978 → 18,767,500 (+0.09 %) | 2,981.2 MB → 2,981.8 MB (+0.02 %) | 1,098.9 ms → 1,081.2 ms |

The block and byte changes range from −0.05 % to +0.49 % and −0.03 % to +0.26 % respectively;
the gate did not show a material allocation effect. The before and after workload digests match in
all four cells, and both reports identify their commit as clean.

### WP5 result

The Runtime all-target Clippy audit passes with `needless_pass_by_value` denied, so no internal
read-only `String` or `Vec<T>` parameters remain for this work package. The remaining owned reason
fields are public command values, serialized restart and backlog results, or data moved into durable
transitions. Changing those fields to `Cow` would alter public or persisted Rust types. WP5 is closed
without a source change; reopen it only if a new internal allocation site is identified.

### WP6 — dynamic-dispatch audit; closed without source changes

The runtime's `SourceTriggerPort`, `SnapshotSource`, `SnapshotArtifactStore`, and
`ToolArtifactSource` are used through trait objects, so their `#[async_trait]` adapters remain.
`InvocationPort` and `ExecutionCommandPort` are also used through trait objects: `RuntimePorts`
stores `Arc<dyn ...>`, port views return `&dyn ...`, and Host adapters construct those dynamic
ports. Their boxed-future signatures are required by these uses, so no eligible trait remains for
native async conversion.

The public API gate ran `cargo-public-api 0.52.0` for the default, no-default-features, and
all-features profiles of all six public Rust packages. All 18 snapshots matched on the current
Windows Rust 1.100.1 source, and `Cargo.lock` remained unchanged. The repository shell wrapper could
not launch because Windows denied Bash (`Bash/E_ACCESSDENIED`); the same `cargo public-api`
invocations were run directly from PowerShell with one build job. WP6 is closed without changing
source or public API baselines.

### WP1b decision: not adopted

The baseline and candidate were measured on Windows 11 Pro x86_64 with `rustc 1.100.1`, using
the same B39 `decision_stages` workload digest for each node count, 50 executions, 5 warmup
executions, a 10,240-byte response, rate 25, and 1 ms HTTP latency. The baseline was clean commit
`315414f7c`; the candidate had the WP1b source changes. The candidate values below average two
consecutive captures per node count; the baseline values are the recorded before capture.

| Nodes | Blocks per execution | Bytes per execution |
| ---: | ---: | ---: |
| 40 | 726,949 → 727,584 (+0.1%) | 135.0 MB → 135.0 MB (−0.1%) |
| 80 | 2,023,208 → 2,076,306 (+2.6%) | 350.1 MB → 353.3 MB (+0.9%) |
| 160 | 6,067,145 → 6,320,498 (+4.2%) | 996.5 MB → 1,014.9 MB (+1.8%) |
| 320 | 19,596,570 → 20,155,222 (+2.9%) | 3,137.4 MB → 3,176.1 MB (+1.2%) |

The B39 workload does not show the allocation reduction this WP requires. Close WP1b without
adopting its source changes; keep the benchmark captures in the ignored `target/profiling/` folder
as local evidence. Reopen the WP only with a representative transition workload that demonstrates
the cost of the affected closures and a same-machine before/after comparison.

### WP3 decision, 2026-12-23

**Gate.** A temporary probe gave every B39 node name a unique length, counted the allocations of that
size, and sampled one call stack in 499. Before this change, copies of node names were 44,740 of
529,383 blocks per execution at 40 nodes (8.5 %) and 600,800 of 3,139,779 at 160 nodes (19.1 %). The
cost that phase 3 claims is real, and it grows with the square of the node count.

**Attribution** at 80 nodes, 3,307 samples:

| Source | Share of name copies | Would `NodeId` map keys remove it? |
| --- | ---: | --- |
| `TransitionDelta::from_transition` clones the name of every node, changed or not | 11 % | not needed |
| `StateKeys::status_map` builds a full map to read one status | 11 % | not needed |
| Copies of the `nodes` map when a shared view is written | 12 % | yes |
| Copies of timeline entries | 11 % | yes, with a change to `TimelineEntry` |
| Planner snapshots and shared outputs | 6 % | yes |
| JSON state maps, whose keys are always `String` | most of the rest | no |

**Implemented.** The first two rows had defects that need no type change:

- `then_some((name.clone(), …))` evaluates its argument for every node. Both calls in
  `from_transition` now use `then` with a closure, so only changed nodes are copied.
- The completion commit and the pending-invocation check read one node's status directly.

The probe counts 17 % fewer name copies at 40 nodes and 19 % fewer at 160. Clean release binaries of
`ab05272` with and without the change ran three alternating pairs of 30 executions, on the same
Windows 11 machine with Rust 1.100.1, 10,240 response bytes, and 1 ms HTTP latency:

| Nodes | Blocks per execution | Bytes per execution | p50 end to end |
| ---: | ---: | ---: | ---: |
| 40 | 529,160 → 521,368 (−1.5 %) | 110.5 MB → 110.3 MB (−0.2 %) | 95.5 ms → 95.5 ms |
| 160 | 3,131,767 → 3,016,519 (−3.7 %) | 619.5 MB → 616.0 MB (−0.6 %) | 393.1 ms → 393.0 ms |

The allocation ranges do not overlap for blocks at either size. End-to-end and CPU times show no
measurable change.

**Phase 3 is not adopted.** `NodeId` keys could still remove at most about 31 % of the original name
copies, which is 3 % of all blocks at 40 nodes and 6 % at 160. In exchange, they change the public
types `ExecutionView`, `TimelineEntry`, and `TransitionDelta` and every map lookup by name. Given
that a 3.7 % reduction did not change any measured time, the cost is larger than the expected gain.
Reopen this phase if a workload shows node-name allocation in its CPU profile.

**Phase 1 is not adopted.** No benchmark, and no test that drives the engine, runs the control and
stream commit closures, so this RFC has no measurement for `ControlId` or `DeliveryId`. The number of
those clones is fixed per commit and does not grow with the execution, unlike the node names above.
As with WP1b, reopen the phase with a representative stream workload and a before measurement.

Validation: `flektor-contracts` library suite 1,655 passed; `flektor-runtime` library suite 1,249
passed, 4 ignored; none failed.
