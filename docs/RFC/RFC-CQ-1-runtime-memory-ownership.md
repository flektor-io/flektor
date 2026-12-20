# RFC CQ-1: Runtime memory ownership

**Status:** proposed. No work package is implemented.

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
makes two deep copies of the execution snapshot. Identifiers are owned `String` values that are
cloned into every closure and record. Some signatures allocate for values they only read. This RFC
reduces those copies in six work packages, without changing any serialized byte, digest, protobuf
field, or stable error code:

| WP | Change | Expected effect | Compatibility risk |
| --- | --- | --- | --- |
| WP0 | Baseline measurements | evidence only | none |
| WP1 | Mutate the owned snapshot in transition closures instead of cloning it | one deep copy fewer per transition | none (internal) |
| WP2 | Copy-on-write subtrees in `ExecutionView` | the remaining copy becomes reference-count increments plus copies of written subtrees | medium: serialized type, replay |
| WP3 | `Arc<str>`-backed identifier newtypes | identifier clones stop allocating | medium: canonical forms, public API |
| WP4 | Deserialize from `&Value` instead of a cloned `Value` | removes one tree copy per call site | none |
| WP5 | Borrowing signatures and static error text in internal types | fewer allocations on read-only paths | low (internal only) |
| WP6 | Native `async fn` in traits that are never used as `dyn` | removes one boxed future per call | low |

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

### WP1: mutate the owned snapshot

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

Protobuf mapping: generated protobuf types keep `String`. Conversion happens at the transport
boundary, as AGENTS.md requires.

### WP4: deserialize from a borrowed `Value`

Replace `serde_json::from_value(value.clone())` with `T::deserialize(&value)`, and replace
`from_value(value)` with `T::deserialize(&value)` where the caller keeps using the value afterwards.
Error mapping stays at the same call site, so error codes and messages do not change.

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
| D2 | Expose `Arc<str>` identifier newtypes in the public SDK API | Accept, with `From<String>`, `From<&str>`, and `AsRef<str>` impls for migration |
| D3 | Change public error message fields to `Cow<'static, str>` | Defer; internal types first |

## Measurements

To be filled by WP0.
