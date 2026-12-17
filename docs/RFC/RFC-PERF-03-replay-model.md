# RFC PERF-03: Replay model state transitions and hashing

**Status:** implemented 2026-11-17 in code commit `a7cc23a`; pending validation on Linux:
`./scripts/sync_generated.sh --write --only api` (generate and review the public API snapshots),
`./scripts/check.sh api`, `./scripts/check.sh generated`, and `./scripts/check.sh`. On Windows, the
snapshot generator, API suite, and full check stop at D17 because `flektor-assemble` rejects an
include path as outside the workspace. The generated-artifact suite passes the authoring semantic
artifacts, then reports the registry mismatch `listeners.engine.maxConnections`. The Windows docs
suite passes 1,852 links. Results are recorded in
[the PERF-03 measurement session](../analysis/measurements/2026-11-17-perf-03-windows.md).

**Owners:** `engine/adapters` (`replay` module).

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), section 4
("Replay state — full-state patch conversion and hashing").

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B08-B11 need "before"
measurements first. Independent of the other RFCs.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) and [feature 09](../features/09-deterministic-replay-and-durable-execution.md)
(replay and durability). Replay hashes are persisted inside replay artifacts
(`before_hash`, `after_hash`, `state_hash`): **their bytes must not change**. Run
`git status --short` first. Implement the work packages (WP) in order and commit the complete code
change once so the after-measurement campaign can use a clean implementation revision.

## Summary and priority

`ExecutionReplay` event-by-event operations cost at least the full state size per event even for a
one-operation patch. This RFC makes the per-event patch cost proportional to the patch, makes the
state hash a single allocation-light pass, and gives builders an `append` that is not quadratic. The
asymptotic cost of `validate` stays `Theta(sum of state sizes)` because every event carries a
full-state hash that the verifier must recompute; this RFC reduces the constant, not the
exponent, for `validate`, and changes the exponent for `append`.

Priority: **lower than PERF-01, PERF-02, PERF-04.** Search of the tree found no production caller
of `append` or `add_checkpoint` and no production producer of event-by-event replays:
`SnapshotRepository::replay_for_view` (`engine/adapters/src/snapshot.rs`) builds snapshot-only
replays with `ExecutionReplay::from_snapshot`, for which `validate` returns early
(`initial.is_none()` with a snapshot). Event-by-event replays arise from imported artifacts, the
CLI (`apps/cli/src/commands/snapshot.rs`) and the benchmark. Implement after measuring B08 with
a realistic imported replay if the owners care about import latency.

## Evidence (verified in source)

All paths are under [`engine/adapters/src/replay/`](../../engine/runtime/src/adapters/replay).

### E1: each patch converts the whole state to `Value` and back

`model.rs`, private `apply_patch_to_state(patch, state, sequence)`:

```rust
let mut value = serde_json::to_value(&*state).expect(..);
patch.apply(&mut value).map_err(..)?;
*state = serde_json::from_value(value).map_err(..)?;
```

Cost per event: `O(S)` (`S` = serialized state size) regardless of patch size. Used by `validate`,
`state_at`, `state_after_events`, `ReplayCursor::advance` and `previous`, and
`apply_event_to_state` (used by `append`).

### E2: `ReplayState::hash` allocates several full copies

```rust
pub fn hash(&self) -> String { hash_json(&serde_json::to_value(self).expect(..)) }
fn hash_json(value: &Value) -> String {
    let bytes = serde_json::to_vec(&canonicalize(value)).expect(..);
    hash_bytes(&bytes)
}
fn canonicalize(value: &Value) -> Value { /* rebuilds objects through a BTreeMap and clones leaves */ }
fn hash_bytes(bytes: &[u8]) -> String { Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect() }
```

That is `to_value` (copy 1), `canonicalize` (copy 2, plus map rebuild), `to_vec` (bytes), then 32
`format!` allocations. The digest is over `serde_json::to_vec` of the key-sorted value, i.e.
compact JSON with serde_json number and string formatting (not the repository's canonical-number
profile). That byte sequence is the compatibility contract.

### E3: `append` replays the whole history for every call

```rust
pub fn append(&mut self, event: ReplayEvent) -> Result<(), ReplayError> {
    ...
    let mut state = self.state_after_events()?.ok_or(MissingInitialState)?; // applies all events
    apply_event_to_state(&mut state, &event)?;                              // verify + apply
    self.events.push(event);
}
```

`state_after_events` applies every existing patch from `initial`, so one `append` costs
`O(H * S)` and building `H` events with `append` costs `O(H^2 * S)`.

### E4: `ExecutionReplay` has public mutable fields

`pub header`, `pub initial`, `pub snapshot`, `pub checkpoints`, `pub events`. The benchmark builds
fixtures by `replay.events.push(..)`. Any cache of the running state held inside the struct can go
stale, so it is not used.

### E5: patch semantics that any fast path must preserve

`patch.rs` applies operations to a `serde_json::Value` using JSON pointers; `Replace` and
`Remove` check the old value; array index `-` appends; the typed round trip in E1 drops unknown
top-level keys (`ReplayState` has no `deny_unknown_fields`) and fills `#[serde(default)]` fields
when a top-level key is removed, and errors when `status` (no default) is removed or a field gets
the wrong type. Errors are `ReplayError` variants carrying the whole `path`.

## Goals and non-goals

Goals: byte-identical hashes; identical `Ok`/`Err` results (same variants and messages) for every
patch, valid or invalid; per-event apply cost proportional to the patch for eligible patches; a
non-quadratic builder path.

Non-goals: a different hash chain or Merkle structure (format change); changing
`REPLAY_SCHEMA_VERSION`; changing public signatures of existing methods.

## Decided design

### WP1. Streaming canonical hash

Replace `ReplayState::hash` internals. New private function in `model.rs` (or a new
`model/hash.rs` module, `mod hash;` next to `mod patch;`):

```rust
fn write_state_hash(state: &ReplayState) -> String
```

It feeds a `Sha256` through an `io::Write` adapter and writes exactly the bytes of
`serde_json::to_vec(&canonicalize(&serde_json::to_value(state)?))`:

- the top-level object with keys in byte order: `metadata`, `nodes`, `state`, `status`,
  `variables` (this is the sorted order of `ReplayState`'s `camelCase` field names; assert it in a
  test by comparing against the sorted keys of `to_value`), each emitted as `"key":` followed by
  the value;
- `status` via `serde_json::to_writer` of the string;
- every other `Value`: write recursively with the compact separators `,` `:` `{` `}` `[` `]`,
  object keys collected into a `Vec<&String>` and sorted with `str::cmp` (same order as
  `BTreeMap<String, _>`), strings and numbers through `serde_json::to_writer`
  (identical escaping and number formatting), `Null/Bool` literals as serde_json prints them.

Hex-encode the digest with `hex::encode` if `hex` is a dependency of `flektor-adapters`; otherwise
a single preallocated `String` and `write!(.., "{:02x}")`. Check `engine/adapters/Cargo.toml`
before adding any dependency (do not add one; implement the loop locally if `hex` is absent).

`hash_json(&Value)` (used for non-state values, if any call sites remain) can use the same value
writer. Keep `canonicalize` only for `comparable_bytes`, or reimplement it on the writer.

Test: a differential test keeps the old implementation as `hash_reference` and compares on a
corpus: empty state, every field populated, nested objects with permuted insertion order,
unicode and escape-heavy strings (`"\u0000"`, `"</script>"`, emoji), integers, floats (`1.0`,
`1e21`, `-0.0`), booleans, nulls, large arrays. Also assert the documented example digest in the
rustdoc of `ReplayState` still holds (`digest.len() == 64`).

### WP2. In-place patch application for eligible operations

Add `apply_patch_with_undo(patch: &JsonPatch, state: &mut ReplayState, sequence: u64) ->
Result<(), ReplayError>` and make `apply_patch_to_state` call it. For each `PatchOperation`:

1. Parse the pointer with `parse_pointer(path)`.
2. **Eligible** when `segments.len() >= 2` and `segments[0]` is one of `variables`, `state`,
   `metadata` (type `JsonMap`) or `nodes` (type `BTreeMap<String, Value>`). Then apply the
   operation to the field's map using the existing helpers: for a one-key remainder
   (`segments.len() == 2`) use the map-level add/replace/remove logic of `set_object_value` and the
   `Remove` branch, comparing old values exactly like `apply_operation` does (`get` the key, compare
   to `old`/`value`, return `PatchPrecondition`/`MissingPath`/`ExistingPath` with the full `path`);
   for deeper remainders obtain `&mut Value` for `segments[1]` and delegate to the existing
   `set_pointer`/`remove_pointer`/`get_pointer` machinery applied to the sub-pointer (build the
   sub-pointer string once with `join_pointer`).
3. **Not eligible** (anything else: root `""`, a single segment such as `/status` or `/state`, a
   top-level `status` path, unknown top-level keys): if any operation in the patch is not eligible,
   apply the whole patch through the previous `to_value(state)`, `apply_operation`, and
   `from_value` round trip. The old implementation deserializes once after all operations; doing a
   typed round trip after each fallback operation would reject a temporary invalid value such as a
   non-string `status` that a later operation repairs. Eligible-only patches use the in-place path.

The implementation must apply operations in order and stop at the first error exactly like
`JsonPatch::apply`. Because a failing operation after earlier successful ones leaves the old code
with the typed state **unchanged** (the old code only writes `*state` after the whole patch
succeeded), make the eligible fast path transactional: clone nothing up front, record an inverse
operation after each successful edit, and apply those inverses in reverse order if a later edit
fails. Keep the undo list small (one entry per operation) and test failing patches in the middle of
multi-operation patches. The whole-patch fallback retains the prior transactional typed round trip.

Differential test (mandatory): keep the old function as `apply_patch_to_state_reference`; generate
a deterministic corpus of states and patches (valid, invalid precondition, missing path, existing
path, array indices including `-`, out-of-range, `~0`/`~1` escapes, root and top-level paths,
unknown top-level keys, `status` replacement with non-string) and assert that results are
`Ok(state)`/`Err(variant)` identical, including the state after an error.

### WP3. Non-quadratic builder path

Add to `ExecutionReplay`:

```rust
pub fn append_from(&mut self, current: &mut ReplayState, event: ReplayEvent)
    -> Result<(), ReplayError>
```

Behavior: validate header and shape, check `event.sequence == last.sequence + 1`, verify
`before_hash == current.hash()`, apply `forward` to `current` with WP2, verify `after_hash ==
current.hash()`, push the event. On error `current` is left unchanged (apply to a clone only if
WP2 cannot guarantee transactional behavior; it does). The caller owns the running state, so the
method is `O(patch + S)` (one or two hashes). Re-implement `append(&mut self, event)` as:

```rust
let mut state = self.state_after_events()?.ok_or(MissingInitialState)?;
self.append_from(&mut state, event)
```

Public behavior of `append` is unchanged. Document in rustdoc that `append` is `O(H * S)` and
`append_from` is the incremental form. The new method is additive public API: regenerate
`api/public-api/` snapshots and review (`./scripts/sync_generated.sh --write --only api`).

### WP4. Cursor and `state_at`

`ReplayCursor::advance`/`previous` keep their signatures and call WP2/WP1 internally, so they get
the constant-factor gains automatically. `state_at` likewise. Do not change their return types.

### WP5. Benchmark fixture

Update `apps/benchmarks/benches/replay_benchmark.rs` only as PERF-00 specifies (lanes B09, B11).
The existing `fixture` pushes to `replay.events` directly and must stay as is; add a separate
fixture path that uses `append_from` for the new lane.

## Implementation plan (ordered)

1. Verify PERF-00 "before" files for B08-B11.
2. Implement WP1 with the hash differential test.
3. Implement WP2 with the patch differential test.
4. Implement WP3 with tests: equivalence of `append` and `append_from` on the same event sequence;
   failing event leaves `current` and `events` unchanged; wrong `before_hash` rejected with the same
   `StateHashMismatch`. Regenerate and review API snapshots.
5. Complete the focused tests, then commit the complete RFC implementation on a clean revision.
6. Re-run B08-B11; record "after" sessions.
7. Update [feature 09](../features/09-deterministic-replay-and-durable-execution.md) only if it describes
   `append` complexity or lists replay API methods (search `rg -n "append|ExecutionReplay"
   docs/features/09-deterministic-replay-and-durable-execution.md`); keep the document in sync.

## Test plan and commands

- `cargo test -p flektor-adapters --features testing replay --locked`.
- `cargo test -p flektor-app-benchmarks --bin replay_benchmark replay --locked`.
- `cargo test -p flektor-app-cli` if the CLI snapshot command tests touch replays.
- Before finishing: `./scripts/check.sh api`, `./scripts/check.sh generated`, then
  `./scripts/check.sh`.

## Validation notes (DEV series)

The replay model is in `flektor-adapters`, so its own tests run under `-p flektor-adapters`. Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before | After | Windows result (2026-11-17) |
| --- | --- | --- | --- |
| B08 `replay_validate` | linear in `H * S` | same slope; `p50` at least 3x lower; allocation blocks at least 70% lower (DHAT) | `k=0.962`; 8.83 ms at 10,000 events (4.29x lower); 2,082,355 allocation blocks (70.5% lower) and 163,851,846 bytes (80.0% lower) |
| B10 `replay_cursor_forward` | linear in `H * S` | same slope; `p50` at least 2x lower | `k=1.001`; 17.68 ms at 10,000 events (4.45x lower) |
| B09 `replay_append` (via `append`) | `k >= 1.7` | unchanged asymptotic complexity (documented) | `k=1.884`; remains quadratic-like; 208.46 ms at 800 events |
| B09 via `append_from` (new variant) | n/a | `k < 1.3` | `k=0.987`; 3.14 ms at 800 events |
| B11 `replay_state_size` | grows with state entries | `p50` lower; the patch-application term is independent of state size | `k=0.584`; p50 is lower at all sizes, reaching 10.51 ms at 1,000 entries versus 187.99 ms before. The full-state hashes still scale with serialized state size. |

The adapter replay tests passed 21/21 and the replay benchmark tests passed 4/4 on Windows. Every
existing B08-B11 timing digest matched its PERF-00 before workload; the new `append_from` lane used
the same event digests as B09 `replay_append`. The complete p50/p95 table and commands are in the
linked measurement session. Public API snapshots remain pending because the Windows generator stops
at D17; no generated file was edited by hand.

Differential tests for hash bytes and patch behavior must pass without any change to expected
values. Existing replay tests, including tampered-hash tests (`before_hash = "tampered"`), pass
unchanged.

## Compatibility and contract impact

- Hash bytes, replay JSON shape, `REPLAY_SCHEMA_VERSION`, error variants and messages: unchanged.
- Public API: additive `ExecutionReplay::append_from`; regenerate and review API snapshots.
- No persisted-state, protobuf or contract change.

## Risks and mitigations

- Semantic drift in WP2 for odd patches: mitigated by retaining the old typed round trip for a whole
  patch whenever it contains a non-eligible operation. This preserves cross-operation behavior such
  as temporarily replacing `status` with a non-string and repairing it later; the differential
  corpus compares that case and the eligible in-place path against the old implementation.
- Hash drift in WP1 (number formatting, escaping, key order under `preserve_order`): the writer
  uses serde_json's own formatting and an explicit key sort; the differential test runs with and
  without `serde_json/preserve_order` (`cargo test -p flektor-adapters --features` is not
  available; use a test that builds `Map`s with reversed insertion order to simulate it).
- Transactional behavior on error (WP2/WP3): covered by failing-in-the-middle tests.

## Rollback

The code WPs are grouped in commit `a7cc23a` so the timing campaign could run on a clean revision;
reverting it restores the previous implementation. The status and evidence close in a separate
documentation commit. The only public change is the additive `append_from`.

## References

- [`engine/adapters/src/replay/model.rs`](../../engine/runtime/src/adapters/replay/model.rs)
- [`engine/adapters/src/replay/model/patch.rs`](../../engine/runtime/src/adapters/replay/model/patch.rs)
- [`engine/adapters/src/snapshot.rs`](../../engine/runtime/src/adapters/snapshot.rs)
- [`apps/benchmarks/benches/replay_benchmark.rs`](../../apps/benchmarks/benches/replay_benchmark.rs)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
