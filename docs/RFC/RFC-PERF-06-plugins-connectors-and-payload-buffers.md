# RFC PERF-06: Plugin management, connector and payload-buffer paths

**Status:** implemented; pending validation on Windows: `cargo test --jobs 1 --locked -p
flektor-connector-http-provider`, `cargo test --jobs 1 --locked -p
flektor-connector-dataframe-provider`, `cargo build --jobs 1 --locked --release -p
flektor-app-benchmarks --bin domain_benchmark --features campaign-metrics` followed by the B25/B26
commands in the measurement session, `bun run test`, `bun run typecheck`, `./scripts/check.sh api`,
`./scripts/check.sh contracts`, and `./scripts/check.sh`. The package tests and benchmark build stop
at `protoc.exe` error 623; TypeScript checks lack `ajv`/`tsc`; API needs `cargo-public-api 0.52.0`;
contracts report existing generated digest drift; and the full check stops at D17. WP2 allocation
and WP5 digest-time targets remain unmeasured. Implementation commit: `d58bba2` (2026-11-16).
B25 and B26 meet their targets in [the macOS measurement session](../analysis/measurements/2026-12-04-perf-05-06-macos.md) on 2026-12-04.
WP1 is rejected because its before slope `k=1.68` is below the `k>=1.7` trigger. B27's supplemental
Windows comparison confirms early UTF-8/JSON rejection: five 16 MiB calls per kind made zero
`TextEncoder` calls after; baseline encoded 16,777,216 bytes per UTF-8 call and 16,777,232 bytes
per JSON call. Exact commands and results are in [the PERF-06 Windows measurement
session](../analysis/measurements/2026-11-16-perf-06-windows.md). No changes to public contracts or
connector inventories were needed.

**Owners:** `plugins/manager`, `connectors/decision-table`, `connectors/http`,
`connectors/dataframe`, `connectors/reconcile`, `sdk/typescript/packages/wasm`.

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), sections 6
("Plugin index validation and resolution") and 7 ("Selected connectors and transport": decision
table, reconcile, DataFrame, HTTP GraphQL response sizing, TypeScript WASM envelope encoding).

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B24-B27 need "before"
measurements first. Independent of PERF-01..05.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) (connectors never depend on core implementation crates or on
each other; import rule; typed errors; AAA tests), the owning connector README under
`connectors/<id>/`, and for connector changes the rule in AGENTS.md step 4: update the connector
inventory and its fiche when a connector changes (search `rg -n "decision-table" docs connectors/README.md`).
Run `git status --short` first. One commit per work package (WP).

## Summary

| WP | Change |
| --- | --- |
| WP1 | Plugin index dependency validation: build a version map once (`O(P^2 d)` to `O(P d)`) |
| WP2 | Dependency resolver: borrow selected packages instead of cloning the verified index per candidate; index candidates by package id |
| WP3 | Decision table: cache parsed assets by digest; size checks without serialization buffers |
| WP4 | HTTP GraphQL: enforce the response limit with a counting writer |
| WP5 | DataFrame: reuse the verified input digest instead of hashing the buffer again |
| WP6 | Reconcile: single tree lookup per row |
| WP7 | WASM envelope: reject oversized text/JSON fields before encoding them |

## Evidence (verified in source)

### E1: dependency validation is quadratic in packages

[`plugins/manager/src/plugin_manager/manager.rs`](../../hosting/src/plugin_manager/manager.rs),
`validate_index_dependencies(packages: &[PluginIndexEntry])`: for every package and every
dependency it executes `packages.iter().filter(|c| c.package_id == dependency.package_id)
.map(|c| Version::parse(&c.version)).collect::<Result<Vec<_>, _>>()` and then
`VersionReq::parse(..)`. That is `O(P * d * P)` with a `Version::parse` per matching candidate each
time. It runs from `PluginIndex::validate`, which `PluginTrustStore::verify_index_at`
(`verification.rs`) calls on every index verification. No package-count cap exists in the code;
the cache reads indexes with an 8 MiB bound (`read_bounded(.., 8 * 1024 * 1024)` in `cache.rs`),
but not every entry point is shown to enforce it.

### E2: the resolver clones the whole verified index for every candidate

[`plugins/manager/src/plugin_manager/resolver.rs`](../../hosting/src/plugin_manager/resolver.rs):
`SelectedPackage { registry: String, index: VerifiedPluginIndex, entry: PluginIndexEntry,
artifact: PluginArtifact }` is built by `select_candidates` with `index.clone()`, `entry.clone()`,
`artifact.clone()`. `resolve_pending` is a recursive backtracking search; for each candidate it
clones `state.pending`, `state.selected` (a `BTreeMap<String, SelectedPackage>`, so every selected
package's index is cloned again) and `state.active`. `select_candidates` scans every entry of every
index (`for index in indexes { for entry in &index.index().packages { if entry.package_id !=
request.package_id { continue; } ..`) and parses its version. The consumer of the selection,
`ComponentResolver::resolve`, reads `package.index.signed_by()`, `.payload_digest()`,
`.signature_bytes()`, `.index().sequence` and `package.registry`.

### E3: decision-table invocation redoes verification and parsing every time

[`connectors/decision-table/src/provider.rs`](../../connectors/decision-table/src/provider.rs),
`DecisionTableHandler::invoke` (a unit struct): resolve the pinned resource, compute
`canonical_request_digest(&payload)` over the asset, compare it with the resolved and pinned digests,
then `DecisionTableAsset::parse(payload)`
([`evaluation.rs`](../../connectors/decision-table/src/evaluation.rs)). `parse` first calls
`serialized_size(&payload)` (`serde_json::to_vec` into a throwaway `Vec`) to enforce
`DECISION_TABLE_MAX_ASSET_BYTES` (4 MiB), then `serde_json::from_value`, validates, and parses
every rule condition. `input_values` also calls `serialized_size` per input value
(`DECISION_TABLE_MAX_VALUE_BYTES` = 1 MiB) and checks unknown names with a nested scan
(`values.keys().any(|name| !self.inputs.iter().any(..))`, `I <= 64`). Evaluation is
`O(R)` over rules with a cancellation check every 256 rules; limits:
`DECISION_TABLE_MAX_RULES = 10_000`, `DECISION_TABLE_MAX_VALUES = 64`,
`DECISION_TABLE_MAX_MATCHED_RULES = 1_000`.

### E4: the GraphQL size check serializes the whole response into a buffer

[`connectors/http/provider/src/provider/adapter.rs`](../../connectors/http/provider/src/provider/adapter.rs),
`normalize_graphql_output`: `let bytes = serde_json::to_vec(&output)?; if bytes.len() as u64 >
max_bytes { return Err(GRAPHQL_RESPONSE_TOO_LARGE) }`. The `Vec` exists only to read its length. The
configured limit can be large (the analysis cites up to 512 MiB; verify against
`GraphqlConfig`/`response.max_bytes` limits in `connectors/http/src/` before relying on it).

### E5: the DataFrame input is hashed twice

[`connectors/dataframe/provider/src/polars_engine.rs`](../../connectors/dataframe/provider/src/polars_engine.rs),
`read_input`: the artifact branch streams chunks into a `Sha256` hasher and compares
`format!("sha256:{}", hex::encode(hasher.finalize()))` with the expected digest; after the `match`,
the function computes `let digest = hex::encode(Sha256::digest(&bytes));` over the complete buffer
again and returns it. For artifacts the two values are equal by construction (`bytes.len() ==
expected_size` is also verified).

### E6: reconcile looks the key up twice

[`connectors/reconcile/src/contract.rs`](../../connectors/reconcile/src/contract.rs),
`rows_by_key`: `if output.contains_key(&key) { match duplicate policy ... } output.insert(key, row);`
over a `BTreeMap<String, &Value>`. The merge algorithm itself (sorted `KeyUnion`) is appropriate and
is not changed.

### E7: the WASM envelope encoder checks the size after encoding each field

[`sdk/typescript/packages/wasm/src/envelope.ts`](../../sdk/typescript/packages/wasm/src/envelope.ts),
`encodeEnvelope`: for each field it calls `encodeValue(field.kind, field.value)` (for `utf8`
`new TextEncoder().encode(String(value))`, for `json` `new TextEncoder().encode(JSON.stringify(value))`)
and only then compares `size > maxEncodedBytes` (default `MAX_ENVELOPE_BYTES`, 2 MiB). A single
oversized text or JSON value is therefore fully stringified **and** fully UTF-8 encoded before the
`RangeError`. For accepted inputs the payloads are retained in an array and copied into the final
buffer: peak is at most about twice the envelope size (4 MiB at the limit), which is bounded and
not a finding.

## Decided exclusions

1. **S3 snapshot part concurrency** (analysis: "Bounded concurrency for S3 part uploads").
   `ArtifactStorePort::write_part(&self, context, handle: &ArtifactWriteHandle, bytes: Vec<u8>)`
   ([`engine/ports/src/ports/artifact/store.rs`](../../engine/host-api/src/ports/artifact/store.rs))
   takes no part index: part order is implied by call order. Concurrent calls cannot express the
   order without a port change. Not changed. A future RFC may add an indexed write method.
2. **Describe caching, Wasm component LRU, redaction-plan LRU, trust-ledger persistence.** Cold or
   small-capacity paths; the ledger persistence interacts with rollback/sequence durability. Not
   changed.
3. **Backtracking memoization in the resolver.** It can change candidate preference and therefore
   the deterministic lock output. Not changed; WP2 reduces the cost of each step only.
4. **Streaming JSON encoding for envelope `json` fields.** `JSON.stringify` has no streaming mode;
   bounding it needs a custom serializer. Only the post-stringify encode is avoided (WP7).
5. **Skipping asset digest verification in the decision table.** The connector re-verifies the
   resolved payload against the pinned digest as defense in depth; WP3 keeps it.

## Decided design

### WP1. Version map for index dependency validation

Replace the inner scan with a map built once per call:

```rust
let mut versions: HashMap<&str, Result<Vec<Version>, ()>> = HashMap::new();
for package in packages {
    let parsed = Version::parse(&package.version);
    let slot = versions.entry(package.package_id.as_str()).or_insert_with(|| Ok(Vec::new()));
    match (slot.as_mut(), parsed) {
        (Ok(list), Ok(version)) => list.push(version),
        (slot_ref, Err(_)) => *slot_ref = Err(()),   // poison: a referenced id with an invalid version errors
        _ => {}
    }
}
```

Then for each dependency: `let candidates = versions.get(id)` (missing id behaves as an empty list);
an `Err(())` entry returns `PluginError::Invalid("dependency version is invalid")` **only when a
dependency references that id** (as today, because the old code parsed versions only for matching
packages); `VersionReq::parse` errors keep their message; an empty or non-matching list returns
`"package dependency is missing a compatible indexed version"`. Preserve the order of checks
(version parse failure for matching candidates before requirement parse, as in the old iterator
chain `...collect::<Result<_,_>>().map_err(...)?; let requirement = VersionReq::parse(..)...`).
Cache the parsed `VersionReq` per distinct requirement string only if profiling shows it matters.

Complexity: `O(P + P*d)` expected. Tests: existing index validation tests in
`manager.rs`/`plugins/manager/tests`; add a differential test (old function copied into the test
module) over generated indexes: valid chains, missing dependency, incompatible range, invalid
version on a referenced package, invalid version on an unreferenced package (must still pass), and
duplicate package ids with multiple versions.

### WP2. Borrowed selection and indexed candidates

2a. Make selection borrow from the indexes the resolver already holds:

```rust
struct SelectedPackage<'a> {
    registry: &'a str,
    index: &'a VerifiedPluginIndex,
    entry: &'a PluginIndexEntry,
    artifact: &'a PluginArtifact,
}
struct ResolverState<'a> { pending: Vec<ResolutionStep>, selected: BTreeMap<String, SelectedPackage<'a>>, active: BTreeSet<String> }
```

`ResolverContext<'a>` already holds `indexes: &'a [VerifiedPluginIndex]`, so the references are valid for
the whole resolution. `select_candidates` returns `Vec<SelectedPackage<'a>>` built from
`(index, entry, artifact)` references with `registry: index.registry_id()` (equal to
`request.registry` by the `index.registry_id() != request.registry` filter). Cloning a state now
copies references, not indexes. Adjust `validate_adapter_packages`, `resolve` (uses `package.index`,
`package.entry`, `package.artifact`, `package.registry` through references) and the
`ComponentLockPackage` construction (clone only the fields that are stored in the lock, exactly as
today).

2b. Index candidates by package id once per `resolve`:

```rust
by_package: Vec<HashMap<&'a str, Vec<&'a PluginIndexEntry>>>   // one map per index, same order
```

built in `ComponentResolver::resolve` (or lazily in `ResolverContext::new`) and used by
`select_candidates` instead of scanning `index.index().packages`. Preserve candidate semantics:
iterate indexes in order, entries in index order (the `Vec` keeps insertion order), then
`candidates.sort_by(|l, r| r.0.cmp(&l.0))` by descending version exactly as now (stable sort; keep
the `AmbiguousArtifact` and `validate_permissions` behavior).

Result must be byte-identical for any input: the resulting `ComponentLock` and error values are the
contract. Tests: the existing resolver tests (`plugins/manager` `tests/` and unit tests) pass
unchanged; add a golden test running a multi-package, multi-target project through both the old and
new resolver (copy the baseline into a `#[cfg(test)] mod reference`) and comparing `ComponentResolution`
(lock and consent requests) for 50 generated projects, including one with conflicting dependency
requirements to exercise backtracking.

### WP3. Decision table: parsed-asset cache; counting size checks

3a. Make the handler stateful:

```rust
struct DecisionTableHandler { assets: Mutex<AssetCache> }
struct AssetCache { entries: HashMap<String /* digest */, Arc<DecisionTableAsset>>, order: VecDeque<String>, capacity: usize /* 8 */ }
```

(std only; the crate's dependencies stay as they are.) In `invoke`, after the existing digest
verification (`resolved_digest == actual_digest && pin.digest == actual_digest`, unchanged and still
executed on every call), look up `actual_digest` in the cache; on a miss `DecisionTableAsset::parse`
the payload and insert (evict the oldest beyond capacity). Wrap the asset in `Arc` and call
`DecisionEvaluator::new(&asset)`. Never cache failures. Poisoned mutex: bypass the cache (parse),
like `ExprPlanCache`. Because the digest is a SHA-256 of the canonical content, a cached asset for a
digest is the asset for exactly that content.

3b. Replace `serialized_size(value)` (it builds a `Vec`) with a counting `io::Write` that aborts when
the limit is exceeded, used for `DECISION_TABLE_MAX_ASSET_BYTES` and
`DECISION_TABLE_MAX_VALUE_BYTES` checks. Behavior identical (`LimitExceeded`).

3c. `input_values`: build a `HashSet<&str>` of declared input names once per asset (store it in the
parsed asset as `input_names`), replacing the nested scan.

Registration changes: `registration()` creates `Arc::new(DecisionTableHandler::default())` per call;
keep `Default` (empty cache). Tests: repeated invocation with the same digest parses once
(expose a `#[cfg(test)]` parse counter), results identical to the uncached path, a changed asset
(different digest) re-parses, eviction at capacity, mutex poisoning bypass. Update the connector's
README/fiche if it states per-invocation parsing (search first).

### WP4. GraphQL response limit with a counting writer

In `normalize_graphql_output` replace the `to_vec` with:

```rust
struct LimitCounter { written: u64, limit: u64, exceeded: bool }
impl std::io::Write for LimitCounter { /* add len; if written > limit { exceeded = true; return Err(io::Error::other("limit")) } */ }
```

```rust
let mut counter = LimitCounter { written: 0, limit: max_bytes, exceeded: false };
match serde_json::to_writer(&mut counter, &output) {
    Ok(()) => {}
    Err(_) if counter.exceeded => return Err(/* GRAPHQL_RESPONSE_TOO_LARGE, same message and kind */),
    Err(error) => return Err(OperatorError::invalid(error.to_string())),
}
```

Same limit semantics (`bytes.len() > max_bytes` fails; `==` passes), same error. Tests: output exactly at the limit passes, one byte over fails with the same code, nested output near the limit, and a unit test that peak allocation is independent of size is not required (the B26 lane records it).

### WP5. DataFrame: reuse the verified digest

In `read_input`, make the artifact branch yield `(bytes, Some(hex_digest))` where `hex_digest` is the
`hex::encode(hasher.finalize())` already computed for verification (compute it once, compare
`format!("sha256:{hex}") == *digest`), and the inline branch yield `(bytes, None)`. After the `match`
and size checks: `let digest = digest.unwrap_or_else(|| hex::encode(Sha256::digest(&bytes)))`. The
returned `(Vec<u8>, String)` is unchanged. Tests: artifact input and inline input both return the
same digest as before for the same bytes; a digest mismatch still fails with `Conflict`.

### WP6. Reconcile: `entry`

```rust
match output.entry(key) {
    Entry::Occupied(mut slot) => match policy { "error" => return Err(DUPLICATE_KEY), "first" => {} , "last" => { slot.insert(row); }, _ => return Err(invalid policy) },
    Entry::Vacant(slot) => { slot.insert(row); }
}
```

Duplicate-policy order of evaluation must be unchanged (the invalid policy error is only returned
when a duplicate occurs, as today). Tests: the existing reconcile tests; add duplicate policies
`error`, `first`, `last`, invalid policy with and without a duplicate.

### WP7. WASM envelope: early size rejection

In `encodeEnvelope`, for `utf8` and `json` fields compute the text first, reject when
`size + 7 + text.length > maxEncodedBytes` (a UTF-16 code unit encodes to at least one UTF-8 byte, so
`text.length` is a lower bound of the payload length), and only then call `TextEncoder.encode`. The
error is the existing `RangeError('envelope encoded size exceeds <max>')`. Keep exact post-encoding
check for the remaining cases. Refactor `encodeValue` into `textOf(kind, value)` and
`encodeValue`, preserving the `TypeError` for non-serializable JSON and `String(value)` semantics.
Tests (`sdk/typescript/packages/wasm/src/__tests__/envelope.test.ts`): oversized `utf8`/`json` field
rejects with the same error; a field of exactly the limit passes; multi-byte text whose UTF-16 length
is below the limit but UTF-8 length exceeds it still rejects (post-check); the byte layout of
accepted envelopes is byte-identical to the baseline (golden bytes).

## Implementation plan (ordered)

1. Confirm PERF-00 "before" files for B24-B27.
2. WP6, WP5, WP4 (smallest; independent connectors). One commit each.
3. WP1, then WP2 (plugin manager; run its full test suite after each).
4. WP3 (decision table).
5. WP7 (TypeScript).
6. Run B24-B27 and record "after" sessions. Update connector docs/fiches if they describe changed
   behavior.

## Test plan and commands

- Rust iteration: `./scripts/check.sh fast flektor-plugin-manager`, `fast
  flektor-connector-decision-table`, `fast flektor-connector-http-provider`, `fast
  flektor-connector-dataframe-provider`, `fast flektor-connector-reconcile`.
- Focused: `cargo test -p flektor-plugin-manager`, `cargo test -p flektor-connector-decision-table`,
  `cargo test -p flektor-connector-http-provider`, `cargo test -p flektor-connector-reconcile`,
  `cargo test -p flektor-connector-dataframe-provider` (check which tests need external services
  and report those that could not run).
- TypeScript: from `sdk/typescript/packages/wasm`, `bun run test` (it preloads the engine through
  `../../scripts/test-engine-preload.ts`) and `bun run typecheck`.
- Before finishing: `./scripts/check.sh affected flektor-plugin-manager flektor-connector-decision-table
  flektor-connector-http-provider flektor-connector-dataframe-provider flektor-connector-reconcile`,
  `./scripts/check.sh api`, `./scripts/check.sh contracts` (TypeScript surface), then
  `./scripts/check.sh`.

## Validation notes (DEV series)

The edited Rust code is in `flektor-plugin-manager` and connector crates; changes to `flektor-connector-*` or `flektor-plugin-sdk` also trigger the assembled SDK API check in `./scripts/check.sh affected`. Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before | After |
| --- | --- | --- |
| B24 `plugin_index_validate` (8,000 packages, 2 deps) | `k >= 1.7` | `k < 1.3`; `p50` at least 50x lower at the largest size |
| plugin resolution (new lane or unit timing, 1,000-package index, depth-8 dependency chain, 20 candidates) | index cloned per candidate | allocation bytes at least 80% lower; identical lock |
| B25 `decision_table_invoke` (10,000 rules, first rule hits, 4 MiB asset) | parse + hash each call | `p50` at least 30% lower (hash remains); parse count 1 per distinct digest |
| B26 `graphql_size_check` (64 MiB response) | extra full-size `Vec` | peak extra allocation under 64 KiB; `p50` not higher |
| DataFrame input read (artifact, 256 MiB) | two SHA-256 passes | one pass (CPU time at least 30% lower for the digest part) |
| B27 `encode_envelope` oversized 16 MiB `utf8`/`json` | full `TextEncoder` allocation before rejection | no encoded copy allocated before rejection; heap delta at most the text itself |

A finding whose "before" does not match the table is rejected and noted here.

## Windows results (2026-11-16)

- **WP1 rejected:** the PERF-00 B24 slope is `k=1.68` across 100–8,000 packages, below the
  required `k>=1.7` trigger. The 8,000-package p50 is 443,560,400 ns. The version-map optimization
  was not implemented.
- **WP2 implemented:** selected packages borrow index entries and artifacts, and candidate entries
  are indexed once by package id. A differential test compares lock bytes, consent requests, and
  errors across 50 generated requirement combinations and Linux/Windows targets. Its allocation
  reduction target has no dedicated before/after allocation lane yet.
- **WP3 implemented:** each handler retains at most eight successfully parsed assets by verified
  digest. The 21-test suite passes; its cache test confirms one parse per digest and reparsing after
  content changes. B25 after timing could not build on Windows because `protoc.exe` exits with
  error 623. The matched macOS session on 2026-12-04 records p50 32.7% lower, meeting the 30% target.
- **WP4 implemented:** GraphQL output is counted through `serde_json::to_writer`, preserving the
  limit error. B26's 64 MiB before result was p50 34,650,200 ns with 537,052,929 allocated bytes;
  the Windows after timing and focused package test are blocked by `protoc.exe` error 623. The
  matched macOS session on 2026-12-04 meets the target: p50 is 6.7% lower and the peak is 2,184
  bytes above two copies of the input.
- **WP5 implemented:** artifact input reuses its verified SHA-256 digest, while inline input still
  hashes once. The focused package test and 30% digest-time measurement are pending because the
  dependent `flektor-plugin-host` build cannot run `protoc.exe` (Windows error 623).
- **WP6 implemented:** `BTreeMap::entry` replaces the duplicate membership lookup; all 23 reconcile
  tests pass.
- **WP7 implemented:** UTF-8/JSON text length is checked before `TextEncoder.encode`; the exact
  post-encoding check remains. The 4-case differential test passes. In a clean worktree, B27's
  supplemental five-call comparison measured baseline/after p50 2,029,600/1,200 ns for UTF-8 and
  2,473,500/1,076,000 ns for JSON. Baseline encoded 16,777,216 and 16,777,232 bytes per rejected
  call; after encoded zero bytes. The original PERF-00 B27 16 MiB lane exercised `bytes`, so its
  33,600 ns rejection result is not used as evidence for text/JSON.

The manager, decision-table, and reconcile full package suites pass with 120, 21, and 23 tests.
The exact platform blockers, commands, and measurement context are recorded in the session linked
above. The TypeScript package's standard `bun run test` and `bun run typecheck` could not start
because `ajv` and `tsc` are not installed; `bun install --frozen-lockfile` failed with `EBADF`
while accessing Bun's temporary directory. A dependency-free differential Bun test passed all four
WP7 cases. `./scripts/check.sh docs` passed with 1,728 links. `./scripts/check.sh api` stopped
because `cargo-public-api 0.52.0` is not installed. `./scripts/check.sh contracts` reported
authoring/schema/contract digest drift, including `transport/src/contract_bundle.rs`, already
recorded by PERF-02; PERF-06 does not change those inputs. The one full `./scripts/check.sh` attempt
passed the disk guard and stopped at `flektor-assemble` D17 because an include path is outside the
workspace. These existing environment/baseline blockers do not change connector or API contracts.

## Compatibility and contract impact

- Plugin lock files, consent requests and index validation errors must stay byte-identical; the
  golden/differential tests are the gate. No change to signed metadata, trust ledger or
  verification order.
- Connector contracts, descriptors, error codes and limits are unchanged. WP3 adds no config and
  no dependency. The connector inventory/fiche changes only if it documents parsing behavior.
- Public API: none expected. If `SelectedPackage`/resolver types are private (they are), no
  snapshot change; run `./scripts/check.sh api`.
- TypeScript: `encodeEnvelope`'s signature and output bytes are unchanged.

## Risks and mitigations

- WP2 lifetimes make `ResolverState` generic over a lifetime; keep helper signatures simple by
  threading `'a` through `ResolverContext<'a>` and `ResolverState<'a>` only.
- WP3 cache invalidation: keyed by content digest, so no invalidation is needed; entries are bounded
  (8 assets, each at most 4 MiB serialized), i.e. bounded memory per handler.
- WP7 early rejection must never accept anything the post-check would reject; it only rejects
  earlier, and the post-check remains.

## Rollback

Independent commits; revert any. No persisted state or wire format is involved.

## References

- [`plugins/manager/src/plugin_manager/manager.rs`](../../hosting/src/plugin_manager/manager.rs),
  [`resolver.rs`](../../hosting/src/plugin_manager/resolver.rs),
  [`verification.rs`](../../hosting/src/plugin_manager/verification.rs),
  [`cache.rs`](../../hosting/src/plugin_manager/cache.rs)
- [`connectors/decision-table/src/provider.rs`](../../connectors/decision-table/src/provider.rs),
  [`evaluation.rs`](../../connectors/decision-table/src/evaluation.rs)
- [`connectors/http/provider/src/provider/adapter.rs`](../../connectors/http/provider/src/provider/adapter.rs)
- [`connectors/dataframe/provider/src/polars_engine.rs`](../../connectors/dataframe/provider/src/polars_engine.rs)
- [`connectors/reconcile/src/contract.rs`](../../connectors/reconcile/src/contract.rs)
- [`sdk/typescript/packages/wasm/src/envelope.ts`](../../sdk/typescript/packages/wasm/src/envelope.ts)
- [`engine/ports/src/ports/artifact/store.rs`](../../engine/host-api/src/ports/artifact/store.rs)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
