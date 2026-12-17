# RFC PERF-01: Expression, JSON Schema and fingerprint hot paths

**Status:** implemented (2026-11-16; code and tests in `2159e86d3c2b1a4ad661d6d50f61279e68b82a98`).
The Windows B01-B06 after session is [recorded here](../analysis/measurements/2026-11-16-perf-01-windows.md).
B03 is rejected because its before slope was `k=1.04`, below the RFC's `1.2` threshold; WP4d is
omitted because the B05/B06 lanes do not exercise `$ref`. B01's allocation bytes fell by 62.27%,
short of the 80% target, while its p50 improved and its code path no longer collects selected values.
The Windows API and full-check gates stop at D17; contract/generated checks report checked-in digest
drift. Pending on Linux: `./scripts/check.sh api`, `./scripts/check.sh`, and
`cargo fmt --all -- --check`. Windows `./scripts/check.sh contracts` and
`./scripts/check.sh generated` failed on checked-in source/generated digest drift; no contract
artifacts were regenerated.

**Owners:** `engine/expressions`, `plugins/api` (package `flektor-plugin-sdk`), `engine/domain`
(workflow hashing).

**Source analysis:** [Algorithmic performance review](../analysis/algorithmic-performance.md), sections
"Canonical JSON, fingerprints, and workflow graphs" and "Expressions and JSON Schema".

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree. Symbols were
verified at that commit; recheck before editing.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) lanes B01-B06 must have "before"
measurements first. No other RFC depends on this one.

## How to use this RFC (read first)

A session implementing this RFC needs no other context. Read, in order:
[AGENTS.md](../../AGENTS.md) (import rule: every item is imported at the top of its module, no
inline `crate::` paths; tests use Arrange/Act/Assert; no comments that restate code; typed errors),
[feature 24](../features/24-versioning-compatibility-and-contracts.md) (fingerprints and
canonical JSON are compatibility-sensitive), and this RFC. Run `git status --short` and preserve
existing changes. Implement the work packages (WP) in order; each WP is a separate commit.

## Summary

Four localized changes remove repeated deep-JSON work without changing any observable result:

- WP1: `$distinct` goes from `O(N^2 * M)` to expected `O(N * M)` using exact equality inside hash
  buckets.
- WP2: `$sort` computes each canonical sort key once.
- WP3: `$count` / `$length` stop collecting and cloning selected values.
- WP4: JSON Schema `uniqueItems` goes from `O(N^2 * M)` to expected `O(N * M)`; pattern lookup
  becomes a map lookup; per-child JSON pointer allocation is removed.
- WP5: `DocumentHash::canonicalize_set` computes each sort key once.

One finding is explicitly **not** implemented here (see "Decided exclusions").

## Evidence (verified in source)

### E1: `$distinct` is quadratic and re-canonicalizes both operands per comparison

File: [`engine/expressions/src/aggregate.rs`](../../engine/core/src/expressions/aggregate.rs),
function `AggregateEvaluator::evaluate_collection`, arm `"$distinct"`:

```rust
let mut output = Vec::new();
for item in items {
    if !output.iter().any(|existing| {
        JsonValue::canonicalize_json(existing) == JsonValue::canonicalize_json(item)
    }) {
        output.push(item.clone());
    }
}
```

`JsonValue::canonicalize_json` is `CanonicalJson::canonicalize` (deep copy with recursively
sorted object keys, [`engine/domain/src/utils/canonical_json.rs`](../../engine/host-api/src/domain/utils/canonical_json.rs)).
For `N` pairwise-distinct items of size `M` the loop performs `N(N-1)/2` comparisons, each
building two canonical copies: `O(N^2 * M)` time and allocation. `N` is bounded by
`MAX_ARRAY_ITEMS = 10_000` (checked just before the `match`), so up to about `5 * 10^7`
comparisons are reachable by one expression.

Equality semantics that must be preserved exactly: `serde_json::Value` `PartialEq` on the
canonicalized values. In particular `Number` equality is representation-aware (`1` is not equal to
`1.0`), `0.0 == -0.0` for floats, object key order is irrelevant (canonicalization sorts it),
array order is relevant.

### E2: `$sort` rebuilds string keys inside the comparator

Same function, arm `"$sort"`:

```rust
let mut output = items.clone();
output.sort_by_key(|item| JsonValue::canonicalize_json(item).to_string());
if map.get("order").and_then(Value::as_str).is_some_and(|order| order.eq_ignore_ascii_case("DESC")) {
    output.reverse();
}
```

`slice::sort_by_key` calls the key function for every comparison (twice per comparison), so the
canonical copy and `to_string` happen `O(N log N)` times. The key is a `String` produced by
`serde_json::Value`'s `Display` (compact JSON). Ordering is lexicographic over those strings, and
`reverse()` after the sort for `DESC` also reverses the relative order of equal keys. Both facts
are existing behavior and must not change.

### E3: `$count` and `$length` materialize every selected value

`AggregateEvaluator::evaluate_aggregate` builds `selected: Vec<Value>`, pushing either
`item.clone()` or the resolved `select` expression for each item that passes `where`, then returns
`selected.len()` for `$count | $length`. For a count the values are never read. `select`, if
present, is still resolved for every matching item, so an error inside `select` is currently
observable for `$count`.

### E4: JSON Schema `uniqueItems` is pairwise, with one step tick per pair

File: [`plugins/api/src/api/json_schema/evaluation.rs`](../../plugins/api/src/api/json_schema/evaluation.rs),
`ProfileValidationRun::evaluate_arrays`:

```rust
if schema.get("uniqueItems") == Some(&Value::Bool(true)) {
    'comparison: for right in 0..items.len() {
        for left in 0..right {
            self.tick()?;
            if JsonValueEquality::matches(&items[left], &items[right]) { ...push violation...; break 'comparison; }
        }
    }
}
```

`tick()` increments a step counter and fails with `SchemaValidationError::StepBudgetExceeded`
when `steps >= limits.max_validation_steps` (default `MAX_VALIDATION_STEPS = 1_000_000`, in
[`model.rs`](../../plugins/api/src/api/json_schema/model.rs)). So an all-unique array of about
1,415 items already exhausts the budget; larger arrays fail validation with a step-budget error.
`JsonValueEquality::matches` is a custom equality: numbers are equal when their representations
match, or when both convert to equal `f64` and each integer round-trips exactly through `f64`
(`1 == 1.0`, but `9007199254740993 != 9007199254740992`); objects compare by key lookup (order
independent); arrays compare element-wise.

### E5: JSON Schema pattern lookup is linear and pointers are allocated per child

- `ProfileValidationRun::pattern(&self, pattern: &str) -> Option<&Regex>` does
  `self.patterns.iter().find(|(compiled, _)| compiled == pattern)` over
  `patterns: &[(String, Regex)]`, called once per (instance property, `patternProperties` entry) in
  `evaluate_objects`.
- `SchemaPath::pointer_join(path, segment)` (`shape.rs`) returns a new `String`
  (`format!("{path}/{}", escape(segment))`). `evaluate_objects` and `evaluate_arrays` call it for
  every property and array element even when no violation is recorded, because the pointer is
  passed down as `&str`.
- `evaluate_reference` calls `SchemaPath::decode_reference`, which allocates a `Vec<String>` per
  `$ref` evaluation.

### E6: `canonicalize_set` serializes inside the comparator

File: [`engine/domain/src/workflow/document/hash.rs`](../../engine/host-api/src/domain/workflow/document/hash.rs):

```rust
values.sort_by_key(|value| serde_json::to_string(value).unwrap_or_default());
```

It is applied to `required` and `enum` arrays during `semantic_fingerprint` /
`node_fingerprint`, so each comparison serializes both operands.

## Goals and non-goals

Goals: remove the repeated deep traversal in E1-E3, E4, E5 (pattern lookup and pointer
allocation) and E6, with bit-identical results for every input that previously succeeded.

Non-goals: changing operator semantics, equality definitions, canonical bytes, the `max_enum_values`
or depth limits, or the plan cache (see exclusions).

## Decided exclusions

1. **`ExprPlanCache` / `global_plan_cache`** (analysis: "Plan cache"). Search of the whole tree
   shows no caller outside tests: it is an exported public type
   (`flektor-expressions` `pub use plan::ExprPlanCache`, re-exported by
   `sdk/rust/src/lib.rs`). With no in-repository hot path, changing its key allocation or locking
   is not justified and would risk the public API baseline. No change.
2. **Compiled-expression clone and re-resolution reduction** (analysis: "Compiled expression
   evaluation"). Reading `engine/expressions/src/plan/durable.rs` and `operators.rs` shows that the
   compiled `PlanNode::Operator` path evaluates its argument and then calls
   `OperatorEvaluator::evaluate_operator`, which re-resolves already evaluated values
   (`resolve_owned_at`) and restarts depth accounting at 0. A string value that begins with `@`
   inside evaluated data can therefore be interpreted a second time. Removing the second pass is a
   semantic change, not a mechanical optimization. It is excluded from this RFC. WP6 adds only the
   characterization tests that a future RFC needs to decide it.
3. **Short-circuiting `$all`, `$any`, `$coalesce`.** Changes which expressions are evaluated and
   which errors occur. Excluded (the analysis also does not accept it).

## Decided design

### WP1. `$distinct` with exact equality inside hash buckets

Replace the arm with:

```rust
"$distinct" => {
    let hasher = std::hash::RandomState::new();
    let mut kept_canonical: Vec<Value> = Vec::new();
    let mut buckets: std::collections::HashMap<u64, Vec<usize>> = HashMap::new();
    let mut output = Vec::new();
    for item in items {
        let canonical = JsonValue::canonicalize_json(item);
        let hash = hasher.hash_one(CanonicalHash(&canonical));
        let bucket = buckets.entry(hash).or_default();
        if bucket.iter().any(|&index| kept_canonical[index] == canonical) {
            continue;
        }
        bucket.push(kept_canonical.len());
        kept_canonical.push(canonical);
        output.push(item.clone());
    }
    Ok(Value::Array(output))
}
```

`CanonicalHash<'a>(&'a Value)` is a private newtype in `aggregate.rs` (or a small module
`expressions/src/json_hash.rs`) implementing `std::hash::Hash`. It must satisfy
`a == b => hash(a) == hash(b)` for `Value` equality:

- write a discriminant byte per variant (`Null`, `Bool`, `Number`, `String`, `Array`, `Object`);
- `Bool`: the bool; `String`: the bytes plus length;
- `Number`: hash `number.as_f64()` bits with `-0.0` mapped to `0.0` (`None` cannot occur without
  `arbitrary_precision`; if it does, hash the `to_string()`); equal numbers are the same variant
  and value, hence the same `f64`, so the contract holds even though different variants may share
  a hash;
- `Array`: length, then each element in order;
- `Object`: length, then iterate in map order (canonicalized objects are in sorted key order under
  both `BTreeMap` and `preserve_order`, because `CanonicalJson::canonicalize` rebuilds them in
  sorted order).

Use `RandomState` (not a fixed-key hasher) so crafted inputs cannot force one bucket. The output
order is first-seen order, as today. Exactness comes from the `==` check inside the bucket; the
hash is only an accelerator.

Complexity: expected `O(N * M)`; worst case (all items collide) degrades to the old behavior but
without recomputing canonical copies, `O(N^2)` equality checks. Auxiliary memory `O(N * M)`.

### WP2. `$sort` with cached keys

```rust
let mut output = items.clone();
output.sort_by_cached_key(|item| JsonValue::canonicalize_json(item).to_string());
```

Everything else (the `DESC` reverse) is unchanged. `sort_by_cached_key` is documented as stable in
the standard library, which matches `sort_by_key`; ties keep input order, so the output is
identical. Confirm this sentence in the `std` documentation for the pinned toolchain
(`rust-toolchain.toml`) when implementing, and keep the differential test in WP1/WP2 tests.
Auxiliary memory grows by `N` key strings, which is the accepted trade for removing
`O(N log N)` canonicalizations.

### WP3. `$count` / `$length` without collection

In `evaluate_aggregate`, branch on `operator` before the loop:

```rust
let count_only = matches!(operator, "$count" | "$length");
let mut selected = Vec::new();
let mut count = 0u64;
for item in items {
    ...unchanged `where` evaluation...
    if matches {
        if count_only {
            if let Some(expression) = select {
                ExpressionResolver::resolve_inner(expression, &scoped, depth + 1)?;
            }
            count += 1;
        } else {
            selected.push(...unchanged...);
        }
    }
}
```

and return `Value::from(count)` for the count operators. The `select` expression is still
resolved so errors stay observable; only the clone and the `Vec` growth are removed. `$sum`,
`$avg`, `$min`, `$max` are unchanged (they need the values and carry numeric error semantics).

### WP4. JSON Schema

4a. `uniqueItems`. Replace the pairwise loop with a bucketed check:

```rust
let hasher = RandomState::new();
let mut buckets: HashMap<u64, Vec<usize>> = HashMap::new();
for (index, item) in items.iter().enumerate() {
    self.tick()?;
    let hash = hasher.hash_one(SchemaValueHash(item));
    let bucket = buckets.entry(hash).or_default();
    let mut duplicate = false;
    for &earlier in bucket.iter() {
        self.tick()?;
        if JsonValueEquality::matches(&items[earlier], item) { duplicate = true; break; }
    }
    if duplicate { self.push(pointer, "uniqueItems", "array items must be unique"); break; }
    bucket.push(index);
}
```

`SchemaValueHash` must satisfy `JsonValueEquality::matches(a, b) => hash(a) == hash(b)`:

- numbers: hash the `as_f64()` bits with `-0.0` mapped to `0.0` (all pairs `numbers_match`
  accepts have equal `f64` values or identical representations);
- objects: **order-independent** combination: sum (wrapping) of per-entry hashes, each entry hash
  being the hash of `(key bytes, value hash)`, plus the length;
- arrays: length plus ordered element hashes; strings, bools, null as in WP1.

Step accounting changes deliberately: one tick per element plus one tick per equality check in a
bucket. Arrays that previously failed with `StepBudgetExceeded` only because of the quadratic tick
count now validate. This relaxes a resource limit and is the only observable difference. It must
be recorded in the commit message and in the compatibility section of
[`docs/features`](../features/README.md) only if a feature guide documents `uniqueItems` step
accounting (search `rg -n "uniqueItems" docs`); otherwise no doc change.

4b. Pattern lookup. Add `pattern_index: HashMap<String, usize>` to `SchemaValidator`
(`model.rs`), built in `compile_owned` from `patterns` at the same time the vector is filled, and
excluded from the manual `PartialEq` (which compares only the pattern strings). Change
`ProfileValidationRun::pattern` to `self.pattern_index.get(pattern).map(|i| &self.patterns[*i].1)`.
Keep `patterns: Vec<(String, Regex)>` so existing iteration order and equality stay as they are.
Duplicate pattern strings keep the first index, matching `iter().find`.

4c. Pointer allocation. Replace the `pointer: &str` parameter threaded through
`evaluate_schema`, `evaluate_arrays`, `evaluate_objects`, `evaluate_combinators` and friends with a
`path: String` field on `ProfileValidationRun` managed as a stack: before descending into a child,
`let mark = self.path.len(); push '/' + escaped segment;` after returning, `self.path.truncate(mark)`.
`push(...)` (violation recording) reads `self.path`. Escaping reuses
`SchemaPath::pointer_escape` writing into the buffer (add `SchemaPath::push_pointer(&mut String,
&str)`). Result strings stored in `SchemaViolation.pointer` must be byte-identical to today's.
`evaluate_schema(..., depth)` keeps its `depth` argument.

4d. `$ref` decoding. Cache decoded reference token vectors per run in
`HashMap<String, Option<Vec<String>>>` keyed by the reference string, or decode at compile time into
the validator. Decided: decode lazily per run into a `HashMap`, because compile-time storage would
change `SchemaValidator`'s equality and size. If measurement (B05/B06) shows no gain, drop 4d.

### WP5. `canonicalize_set` with cached keys

```rust
values.sort_by_cached_key(|value| serde_json::to_string(value).unwrap_or_default());
```

Output must stay byte-identical. The existing fingerprint tests in `hash.rs`
(`schema_set_order_does_not_create_changes_or_fingerprint_drift` in
`engine/domain/src/workflow/graph/diff.rs` and the `DocumentHash` tests) and the
`contracts/1.0.0` fixtures that carry fingerprints are the regression net.

### WP6. Characterization tests for the excluded item

Add tests in `engine/expressions/tests/` (new file `operator_reresolution.rs`) that record the
**current** behavior of an operator whose evaluated argument contains a string beginning with `@`:

1. compiled path (`Expr::compile` + `evaluate`) with `{"$upper": ["@event.value"]}` where
   `event.value` is `"@event.other"` and `event.other` is `"x"`;
2. resolver path (`ExpressionResolver::resolve_owned`) with the same environment;
3. the same for `$concat`/`$join` style operators found in `operators.rs`.

Assert whatever each path returns today and name the tests `characterizes_*`. Do not change
behavior. These tests document the divergence for the owner who will decide it; mark the expected
values with the observed outputs (run once to record them).

## Implementation plan (ordered)

1. Verify the B01-B06 "before" files from PERF-00 exist. If not, stop.
2. WP1 + differential test. Add a test module that keeps the **old** algorithm as a private
   reference function (`distinct_reference`) and asserts equality of results against the new code on
   a deterministic corpus (a small LCG, no new dependency) containing: duplicates, `1` vs `1.0`,
   `0.0` vs `-0.0`, nested objects with permuted keys, arrays with permuted order, empty arrays and
   objects, strings, `null`, booleans, integers above `2^53`.
3. WP2 with the same differential approach (`sort_reference` using `sort_by_key`), including `DESC`
   and many equal keys.
4. WP3 with tests: count with `where`, with `select`, with a failing `select` (error preserved),
   `$length`, empty input, and `MAX_ARRAY_ITEMS` boundary.
5. WP4a-4d, each with its own commit. Tests in `plugins/api/src/api/json_schema/mod.rs` test
   module: unique arrays, duplicate at first/last position, `1` vs `1.0` duplicates, objects with
   permuted key order, nested duplicates, large-integer near-misses, a 5,000-item unique array that
   previously exceeded the step budget, and the corpus test
   `flektor_profile_v2_keyword_corpus_matches_expected_results` unchanged.
6. WP5.
7. WP6.
8. Re-run B01-B06 and record "after" sessions per PERF-00 D4.

## Test plan

- `./scripts/check.sh fast flektor-expressions` and `./scripts/check.sh fast flektor-plugin-sdk`
  during iteration; `cargo test -p flektor-expressions`, `cargo test -p flektor-plugin-sdk`,
  `cargo test -p flektor-host-api --lib --locked canonicalize_set` (and the `hash`/`diff` fingerprint
  tests) for the domain sources touched by WP5.
- `./scripts/check.sh affected flektor-expressions flektor-plugin-sdk flektor-domain flektor-host-api` before
  finishing; then `./scripts/check.sh` as `AGENTS.md` requires.
- `./scripts/check.sh contracts` and `generated` (fingerprints in fixtures), `./scripts/check.sh api`
  (no public API change expected: new items are private).
- Report the exact commands run and anything that could not run.

## Validation notes (DEV series)

Sources under `engine/domain/src` and `engine/ports/src` are compiled into `flektor-host-api`
(`#[path]`), so their unit tests run with `cargo test -p flektor-host-api --lib --locked <filter>`;
`cargo test -p flektor-domain --lib` and `-p flektor-ports --lib` run **zero** tests and are not
coverage. Until [DEV-01](RFC-DEV-01-selector-source-sharing.md) is merged, pass `flektor-host-api`
explicitly to `./scripts/check.sh affected`, because the selector does not add it for those edits.

Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Lane | Before (expected slope, from the analysis) | After |
| --- | --- | --- |
| B02 `aggregate_distinct_unique` | `k >= 1.7` | `k < 1.3`, and `p50` at the largest size at least 10x lower |
| B03 `aggregate_distinct_duplicates` | `k >= 1.2` | `p50` at least 3x lower at the largest size |
| B04 `aggregate_sort_nested` | `k` near 1.1-1.3 with large constants | allocation blocks at least 50% lower (dhat) and `p50` lower |
| B01 `aggregate_count` | linear | allocation bytes at least 80% lower (dhat), no time regression |
| B05 `schema_unique_items` | `k >= 1.7`, fails at 3,000 with `StepBudgetExceeded` | completes at 3,000, `k < 1.3` |
| B06 `schema_pattern_properties` | linear in properties x patterns | allocation blocks lower; `p50` not higher |

A finding is **rejected** (removed from scope with a note in this RFC) if its "before" slope does
not match the table. All behavior tests must pass unchanged, except the documented `uniqueItems`
step-budget relaxation.

## Compatibility and contract impact

- No public API, wire, persisted-state or fingerprint change. All new items are private.
- WP2, WP5: sort stability and key strings are preserved; fingerprints must not change. Any
  fixture diff under `contracts/1.0.0/` means the change is wrong; do not regenerate fixtures to
  make a test pass.
- WP4a relaxes `max_validation_steps` consumption for `uniqueItems`; document in the commit.
- `canonicalize_set` and `CanonicalJson` already tolerate `serde_json/preserve_order` (feature 24
  requires fingerprints stable when it is unified); new hashing code must not assume map order.
  Run the repository's `preserve_order` test (search `rg -n "preserve_order" --glob '*.toml'`) if
  any new code iterates maps.

## Risks and mitigations

- Hash/equality mismatch (a hash that differs for equal values would keep duplicates): covered by
  the differential tests, which include the `1` vs `1.0` and `-0.0` cases; add a debug assertion in
  the test helper that equal items hash equal.
- Memory: WP1 retains canonical copies for kept items. Accepted: the old code allocated the same
  copies transiently; peak is `O(N * M)`, bounded by `MAX_ARRAY_ITEMS`.
- WP4c touches many call sites in an 817-line file. Keep it a separate commit and run the
  corpus test after every few mechanical edits.

## Rollback

Each WP is an independent commit. Revert the commit; there is no persisted or wire change.

## References

- [`engine/expressions/src/aggregate.rs`](../../engine/core/src/expressions/aggregate.rs)
- [`engine/expressions/src/plan/durable.rs`](../../engine/core/src/expressions/plan/durable.rs)
- [`engine/expressions/src/operators.rs`](../../engine/core/src/expressions/operators.rs)
- [`engine/domain/src/utils/canonical_json.rs`](../../engine/host-api/src/domain/utils/canonical_json.rs)
- [`engine/domain/src/workflow/document/hash.rs`](../../engine/host-api/src/domain/workflow/document/hash.rs)
- [`plugins/api/src/api/json_schema/evaluation.rs`](../../plugins/api/src/api/json_schema/evaluation.rs),
  [`model.rs`](../../plugins/api/src/api/json_schema/model.rs),
  [`shape.rs`](../../plugins/api/src/api/json_schema/shape.rs),
  [`validator.rs`](../../plugins/api/src/api/json_schema/validator.rs)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
