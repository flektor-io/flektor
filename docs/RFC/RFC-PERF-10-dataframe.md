# RFC PERF-10 · Bound DataFrame schema lookup costs

**Proposed · DataFrame provider · Wide schemas and many references**

## Evidence

[Polars provider](../../connectors/dataframe/provider/src/polars_engine.rs) calls
`plan.validate_columns` after preflight at line 78. The plan compares declared CSV column
order using two temporary vectors, copies available names and passes a mutable vector from
transformation to transformation. At line 1724 each name check uses a linear scan.
Select, rename, cast, sort and group-by can issue several checks per operation. Filter
recurses through conjunctions and repeats linear scans for comparisons at line 1910.
Uniqueness already uses a tree set. This proposal concerns membership during validation,
independent of Polars row processing, encoding and artifact upload.

For width W and Q references in a stable schema, membership costs up to WQ name comparisons.
Selecting all distinct columns of a W-column schema checks W(W+1)/2 names even if ordered.
Long common prefixes increase comparison costs. For a single early reference, building
an index may be more expensive than scanning.

## Decision

Compare declared CSV names with ordered iterator equality to avoid both temporary vectors.
Keep the ordered schema authoritative. For operations with many references, build a borrowed
set of column names and share it with recursive predicates. A tree set targets
O((W+Q) log(W+1)) comparisons. Compare against a hash set using the standard randomized
hasher and the current scan. Build lazily only above a measured crossover.

Scope borrows to a stable schema. Drop the index before select, rename or group-by installs
its new order and rebuild only on demand. Keep the existing uniqueness, empty-name and
length checks. Never derive output column order from set iteration. Preserve the first
unsupported transformation, predicate traversal order and cancellation boundaries.

## Verification

Extend [provider tests](../../connectors/dataframe/provider/src/polars_engine_tests.rs) with
wide selections, a renamed column used by a later filter, missing names near the end,
swaps, duplicate output aliases and grouped keys. Compare errors, schema fingerprints,
ordered rows and encoded bytes. Vary W and Q independently within declared limits at
fixed row count, then repeat with large artifacts to quantify the end-to-end share.
Report preflight separately from schema validation. Adopt indexing only when validation
time falls for wide plans without a material narrow-plan or peak-memory regression.
