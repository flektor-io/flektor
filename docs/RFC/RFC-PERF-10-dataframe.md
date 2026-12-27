# RFC PERF-10 · Bound DataFrame schema lookup costs

**Implemented and measured · DataFrame provider · Wide schemas and many references**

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

Compare declared CSV names with ordered iterator equality, avoiding the two temporary vectors.
Keep the ordered schema authoritative. For stable schemas at least 64 columns wide, lazily
build one borrowed name index per transformation and share it with recursive predicates.
Use a sorted `Vec<&str>` for 8–255 references and `HashSet<&str>` for 256 or more; retain the
linear scan below those thresholds. The index stores references and does not clone names.

The thresholds follow the Release measurements below; the hash crossover at 256 references
is interpolated between the measured 128- and 512-reference cases. Drop the index before select,
rename or group-by installs a new order and rebuild only on demand. Keep the existing uniqueness,
empty-name and length checks. Never derive output order from index iteration. Preserve the
first unsupported transformation, predicate traversal order and cancellation boundaries.

## Verification and measurement

The provider suite covers ordered declared schemas, wide select and rename plans, nested
predicates, late missing names, and thresholds that keep narrow or single-reference plans
on the scan path. `cargo test --release --locked -p
flektor-connector-dataframe-provider --features dataframe --lib schema_lookup_benchmark --
--ignored --nocapture` compared scan, `BTreeSet`, `HashSet`, and sorted borrowed vector
construction plus lookup on Windows x86_64, rustc 1.100.1. It used seven alternating samples
per cell. The values below are median nanoseconds for scan / tree / hash / sorted vector:

| W | Q=1 | Q=8 | Q=32 | Q=128 | Q=512 | Q=1024 |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 8 | 16 / 90 / 121 / 53 | 74 / 144 / 201 / 149 | — | — | — | — | — |
| 64 | 117 / 480 / 738 / 170 | 923 / 607 / 821 / 394 | 2,976 / 1,063 / 1,093 / 1,173 | — | — | — | — |
| 256 | 473 / 1,818 / 2,971 / 574 | 3,733 / 1,985 / 3,072 / 900 | 15,364 / 2,726 / 3,389 / 2,043 | 50,132 / 4,989 / 4,530 / 6,518 | — | — |
| 1024 | 1,979 / 7,400 / 12,369 / 2,149 | 14,891 / 7,592 / 12,153 / 2,588 | 59,260 / 8,338 / 12,585 / 4,021 | 227,265 / 11,602 / 13,876 / 9,836 | 736,190 / 26,415 / 18,250 / 33,105 | 973,135 / 40,065 / 25,430 / 64,440 |

At W=1024 and Q=512 the hash set beats the sorted vector (18.3 vs 33.1 μs); at Q=128
the sorted vector wins (9.8 vs 13.9 μs). The implementation's Q=256 hash threshold is a
midpoint between these samples, not a directly measured crossover. For Q=1, the scan stays
faster than constructing either index. A 1024-entry borrowed vector occupies 8 KiB of
references on 64-bit targets; the hash index has greater allocation overhead, so it is
reserved for high reference counts. No column strings are copied into either index.

`cargo test --release --locked -p flektor-connector-dataframe-provider --features dataframe --lib
schema_validation_end_to_end_benchmark -- --ignored --nocapture` measured a 256-column, 2,048-row
artifact with 1,051,392 input and output bytes. Three runs in a Linux x86_64 container on Windows
11, rustc 1.100.1, Release without LTO, gave median times of 2.82 to 2.86 ms for preflight, 0.039 to
0.044 ms for schema validation, and 61.4 to 67.8 ms for the whole execution. Schema validation is
less than 0.1 % of this fixture, so the change cannot improve its total time in a way that can be
measured. This is a measurement of the implementation, not a comparison with the previous version;
the isolated benchmark above is the evidence for the lookup thresholds.
