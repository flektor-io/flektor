# Measurement: PERF-18 WP3 definition parse per PostgreSQL view load

**Status:** Supports WP3, implemented on 2026-12-13. Parsing the stored definition of a PERF-10
workflow costs 0.14 ms at 40 nodes and 0.41 ms at 160 nodes on every PostgreSQL view load. The
parsed-definition cache replaces that parse with a byte comparison of 0.4 to 1.1 µs on a hit. The
parse is 5% to 16% of the 2.5 ms plain commit measured in WP1.

## Source and environment

- Source commit: `ddcab8ffb81b09edf74dd42a6c2b9e7d5a91b090` (`dirty: true`: the WP3 change itself,
  measured before it was committed)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Workload: PERF-10 `make_document(nodes, 10 KiB, seed 7, compact false)` for 40, 120, and 160
  nodes, encoded the way `definition_json` stores it (`serde_json::to_vec` of the
  `WorkflowDocument`)
- Harness: the ignored test `stored_definition_parse_cost_against_a_byte_comparison` in
  `apps/benchmarks/benches/decision_workflow_benchmark.rs`, 400 samples per size

## Command

```sh
cargo test --release --locked -p flektor-app-benchmarks --features decision-workflow \
  --bin decision_workflow_benchmark stored_definition_parse_cost -- --ignored --nocapture
```

The parse timed is the one the store performed before WP3: `serde_json::from_slice` to a `Value`,
then `serde_json::from_value` to `WorkflowDocument`. The comparison timed is the equality check of the
stored bytes against an equal copy, which is what a cache hit performs instead.

## Results

| Nodes | Stored definition bytes | Parse p50 | Byte comparison p50 | Parse share of a 2.5 ms plain commit |
|---:|---:|---:|---:|---:|
| 40 | 14,805 | 137.8 µs | 0.38 µs | 5.5% |
| 120 | 44,486 | 301.5 µs | 0.83 µs | 12.1% |
| 160 | 59,170 | 412.0 µs | 1.13 µs | 16.5% |

An earlier run of the same lane on the same machine gave 134.5, 306.2, and 408.8 µs for the parse.
Parsing the bytes straight into `WorkflowDocument`, without the intermediate `Value`, took 96.7,
251.4, and 336.3 µs; the cache makes that variant unnecessary on a hit.

## Reading

- Every commit loads the view with `SELECT view_json, definition_json ... FOR UPDATE`, and claims,
  event ingress, promise dispatch, and list and scan pages restore views from the same columns. Each
  of those paid the parse once per row before WP3.
- The parse grows with definition size, while the WP1 commit cost is mostly fixed round trips, so
  its share grows with node count: 5.5% at 40 nodes and 16.5% at 160 nodes.
- The definition hash leaves out trigger ids, so it does not identify the stored bytes by itself. The
  cache therefore keys on the hash and also requires the stored bytes to equal the bytes it parsed.
  That needs `definition_json` on every load, so the query shape is unchanged and no second query is
  issued on a miss. The comparison costs less than 0.3% of the parse.

## Limits

- One machine, one run per size, no database: the numbers are client CPU only. The parse share uses
  the 2.5 ms plain commit of the WP1 record, measured over Docker loopback.
- The transferred bytes are unchanged. WP3 removes the parse, not the transfer, so commits over a
  slow network still pay for the definition bytes.
- The cache holds 32 definitions per PostgreSQL store. A Host with more distinct active definitions
  parses again on eviction, as it did before WP3.
