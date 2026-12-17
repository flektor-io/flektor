# Measurement: AUTH-03 B29

- Commit: `672e7763c9e14fca3d2f00aaf965784387d4098d` (dirty: false)
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 cores, 48 GiB RAM, macOS Darwin 27.0.0 arm64
- Features: package defaults (`graph`) for timing; `graph,alloc-profile` for DHAT
- Command: `FLEKTOR_BENCH_LANE=semantic_validate FLEKTOR_BENCH_SIZE=4096 FLEKTOR_BENCH_WARMUP=3 FLEKTOR_BENCH_ITERATIONS=31 cargo run --release --locked -p flektor-app-benchmarks --bin authoring_benchmark -- --output target/profiling/auth03-semantic-4096.json`
- Allocation command: `FLEKTOR_BENCH_LANE=semantic_validate FLEKTOR_BENCH_SIZE=4096 FLEKTOR_BENCH_WARMUP=3 FLEKTOR_BENCH_ITERATIONS=1 FLEKTOR_BENCH_FEATURES=graph,alloc-profile FLEKTOR_BENCH_ALLOC_LANE=semantic_validate FLEKTOR_DHAT_OUTPUT=target/profiling/auth03-semantic-4096-dhat.json cargo run --release --locked -p flektor-app-benchmarks --features alloc-profile --bin authoring_benchmark -- --output target/profiling/auth03-semantic-4096-alloc.json`
- Phase: after

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `semantic_validate` | 4,096 nodes | 4,100,458 | 4,388,458 | 8,880,913 | 92,747 | `sha256:7ba04a1b4e5e0bc00def2560f986ee30e0f17b2660e65d13848470f732898f2c` |

Scaling slope k: N/A (one size; no before sample)
Verdict: confirmed
Notes: The valid workload has 4,096 nodes, 4,095 edges, and 507,621 serialized bytes. Timing uses 3 warmups and 31 samples. DHAT ran separately with 3 warmups and one measured validation; its total is 8,880,913 allocated bytes in 92,747 blocks. B29 defines no performance threshold, so this is a reproducible cost record, not a before/after claim.
