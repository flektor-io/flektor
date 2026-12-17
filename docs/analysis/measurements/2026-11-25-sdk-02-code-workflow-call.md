# Measurement: SDK-02 WP4 Code workflow call

- Commit: `898e317de68a3a1fe1993a7734fb6aa861de91b7` (dirty: false)
- Toolchain: rustc 1.97.1, target `aarch64-apple-darwin`, release profile; Bun 1.4.4 / Node 26.3.0
- Machine: Apple M5 Pro, 18 logical cores, 48 GiB RAM, macOS 27.0.0 arm64
- Features: TypeScript managed Host, Graph, Code; worker concurrency 2; test preload supplies Ajv2020 authoring utilities
- Phase: characterization (new lane; no before/after code comparison)
- Workload digest: `sha256:86f5c3a263660dca6dd66bcd12ce0133014c9ba9f36aefdf91218ef72381f6cd`
- Warmup / samples: 10 / 100 per lane
- Allocation metric: positive Bun `heapUsed` delta proxy per measured call; it is not an allocation count and excludes Rust/native allocations
- Build preparation, from `sdk/typescript`: `FLEKTOR_FORCE_NATIVE_BUILD=1 bun run --cwd packages/sdk build:native-host` (runtime profile 3m11s; testing profile 4m13s; packaged two profiles for the local target)
- Measurement command, from `sdk/typescript`:

```sh
CARGO_TARGET_DIR=../../target/sdk02-bench-cargo \
FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=../../target/sdk-host-assets \
FLEKTOR_CACHE_DIR=../../target/sdk02-bench-cache \
FLEKTOR_BENCH_WARMUP=10 FLEKTOR_BENCH_ITERATIONS=100 \
~/.bun/bin/bun --preload ./scripts/test-engine-preload.ts \
  ../../apps/benchmarks/typescript/code-workflow-call.ts \
  > ../../target/profiling/sdk-02-code-workflow-call-clean.json && mv ../../target/profiling/sdk-02-code-workflow-call-clean.json ../../target/profiling/sdk-02-code-workflow-call.json
```

| Lane | Size | p50 ns | p95 ns | Bun heap delta proxy B | Alloc blocks | Workload digest |
| --- | --- | ---: | ---: | ---: | --- | --- |
| Graph `core.mapping` | one run | 13,842,500 | 15,031,917 | 569,120 | not measured | `86f5c3a26366` |
| Graph `WORKFLOW_CALL` to TypeScript Code child | one run | 262,628,084 | 268,594,250 | 684,311 | not measured | `86f5c3a26366` |
| Added cost per Code child call | one run | 248,785,584 | 253,562,333 | 115,191 | not measured | `86f5c3a26366` |

Scaling slope: not applicable; this is a two-lane shape comparison, not a size sweep.
Verdict: the Code child adds about 249 ms at p50 on this host. For one application-owned side effect,
prefer the in-process host operator described by SDK-03; use Code workflows to orchestrate durable
steps. No threshold or CI gate is defined.

Notes: Host startup and registration are excluded. Both lanes ran in the same warm Host session and
returned the expected value. The result JSON records `dirty: false`; raw output is kept at the ignored
`target/profiling/sdk-02-code-workflow-call.json`. The measured heap delta is a Bun heap proxy rather
than total allocation volume.
