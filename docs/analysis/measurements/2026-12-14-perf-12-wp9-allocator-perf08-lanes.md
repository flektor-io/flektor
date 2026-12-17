# Measurement: PERF-12 WP9 allocator comparison on PERF-08 lanes

**Status:** The Linux universal native Host profile keeps jemalloc. In one paired run of each
PERF-08 cell at a sustainable 10/s, jemalloc lowered process CPU per success and p99 in all six
cells. Peak RSS was at most 50 MiB higher and was 5 MiB lower in the largest cell. The existing
1,800-second jemalloc B39 run also passed its RSS plateau gate. These results qualify the allocator
choice for the current native profile; they are not a capacity claim or a substitute for bare-metal
release measurements.

## Source and environment

- Source commit: `35ba18dd8acb90e120c6e930dadcf075d06eb85a`. The working tree had documentation-only
  changes; the Rust sources, lockfile, and benchmark inputs were unchanged between images.
- Toolchain: Rust 1.100.1, release profile, `aarch64-unknown-linux-gnu`.
- Container: Debian 12, Linux ARM64, cgroup v2, 4 vCPU, 8 GiB, on Docker Desktop 29.3.1 and an Apple
  M5 Pro.
- Images: system allocator `sha256:c54b1ba67dc9b9c492cadd8077db26c9647589b3f86b96719374e8236186e297`;
  jemalloc `sha256:0b1161d391699bfe31d41502d4ab89250b5afed1b19b3aa53da663980925b156`.
- Lane: `host_public_benchmark` `stateless_load`; 10 offers/s, 20 clients, 60 seconds, one warmup
  execution. Each cell completed 600 requests with zero failures, missed offers, or client-capacity
  drops. The first attempt at the lane's 500/s default saturated the client pool in the large cells
  and is excluded from this comparison; all six cells were repeated at the sustainable 10/s rate.
- System image features: `graph`; jemalloc image features: `graph,alloc-jemalloc`. CPU per success is
  process CPU divided by successful requests. RSS is process peak during the steady-state window.

## Results

Latency is in milliseconds, CPU per success is in seconds, and RSS is in MiB. Each row compares one
system-allocator run followed by one jemalloc run. The six cells reuse the PERF-08 node and payload
sizes.

| Nodes | Payload | CPU/success: system | CPU/success: jemalloc | Change | p99: system | p99: jemalloc | Peak RSS: system | Peak RSS: jemalloc |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1 KiB | 0.012783 s | 0.009850 s | -22.9% | 20.85 | 20.51 | 95 | 141 |
| 10 | 64 KiB | 0.018150 s | 0.015633 s | -13.9% | 32.52 | 20.75 | 288 | 330 |
| 20 | 1 KiB | 0.023000 s | 0.017067 s | -25.8% | 36.63 | 32.54 | 148 | 193 |
| 20 | 64 KiB | 0.028250 s | 0.026717 s | -5.4% | 42.20 | 35.13 | 519 | 542 |
| 40 | 1 KiB | 0.034883 s | 0.028683 s | -17.8% | 45.94 | 42.08 | 244 | 294 |
| 40 | 64 KiB | 0.051733 s | 0.042500 s | -17.8% | 61.52 | 55.09 | 974 | 969 |

CPU per success was lower by 5.4–25.8%, and p99 was lower in every paired cell. RSS rose by 23–46
MiB in five cells and fell by 5 MiB in the 40-node, 64-KiB cell. This is a single run per cell, so
the small differences are directional evidence, not a confidence interval. The large B39 result
remains the primary allocator evidence: jemalloc cut CPU per execution by 58–65% at 40–160 nodes,
raised RSS by 11% in the 120-node cell, and improved throughput and p99.

The longer 1,800-second jemalloc B39 run at 120 nodes and 10/s passed the last-half RSS plateau
gate with a 2.35% range, a 99.983% last-to-first-third throughput ratio, no generator limit, and
zero errors ([record](2026-12-02-perf-15-wp8-sustained-load.md)). Jemalloc's retained allocator
bytes rose during that run, but process RSS stayed within the plateau bound.

## Release profile decision

The release builds the `universal` native Host profile for both the bridge library and the
`flektor-engine-host` process. `universal` includes `service`, which already enables
`alloc-jemalloc` on Linux; runtime-only and non-Linux profiles keep their existing system allocator.
The target-specific allocator dependency has already passed the repository's license and source
review. This records the current release profile choice without changing the dependency graph.

## Reproducibility

Raw reports remain ignored under `target/profiling/perf12-wp9-perf08-10s/`:

| Report | SHA-256 |
| --- | --- |
| `system-10n-1024b.json` | `58f61f68122680f890b715a376282dd1bad65a9685c2be0e5fb2855ef3895a86` |
| `jemalloc-10n-1024b.json` | `0cc15eba0fb078314f127d2bb001d34427248342de98871527e9671ae8779732` |
| `system-10n-65536b.json` | `2825a2dcc3ae6397a27b067d8b8d831adca03cbb2d79f861670d0354ec7c87eb` |
| `jemalloc-10n-65536b.json` | `4387bb45ba2addcb195b144577ee54a6d63371605d5208f831148084522d5eb2` |
| `system-20n-1024b.json` | `6aef404727833107ab9019c6aa6694696678e0a0c82fd6b174659603898cbe19` |
| `jemalloc-20n-1024b.json` | `56b0f559a7ea21889366fa01bbf60e75c1e6d815b7bfd5d26731c8c6c8a383e7` |
| `system-20n-65536b.json` | `5c6016da6ac083f2cd6e3b03dca6b5f98bf08ce9e143f8a87d0f71e470c60754` |
| `jemalloc-20n-65536b.json` | `a1668ea0b5500f55d2533c506d414fd792de7e7f75e88c6bc0c1f9003d2995e6` |
| `system-40n-1024b.json` | `5672beed81418acf342d04a35d22e54442ad8eba44aa0cba509fe08458200987` |
| `jemalloc-40n-1024b.json` | `7e5e65d2cba284b361dfdde3211480148d3a2cffa5e5cba55ee42194fbd574b2` |
| `system-40n-65536b.json` | `65955f3e103cfc6a3bfa8b0ce9ad9d09434dc44aea792a333740037e2ff3bdfb` |
| `jemalloc-40n-65536b.json` | `bbe05640294540b7ff90c0e16731e4add40d3c4c34058c627afce2bde511f955` |
