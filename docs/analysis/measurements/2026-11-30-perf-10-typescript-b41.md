# Measurement: PERF-10 B41 TypeScript isolation comparison

- Source revisions: `223565cc1b366af84bb639079d9ddd7c3b653727` for 2-vCPU cells and
  `6f7f5917c6a629df1fa4647e3695226886d61467` for 1- and 4-vCPU cells (all dirty: false; the latter
  is a documentation-only descendant with the same benchmark code)
- Toolchain: Bun 1.4.4, Node v26.3.0, Rust 1.97.1 for Linux native assets
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit, 18 logical host CPUs; Debian 12
  container, kernel `6.12.76-linuxkit`, `aarch64-unknown-linux-gnu`
- Limits: cgroup v2 at 1/2/4 vCPU (`cpu.max` `100000 100000` / `200000 100000` / `400000 100000`)
  and 2/4/8 GiB (`memory.max` `2147483648` / `4294967296` / `8589934592`), cpuset `0-17`
- Phase: clean B41 isolation characterization

All six cells used 120 requested nodes, 51,200-byte responses, a 50 offers/s target, 100 clients, a
60-second warmup, and 600 seconds of steady-state offers. Each JSON record is under the ignored
`target/profiling/` directory and reports the same workload digest
`sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9`. The generated graph
digests differ across executions; each row records its own digest while the shared workload
manifest digest remains identical.

## Commands

```sh
for vcpus in 1 2 4; do
  for isolation in in_process process; do
    FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS="$vcpus" \
    FLEKTOR_BENCH_ISOLATION="$isolation" \
      ./apps/benchmarks/scripts/run-perf10-typescript-container.sh
  done
done
```

## Results

| vCPU / memory | Isolation | Graph digest | Image digest | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Drain s | Engine overhead p50 / p95 / p99 ms | Bun RSS peak MiB | cgroup memory peak MiB | cgroup CPU s | Throttled periods / ms |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 / 2 GiB | `in_process` | `sha256:c4d1f20b50d778529f33979bf0cb01bf150ad300482cd09b0a81eb5bab13cd28` | `sha256:2a9c499798853437295c404619c33867fcc662e467f966292ca1ba5c7f9882e2` | 29,999 | 1,344 | 28,655 | 240 / 1,104 | `NODE_FAILED` 909; `RpcClientError` 195 | 0.375 | 39.3 | 34,653.4 / 136,017.2 / 145,979.7 | 1,339.8 | 1,383.4 | 637.8 | 5,161 / 33,138.6 |
| 1 / 2 GiB | `process` | `sha256:85e213b61e980032d2a1701c9bbde7e5f66431d959f63b2ea20d9427def9d7ff` | `sha256:f5545f8c04b3555f6f8f3f10dafc16e5672c66b7f8f60565e625a546325a1946` | 29,995 | 1,243 | 28,752 | 233 / 1,010 | `NODE_FAILED` 870; `RpcClientError` 140 | 0.363 | 42.2 | 36,739.8 / 142,736.4 / 152,334.2 | 148.7 | 1,399.9 | 640.7 | 5,150 / 31,806.0 |
| 2 / 4 GiB | `in_process` | `sha256:f43c149e52b8e6b75afd0dd49a3f0692fa41b88549df98d207bf8f2ad5524f72` | `sha256:9eeec0f2a56e8656d651fa54e1dd87d55d734b27e91a41d8de7e3446a1b1172a` | 30,000 | 1,466 | 28,534 | 465 / 1,001 | `RpcClientError` 999; `NODE_FAILED` 2 | 0.682 | 81.9 | 6,148.0 / 171,266.9 / 178,049.7 | 1,637.9 | 1,676.2 | 1,160.2 | 10 / 24.6 |
| 2 / 4 GiB | `process` | `sha256:19779e3ba851ecd6138d100b791d682bc58074fea2f894c1369765052a9cca54` | `sha256:25e39573dd308f88b1177160fbc9ed1dd70bd11193077e7d6a025aefed4acb27` | 30,000 | 1,259 | 28,741 | 624 / 635 | `RpcClientError` 618; `NODE_FAILED` 17 | 0.926 | 73.9 | 35,637.9 / 159,566.6 / 181,294.7 | 145.4 | 1,808.5 | 1,161.1 | 17 / 58.1 |
| 4 / 8 GiB | `in_process` | `sha256:84f5119065cbedd5d11ea559f501315a23275ab6339e4610fd4d6dce586ef7ba8` | `sha256:7ccf73c3b8104b49f1ca2dc4ef6d8f2dd258eebc9631f0d9a396849067b5bae8` | 30,000 | 1,363 | 28,637 | 897 / 466 | `RpcClientError` 457; `NODE_FAILED` 9 | 1.355 | 62.2 | 47,248.9 / 109,464.6 / 129,997.3 | 2,053.0 | 2,093.2 | 2,105.3 | 1 / 0.1 |
| 4 / 8 GiB | `process` | `sha256:c95182bc83bca3ab4df41d9e59b0c7bd061e4139c337d08d397e27cd82942f43` | `sha256:9826d7228b0050df5c0680bf6e3a6e387aeef8fd2452184d8a00979e09475fc8` | 30,000 | 2,429 | 27,571 | 953 / 1,476 | `RpcClientError` 1,455; `NODE_FAILED` 21 | 1.426 | 68.3 | 2,091.0 / 87,484.4 / 106,607.3 | 152.5 | 2,058.8 | 2,140.2 | 0 / 0.0 |

All actual offer rates remained within 0.01/s of the 50/s target. The measured windows admitted only
1,243–2,429 of roughly 30,000 offers, and every cell recorded request errors. These are overload
percentiles, not sustainable-capacity estimates. All six cells miss the 200-ms p99 goal by orders
of magnitude. The 2-vCPU `in_process` cell's p99 is 178,049.7 ms
(`p99Nanos = 178049741331`, about 178 seconds), not 178 ms. Its percentiles cover 465 successes
and 1,001 errors, and its 28,534 rejected offers also fail to demonstrate target capacity.

The cgroup CPU delta covers the full container (including child processes) from warmup through
drain. The cgroup memory peak is sampled from `memory.current` every 100 ms over that interval; Bun
RSS and CPU counters describe the benchmark process only. No allocation profile was collected. The
two image IDs differ because Docker emits distinct build attestations.

Verdict: neither B41 isolation mode demonstrates 50 successful evaluations/s or the 200-ms p99
target at any tested CPU limit. Other node counts, response sizes, rates, three-run repetitions,
x86_64, and connector-response validation remain pending.
