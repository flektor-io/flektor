# Measurement: DEV-00 development loop (2026-11-17)

- Commit: `9fe9bac1efe826540ceaa13bc1bd997c6568ceb7` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (physical disk query; volume C)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Native Windows MSVC; protoc 33.5; D17 only.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D17 Windows assembly | 1 | 147.732 s | 147.732 s–147.732 s | 0/0 | — | all measured commands exited 0 |

## Raw per-run seconds

<details><summary>D17: passed</summary>

```text
Windows assembly warmup: 162.461305s, exit=0, command=cargo run -p flektor-assemble --locked -- --out 'C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\assembly-output-warmup', stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\logs\D17-windows-assembly-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\logs\D17-windows-assembly-warmup-run-0.stderr.log
  note: untimed warmup
Windows assembly: 147.732322s, exit=0, command=cargo run -p flektor-assemble --locked -- --out 'C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\assembly-output', stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\logs\D17-windows-assembly-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-d17-2026-11-17\logs\D17-windows-assembly-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>
