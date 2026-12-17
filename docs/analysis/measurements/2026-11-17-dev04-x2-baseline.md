# Measurement: DEV-04 X2 matched baseline (2026-11-17)

- Commit: `8fd962702c15b9c89d5219053e9255f810234247` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (physical disk query; volume C)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Windows matched baseline for X2; same D01/D03/D10 sequence and one shared dedicated target.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D01 owner check, cold | 1 | 32.273 s | 32.273 s–32.273 s | 86/0 | — | all measured commands exited 0 |
| D03 owner check, private body edit | 5 | 2.051 s | 1.976 s–2.177 s | 5/0 | — | all measured commands exited 0 |
| D10 SDK public surface test build | 1 | 122.633 s | 122.633 s–122.633 s | 278/0 | — | all measured commands exited 0 |

Retained dedicated target after D01/D03/D10: 11,281,344,490 bytes.

## Raw per-run seconds

<details><summary>D01: passed</summary>

```text
owner check, cold: 32.272512s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D01-owner-check-cold-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D01-owner-check-cold-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D03: passed</summary>

```text
owner check, private body edit: 2.177447s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-1.stderr.log
owner check, private body edit: 2.076427s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-2.stderr.log
owner check, private body edit: 2.050669s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-3.stderr.log
owner check, private body edit: 2.020077s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-4.stderr.log
owner check, private body edit: 1.976055s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D03-owner-check-private-body-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D10: passed</summary>

```text
SDK public surface test build: 122.632946s, exit=0, command=cargo test -p flektor-sdk --test public_surface --no-run --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D10-sdk-public-surface-test-build-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x2-baseline\logs\D10-sdk-public-surface-test-build-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>
