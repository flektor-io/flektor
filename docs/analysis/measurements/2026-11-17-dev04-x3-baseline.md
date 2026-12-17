# Measurement: DEV-04 X3 incremental baseline (2026-11-17)

- Commit: `8fd962702c15b9c89d5219053e9255f810234247` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (physical disk query; volume C)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Windows X3 baseline; CARGO_INCREMENTAL unset; same D03/D04 sequence and dedicated target.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D03 owner check, private body edit | 5 | 1.983 s | 1.963 s–31.989 s | 90/0 | — | all measured commands exited 0 |
| D04 owner check, comment-only edit | 5 | 2.003 s | 1.973 s–2.155 s | 5/0 | — | all measured commands exited 0 |

Retained dedicated target after D03/D04: 739,962,223 bytes.

## Raw per-run seconds

<details><summary>D03: passed</summary>

```text
owner check, private body edit: 31.989248s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-1.stderr.log
owner check, private body edit: 1.988175s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-2.stderr.log
owner check, private body edit: 1.983201s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-3.stderr.log
owner check, private body edit: 1.966253s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-4.stderr.log
owner check, private body edit: 1.962506s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D03-owner-check-private-body-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D04: passed</summary>

```text
owner check, comment-only edit: 2.154940s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-1.stderr.log
owner check, comment-only edit: 2.006546s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-2.stderr.log
owner check, comment-only edit: 1.987911s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-3.stderr.log
owner check, comment-only edit: 1.973421s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-4.stderr.log
owner check, comment-only edit: 2.002795s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-baseline\logs\D04-owner-check-comment-only-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>
