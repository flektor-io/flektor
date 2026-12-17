# Measurement: DEV-04 X3 incremental off (2026-11-17)

- Commit: `8fd962702c15b9c89d5219053e9255f810234247` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (physical disk query; volume C)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Windows X3 treatment; CARGO_INCREMENTAL=0; same D03/D04 sequence and dedicated target.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D03 owner check, private body edit | 5 | 6.226 s | 6.166 s–28.278 s | 90/0 | — | all measured commands exited 0 |
| D04 owner check, comment-only edit | 5 | 6.205 s | 6.175 s–6.666 s | 5/0 | — | all measured commands exited 0 |

Retained dedicated target after D03/D04: 216,074,437 bytes (-70.8% versus baseline).

Monitored repeat with the same commit, toolchain, scenarios, and treatment: D03 p50 6.295 s, D04
p50 6.306 s, and retained target 216,106,315 bytes. C: free space was sampled once per second;
peak volume-usage increase during the campaign was 241,143,808 bytes. The monitor included all C:
activity during the interval, not only Cargo output.

Verdict: rejected. The retained-size threshold passes, but D03 median worsened 214% (6.226 s versus
1.983 s), exceeding the maximum allowed 25%. Incremental compilation remains enabled by default and
no agent-worktree recommendation is adopted.

## Raw per-run seconds

<details><summary>D03: passed</summary>

```text
owner check, private body edit: 28.277696s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-1.stderr.log
owner check, private body edit: 6.344732s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-2.stderr.log
owner check, private body edit: 6.180036s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-3.stderr.log
owner check, private body edit: 6.225812s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-4.stderr.log
owner check, private body edit: 6.166405s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D03-owner-check-private-body-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D04: passed</summary>

```text
owner check, comment-only edit: 6.666169s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-1.stderr.log
owner check, comment-only edit: 6.357020s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-2.stderr.log
owner check, comment-only edit: 6.205455s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-3.stderr.log
owner check, comment-only edit: 6.197104s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-4.stderr.log
owner check, comment-only edit: 6.175113s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-x3-incremental-off\logs\D04-owner-check-comment-only-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>
