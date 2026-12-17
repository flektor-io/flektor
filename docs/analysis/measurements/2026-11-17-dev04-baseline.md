# Measurement: DEV-04 Windows treatment baseline (2026-11-17)

- Commit: `8fd962702c15b9c89d5219053e9255f810234247` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (physical disk query; volume C)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Windows desktop, 16 logical CPUs, 27.66 GiB RAM; same-machine baseline for DEV-04 experiments.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D03 owner check, private body edit | 5 | 2.005 s | 1.969 s–32.824 s | 90/0 | — | all measured commands exited 0 |
| D05 contract edit, owner and consumers | 5 | 7.832 s | 7.808 s–32.760 s | 84/0 | — | all measured commands exited 0 |
| D06 Host API check, domain source edit | 5 | 5.085 s | 5.073 s–16.106 s | 7/0 | — | all measured commands exited 0 |
| D08 SDK default check | 1 | 64.553 s | 64.553 s–64.553 s | 154/0 | — | all measured commands exited 0 |
| D10 SDK public surface test build | 1 | 121.881 s | 121.881 s–121.881 s | 257/0 | — | all measured commands exited 0 |
| D12 Host API library tests | 5 | 3.587 s | 3.563 s–3.610 s | 0/0 | 1492, 1492, 1492, 1492, 1492 | all measured commands exited 0 |
| D14 scoped validation | 0 | failed after 140 s | — | 0/0 | — | native Git Bash rerun failed at architecture guard; details below |

## D14 native rerun

The measurement harness first selected WSL `bash`; that attempt is invalid because its environment
could not find `cargo`. The native Git Bash command `./scripts/check.sh affected flektor-host-api`
then ran for 140 s and failed at the architecture boundary step. It reported the missing
`target/assembled/assembly-manifest.json`, one benchmark `expect`, two inline `super::` constant
references, and six unallowlisted test sleeps in existing repository files. These baseline failures
are outside DEV-04. The RFC's D14 correctness gate therefore cannot pass on this checkout, and no
treatment will be adopted unless it improves without adding failures.

## Raw per-run seconds

<details><summary>D03: passed</summary>

```text
owner check, private body edit: 32.824207s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-1.stderr.log
owner check, private body edit: 2.008337s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-2.stderr.log
owner check, private body edit: 2.004518s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-3.stderr.log
owner check, private body edit: 1.969000s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-4.stderr.log
owner check, private body edit: 2.005122s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D03-owner-check-private-body-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D05: passed</summary>

```text
contract edit, owner and consumers: 32.759951s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-1.stderr.log
contract edit, owner and consumers: 7.849490s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-2.stderr.log
contract edit, owner and consumers: 7.832195s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-3.stderr.log
contract edit, owner and consumers: 7.831389s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-4.stderr.log
contract edit, owner and consumers: 7.807768s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D05-contract-edit-owner-and-consumers-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D06: passed</summary>

```text
Host API check, domain source edit: 16.106256s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-1.stderr.log
Host API check, domain source edit: 5.085011s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-2.stderr.log
Host API check, domain source edit: 5.109909s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-3.stderr.log
Host API check, domain source edit: 5.073362s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-4.stderr.log
Host API check, domain source edit: 5.083422s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D06-host-api-check-domain-source-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D08: passed</summary>

```text
SDK default check: 64.552956s, exit=0, command=cargo check -p flektor-sdk --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D08-sdk-default-check-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D08-sdk-default-check-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D10: passed</summary>

```text
SDK public surface test build: 121.880869s, exit=0, command=cargo test -p flektor-sdk --test public_surface --no-run --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D10-sdk-public-surface-test-build-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D10-sdk-public-surface-test-build-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D12: passed</summary>

```text
Host API library tests warmup: 44.239448s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-warmup-run-0.stderr.log
  note: untimed warmup
Host API library tests: 3.609948s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-1.stderr.log
Host API library tests: 3.570958s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-2.stderr.log
Host API library tests: 3.562555s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-3.stderr.log
Host API library tests: 3.586907s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-4.stderr.log
Host API library tests: 3.592726s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D12-host-api-library-tests-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D14: failed</summary>

```text
scoped validation warmup: 0.455998s, exit=1, command=./scripts/check.sh affected flektor-host-api, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D14-scoped-validation-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-17-dev04-baseline\logs\D14-scoped-validation-warmup-run-0.stderr.log
  note: untimed warmup
scenario note: measured command failed with exit code(s) 1
```

</details>
