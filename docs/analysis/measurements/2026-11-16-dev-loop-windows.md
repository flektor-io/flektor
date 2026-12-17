# Measurement: DEV-00 development loop (2026-11-16)

- Commit: `bbda73d4a088b2ab5f3c4447992cefed19f59379` (dirty: `false`)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14); Cargo cargo 1.97.1 (c980f4866 2026-06-30); target `x86_64-pc-windows-msvc`
- Machine: AMD Ryzen 7 7700X 8-Core Processor; 16 logical CPUs; 27.66 GiB RAM; Windows-11-10.0.26300-SP0
- Storage: SSD (confirmed with `powershell.exe -NoProfile -NonInteractive -Command "Get-PhysicalDisk | Select-Object -First 1 -ExpandProperty MediaType"`)
- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.
- Power, antivirus, and indexing note: Desktop workstation; laptop plug-in state not applicable; antivirus and indexing state not supplied.
- `CARGO_BUILD_JOBS`: `unset`; `RUSTFLAGS`: `unset`
- Busy-build check: no cargo/rustc process detected
- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.
- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.

| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| D01 owner check, cold | 1 | 31.646 s | 31.646 s–31.646 s | 86/0 | — | all measured commands exited 0 |
| D02 owner check, no change | 5 | 0.377 s | 0.348 s–0.404 s | 0/0 | — | all measured commands exited 0 |
| D03 owner check, private body edit | 5 | 1.968 s | 1.952 s–2.061 s | 5/0 | — | all measured commands exited 0 |
| D04 owner check, comment-only edit | 5 | 1.991 s | 1.981 s–2.167 s | 5/0 | — | all measured commands exited 0 |
| D05 contract edit, owner and consumers | 5 | 7.738 s | 7.632 s–30.712 s | 84/0 | — | all measured commands exited 0 |
| D06 Host API check, domain source edit | 5 | 4.938 s | 4.912 s–15.845 s | 7/0 | — | all measured commands exited 0 |
| D07 leaf connector check | 5 | 0.436 s | 0.430 s–0.469 s | 0/0 | — | all measured commands exited 0 |
| D07 leaf connector tests | 5 | 0.505 s | 0.495 s–0.605 s | 0/0 | 1, 1, 1, 1, 1 | all measured commands exited 0 |
| D08 SDK default check | 1 | 56.513 s | 56.513 s–56.513 s | 84/0 | — | all measured commands exited 0 |
| D09 SDK without default features | 1 | 37.551 s | 37.551 s–37.551 s | 149/0 | — | all measured commands exited 0 |
| D10 SDK public surface test build | 1 | 99.893 s | 99.893 s–99.893 s | 93/0 | — | all measured commands exited 0 |
| D11 SDK public surface tests | 1 | 0.726 s | 0.726 s–0.726 s | 0/0 | 5 | all measured commands exited 0 |
| D12 Host API library tests | 5 | 3.559 s | 3.536 s–3.602 s | 0/0 | 1477, 1477, 1477, 1477, 1477 | all measured commands exited 0 |
| D13 domain library test-count control | 1 | 24.498 s | 24.498 s–24.498 s | 4/0 | 0 | all measured commands exited 0 |
| D14 scoped validation | 0 | failed | — | 0/0 | — | Warmup failed after 33.135 s: architecture guard could not read `target/assembled/assembly-manifest.json`; D17 did not produce it. |
| D15 full validation | 1 | failed | — | 14/0 | — | Failed after 6.539 s at SDK assembly (D17); failed runs are excluded from medians. |
| D16 CI critical path | — | pending | — | — | — | Pending existing `ubuntu-24.04` `rust-quality` run timing data via GitHub Actions; no run was dispatched and no push was made. |
| D17 Windows assembly | 0 | failed | — | 14/0 | — | Warmup failed; the `InvalidInclude` display redacts both paths. |
| D17 Windows assembly backtrace retry | 1 | failed | — | 0/0 | — | `RUST_BACKTRACE=1` retry failed with the same redacted `InvalidInclude`. |
| D17 Windows assembler binary diagnostic | 1 | failed | — | 0/0 | — | Direct executable failed with the same redacted `InvalidInclude`. |

## Edit-patch owner checks

- `edit-test`: with the temporary test appended to `engine/ports/src/durable_signals.rs`, `cargo test -p flektor-host-api --lib --locked` passed **1,478 tests**. Testing `flektor-ports` directly reports zero tests because the shared source is exercised by Host API.
- `edit-manifest`: with the temporary description change applied to `connectors/docker/provider/Cargo.toml`, `cargo check -p flektor-connector-docker-provider --lib --locked` passed.
- Both temporary edits were reverted. Their command logs are in the ignored `target/dev00-edit-validation/logs/` scratch directory.

## Windows validation findings

- D14 ran `./scripts/check.sh affected flektor-host-api` in the clean measurement worktree and failed in the architecture boundary step after 33 s because `target/assembled/assembly-manifest.json` was absent. A clean worktree has no assembled SDK output, and the D17 failure prevents generating it.
- D15 ran `./scripts/check.sh` and stopped at the SDK assembly step after 6.539 s with exit 1.
- D17 failed on the baseline commit. The required `RUST_BACKTRACE=1` retry and direct `flektor-assemble.exe --out <dir>` diagnostic both reproduced `assembly failed: include path in <redacted> is not a workspace file: <redacted>`. `scripts/assemble/src/error.rs` deliberately formats `AssemblyError::InvalidInclude` with both path fields redacted, so this RFC cannot capture the requested include path without changing assembler behavior, which is out of scope.
- D16 remains pending: inspect an existing `ubuntu-24.04` `rust-quality` Actions run for queue/setup/cache/compile/test timings. Do not dispatch a run or push solely for this measurement.

## Repository validation after the baseline

- `cd scripts/tests && PYTHONPATH=../internal python3 -m unittest test_measure_dev_loop -v`: **7 tests passed**.
- `./scripts/check.sh docs`: passed, including the permanent-English and local-link checks.
- `./scripts/check.sh scripts`: **617 tests**, 16 failures and 15 errors. The new measurement tests
  passed; the suite also invokes `.sh` files directly from Windows Python and contains POSIX-path
  assertions and release-version fixture failures. Its Linux result remains pending.
- `./scripts/check.sh`: stopped at SDK assembly with the D17 redacted `InvalidInclude` failure.
- `./scripts/check.sh api`: stopped because `cargo-public-api 0.52.0` is not installed; the
  PERF-00 follow-up remains pending after installing that tool.

## Raw per-run seconds

<details><summary>D01: passed</summary>

```text
owner check, cold: 31.646013s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D01-owner-check-cold-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D01-owner-check-cold-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D02: passed</summary>

```text
owner check, no change: 0.391646s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-1.stderr.log
owner check, no change: 0.404051s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-2.stderr.log
owner check, no change: 0.377388s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-3.stderr.log
owner check, no change: 0.348325s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-4.stderr.log
owner check, no change: 0.352088s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D02-owner-check-no-change-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D03: passed</summary>

```text
owner check, private body edit: 2.061244s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-1.stderr.log
owner check, private body edit: 1.954876s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-2.stderr.log
owner check, private body edit: 1.967574s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-3.stderr.log
owner check, private body edit: 1.951598s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-4.stderr.log
owner check, private body edit: 1.981319s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D03-owner-check-private-body-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D04: passed</summary>

```text
owner check, comment-only edit: 2.167414s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-1.stderr.log
owner check, comment-only edit: 1.997169s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-2.stderr.log
owner check, comment-only edit: 1.980755s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-3.stderr.log
owner check, comment-only edit: 1.984413s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-4.stderr.log
owner check, comment-only edit: 1.990633s, exit=0, command=cargo check -p flektor-runtime --lib --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D04-owner-check-comment-only-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D05: passed</summary>

```text
contract edit, owner and consumers: 30.711622s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-1.stderr.log
contract edit, owner and consumers: 7.858996s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-2.stderr.log
contract edit, owner and consumers: 7.737816s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-3.stderr.log
contract edit, owner and consumers: 7.632206s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-4.stderr.log
contract edit, owner and consumers: 7.734688s, exit=0, command=cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D05-contract-edit-owner-and-consumers-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D06: passed</summary>

```text
Host API check, domain source edit: 15.844688s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-1.stderr.log
Host API check, domain source edit: 4.911790s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-2.stderr.log
Host API check, domain source edit: 4.921807s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-3.stderr.log
Host API check, domain source edit: 4.953711s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-4.stderr.log
Host API check, domain source edit: 4.938486s, exit=0, command=cargo check -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D06-host-api-check-domain-source-edit-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D07: passed</summary>

```text
leaf connector check warmup: 25.603498s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-warmup-run-0.stderr.log
  note: untimed warmup
leaf connector check: 0.469461s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-1.stderr.log
leaf connector check: 0.453386s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-2.stderr.log
leaf connector check: 0.430751s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-3.stderr.log
leaf connector check: 0.430297s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-4.stderr.log
leaf connector check: 0.436209s, exit=0, command=cargo check -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-check-run-5.stderr.log
leaf connector tests warmup: 42.958973s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-warmup-run-0.stderr.log
  note: untimed warmup
leaf connector tests: 0.605383s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-1.stderr.log
leaf connector tests: 0.494804s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-2.stderr.log
leaf connector tests: 0.572514s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-3.stderr.log
leaf connector tests: 0.499894s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-4.stderr.log
leaf connector tests: 0.504998s, exit=0, command=cargo test -p flektor-connector-docker-provider --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D07-leaf-connector-tests-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D08: passed</summary>

```text
SDK default check: 56.513051s, exit=0, command=cargo check -p flektor-sdk --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D08-sdk-default-check-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D08-sdk-default-check-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D09: passed</summary>

```text
SDK without default features: 37.551347s, exit=0, command=cargo check -p flektor-sdk --no-default-features --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D09-sdk-without-default-features-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D09-sdk-without-default-features-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D10: passed</summary>

```text
SDK public surface test build: 99.893276s, exit=0, command=cargo test -p flektor-sdk --test public_surface --no-run --timings --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D10-sdk-public-surface-test-build-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D10-sdk-public-surface-test-build-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D11: passed</summary>

```text
SDK public surface tests: 0.726472s, exit=0, command=cargo test -p flektor-sdk --test public_surface --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D11-sdk-public-surface-tests-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D11-sdk-public-surface-tests-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D12: passed</summary>

```text
Host API library tests warmup: 40.733150s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-warmup-run-0.stderr.log
  note: untimed warmup
Host API library tests: 3.559480s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-1.stderr.log
Host API library tests: 3.536118s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-2.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-2.stderr.log
Host API library tests: 3.544231s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-3.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-3.stderr.log
Host API library tests: 3.593279s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-4.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-4.stderr.log
Host API library tests: 3.602123s, exit=0, command=cargo test -p flektor-host-api --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-5.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D12-host-api-library-tests-run-5.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D13: passed</summary>

```text
domain library test-count control: 24.497942s, exit=0, command=cargo test -p flektor-domain --lib --locked, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D13-domain-library-test-count-control-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D13-domain-library-test-count-control-run-1.stderr.log
scenario note: all measured commands exited 0
```

</details>

<details><summary>D14: failed</summary>

```text
scoped validation warmup: 33.135302s, exit=1, command=./scripts/check.sh affected flektor-host-api, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D14-scoped-validation-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D14-scoped-validation-warmup-run-0.stderr.log
  note: untimed warmup
scenario note: measured command failed with exit code(s) 1
```

</details>

<details><summary>D15: failed</summary>

```text
full validation: 6.538976s, exit=1, command=./scripts/check.sh, stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D15-full-validation-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D15-full-validation-run-1.stderr.log
scenario note: measured command failed with exit code(s) 1
```

</details>

<details><summary>D16: pending</summary>

```text
pending: inspect an existing ubuntu-24.04 rust-quality GitHub Actions run for queue, setup, cache restore/upload, compile, and test timings via the Actions API; do not dispatch or push
scenario note: CI-only scenario; no push is performed by this tool
```

</details>

<details><summary>D17: failed</summary>

```text
Windows assembly warmup: 6.353606s, exit=1, command=cargo run -p flektor-assemble --locked -- --out 'C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\assembly-output-warmup', stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembly-warmup-run-0.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembly-warmup-run-0.stderr.log
  note: untimed warmup
Windows assembly backtrace retry: 0.735914s, exit=1, command=RUST_BACKTRACE=1 cargo run -p flektor-assemble --locked -- --out 'C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\assembly-output-backtrace', stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembly-backtrace-retry-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembly-backtrace-retry-run-1.stderr.log
Windows assembler binary diagnostic: 0.412472s, exit=1, command='C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\target-dev-loop-assembly\debug\flektor-assemble.exe' --out 'C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\assembly-output-direct', stdout=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembler-binary-diagnostic-run-1.stdout.log, stderr=C:\Users\dylan\Desktop\Proyectos\flektor\target\dev00-2026-11-16\logs\D17-windows-assembler-binary-diagnostic-run-1.stderr.log
scenario note: measured command failed with exit code(s) 1
```

</details>
