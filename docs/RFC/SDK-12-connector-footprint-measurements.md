# SDK-12 connector distribution measurements

**Status:** Measured on 2026-12-18 from connector binaries built at frozen source commit `7bc881b5bed77d8dad63a32a8d5d63bccaaf525f`. macOS x86_64 and Windows artifacts are pending.

This report records release profile connector sidecars for macOS arm64 and the available Linux GNU targets. It contains 44 measured binaries and 44 measured local package archives. The byte values come from the files produced by the build and package commands below; none are estimates from source size.

## Version alignment and package preview

The provider package source of truth is `workspace.package.version` in `Cargo.toml`, currently
`0.1.0`. Every catalogued provider Cargo manifest inherits that version, and each sidecar's
`--flektor-package-metadata` output reports it through `CARGO_PKG_VERSION`. The official publication
catalog is now aligned to `0.1.0`. The publisher validates every official provider manifest against
the catalog, and its identity check still rejects a binary whose embedded package ID, version, or
namespace differs. Focused tests cover both the version alignment and rejection of a sidecar version
mismatch.

The local package preview uses the 44 already-built target artifacts for all 15 connectors and a
temporary target-filtered catalog. It was generated with release label `v0.1.0-local-preview` and
provenance source revision `local-preview-7bc881b5`; it is a measurement preview, not an uploadable
release. The official catalog declares 84 variants. Forty are still missing: 14 `x86_64-apple-darwin`
variants and 26 Windows variants. The MacBook has no installed x86_64 Apple Rust target and cannot
run x86_64 binaries under Rosetta. Windows remains pending the Windows PC. The index is therefore
partial and has no production detached signature. Do not publish the preview.

The [asset inventory](SDK-12-plugin-publication-assets.csv) contains one row for every declared
package/target pair and its CycloneDX SBOM, plus the publication metadata and root-signed release
inventory: 176 expected release assets total. It records exact sizes and SHA-256 values for all 44
measured package archives, final HTTPS URLs, and explicit pending statuses for the 40 missing
package targets, 84 not-generated SBOMs, production index signature, and release inventory. Syft is
not installed in this MacBook environment; access to the Docker daemon is denied in this session, so
no local SBOM was generated or schema validation claimed.

## Measurement method and baselines

- Each binary size is the byte count of the staged `binary` file.
- The compressed size is the actual `.tar.zst` archive size produced by `publish_plugin_packages.py` with zstd level 19.
- The unpacked size is the verified sum of the archive's regular file contents: executable, `manifest.json`, `LICENSE`, and `THIRD-PARTY-NOTICES.txt`. This is the install increase attributed to one connector package. It counts file bytes and excludes filesystem block allocation.
- “SDK + connector” adds that unpacked size to the SDK npm tarball's unpacked size. The package baseline is **13,973,040 B unpacked** and **3,836,283 B compressed**, measured with `npm pack --offline --ignore-scripts --json`.
- The SDK's platform runtime is a separate npm package. The table below gives its measured package size so an SDK install including its runtime can also be compared.

| Target | SDK package (unpacked / compressed, B) | Runtime package (unpacked / compressed, B) |
| --- | ---: | ---: |
| `aarch64-apple-darwin` | 13,973,040 / 3,836,283 | 13,865,307 / 13,855,585 |
| `x86_64-unknown-linux-gnu` | 13,973,040 / 3,836,283 | 17,035,622 / 17,007,517 |
| `aarch64-unknown-linux-gnu` | 13,973,040 / 3,836,283 | 15,200,732 / 15,170,947 |

## Per connector measurements

All values are exact bytes. “Install increase” includes the connector executable and package metadata/license files. “SDK + connector” uses the SDK npm package baseline and excludes the separately listed platform runtime package.

### `aarch64-apple-darwin` (macOS arm64)

| Connector | Binary (B) | `.tar.zst` (B) | Install increase (B) | SDK + connector (B) |
| --- | ---: | ---: | ---: | ---: |
| cache | 4,035,504 | 1,408,197 | 4,571,160 | 18,544,200 |
| data-plane | 4,250,816 | 1,427,571 | 4,787,086 | 18,760,126 |
| data-validation | 4,003,488 | 1,407,740 | 4,536,640 | 18,509,680 |
| dataframe | 46,673,712 | 11,648,412 | 47,214,789 | 61,187,829 |
| decision-table | 3,919,568 | 1,371,781 | 4,452,717 | 18,425,757 |
| docker | 4,238,176 | 1,484,779 | 4,773,186 | 18,746,226 |
| http | 4,300,400 | 1,490,740 | 4,840,852 | 18,813,892 |
| kubernetes | 6,117,776 | 2,263,048 | 6,652,227 | 20,625,267 |
| messaging | 3,969,968 | 1,386,843 | 4,508,120 | 18,481,160 |
| python | 5,867,024 | 2,034,279 | 6,400,557 | 20,373,597 |
| reconcile | 3,935,312 | 1,376,211 | 4,468,963 | 18,442,003 |
| s3 | 3,869,136 | 1,348,143 | 4,404,366 | 18,377,406 |
| sql | 4,615,728 | 1,524,292 | 5,164,456 | 19,137,496 |
| ssh | 6,593,792 | 2,262,764 | 7,129,909 | 21,102,949 |
| **All connectors on this target** | **106,390,400** | **32,434,800** | **113,905,028** | **127,878,068** |

### `x86_64-unknown-linux-gnu` (Linux x86_64 GNU)

| Connector | Binary (B) | `.tar.zst` (B) | Install increase (B) | SDK + connector (B) |
| --- | ---: | ---: | ---: | ---: |
| cache | 4,529,312 | 1,512,099 | 5,064,972 | 19,038,012 |
| data-plane | 4,769,568 | 1,550,650 | 5,305,842 | 19,278,882 |
| data-validation | 4,475,264 | 1,508,850 | 5,008,420 | 18,981,460 |
| dataframe | 54,129,696 | 13,146,967 | 54,670,777 | 68,643,817 |
| decision-table | 4,373,592 | 1,472,561 | 4,906,745 | 18,879,785 |
| docker | 4,749,056 | 1,591,254 | 5,284,070 | 19,257,110 |
| http | 4,912,088 | 1,605,307 | 5,452,544 | 19,425,584 |
| kubernetes | 7,090,120 | 2,460,989 | 7,624,575 | 21,597,615 |
| messaging | 4,433,376 | 1,487,521 | 4,971,532 | 18,944,572 |
| python | 6,621,400 | 2,212,803 | 7,154,937 | 21,127,977 |
| reconcile | 4,396,832 | 1,478,041 | 4,930,487 | 18,903,527 |
| s3 | 4,316,848 | 1,443,087 | 4,852,082 | 18,825,122 |
| shell | 4,583,712 | 1,544,453 | 5,117,813 | 19,090,853 |
| sql | 5,216,744 | 1,654,450 | 5,765,476 | 19,738,516 |
| ssh | 7,744,584 | 2,524,129 | 8,280,705 | 22,253,745 |
| **All connectors on this target** | **126,342,192** | **37,193,161** | **134,390,977** | **148,364,017** |

### `aarch64-unknown-linux-gnu` (Linux arm64 GNU)

| Connector | Binary (B) | `.tar.zst` (B) | Install increase (B) | SDK + connector (B) |
| --- | ---: | ---: | ---: | ---: |
| cache | 4,077,656 | 1,446,246 | 4,613,317 | 18,586,357 |
| data-plane | 4,339,800 | 1,474,085 | 4,876,075 | 18,849,115 |
| data-validation | 4,077,656 | 1,444,064 | 4,610,813 | 18,583,853 |
| dataframe | 47,663,296 | 12,078,812 | 48,204,378 | 62,177,418 |
| decision-table | 4,012,120 | 1,408,483 | 4,545,274 | 18,518,314 |
| docker | 4,339,808 | 1,525,026 | 4,874,823 | 18,847,863 |
| http | 4,405,336 | 1,530,428 | 4,945,793 | 18,918,833 |
| kubernetes | 6,306,848 | 2,367,035 | 6,841,304 | 20,814,344 |
| messaging | 4,012,120 | 1,424,432 | 4,550,277 | 18,523,317 |
| python | 5,978,256 | 2,109,046 | 6,511,794 | 20,484,834 |
| reconcile | 4,012,120 | 1,413,046 | 4,545,776 | 18,518,816 |
| s3 | 3,946,584 | 1,384,567 | 4,481,819 | 18,454,859 |
| shell | 4,143,200 | 1,476,640 | 4,677,302 | 18,650,342 |
| sql | 4,733,016 | 1,571,144 | 5,281,749 | 19,254,789 |
| ssh | 6,765,824 | 2,392,002 | 7,301,946 | 21,274,986 |
| **All connectors on this target** | **112,813,640** | **35,045,056** | **120,862,440** | **134,835,480** |

## Combined distribution sizes

The connector totals below sum every connector available for one target. The last install column includes the SDK and its matching platform runtime. These are 44 local preview variants; the full 84-variant catalog still has 40 pending targets.

| Target | Connectors | Binary bytes | Connector archives compressed (B) | Connector packages unpacked (B) | SDK + connectors installed (B) | SDK + runtime + connectors installed (B) | SDK + connector archives compressed (B) | SDK + runtime + connector archives compressed (B) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `aarch64-apple-darwin` | 14 | 106,390,400 | 32,434,800 | 113,905,028 | 127,878,068 | 141,743,375 | 36,271,083 | 50,126,668 |
| `x86_64-unknown-linux-gnu` | 15 | 126,342,192 | 37,193,161 | 134,390,977 | 148,364,017 | 165,399,639 | 41,029,444 | 58,036,961 |
| `aarch64-unknown-linux-gnu` | 15 | 112,813,640 | 35,045,056 | 120,862,440 | 134,835,480 | 150,036,212 | 38,881,339 | 54,052,286 |
| **All measured target artifacts, cumulative pool** | **44** | **345,546,232** | **104,673,017** | **369,158,445** | — | — | — | — |

The cumulative row is the sum of separate target artifacts, not the install size on one machine.

## Shared dependencies

The 15 publication catalog entries have empty connector-package `dependencies` arrays. No connector archive depends on another connector package. Each archive repeats its manifest and license files; there is no package-level deduplication in these size totals. Rust crate dependencies are included in each built executable.

The Linux GNU executables were inspected with `ldd` inside the matching manylinux images. Their shared system libraries were `libc.so.6`, `libdl.so.2`, `libgcc_s.so.1`, `libm.so.6`, and `libpthread.so.0`; no missing library was reported. The macOS executables were inspected with `otool -L`; their shared dependencies are system libraries/frameworks (`CoreFoundation`, `Foundation`, `IOKit`, `OpenDirectory`, `Security`, `SystemConfiguration`, `libSystem`, `libiconv`, `libobjc`, and `libsasl2`). These operating system libraries are supplied by the target system and are outside the connector archives and install totals.

The machine-readable binary and package measurements are in [SDK-12-connector-footprint-measurements.csv](SDK-12-connector-footprint-measurements.csv). Full package-target status, archive hashes, and final URLs are in [SDK-12-plugin-publication-assets.csv](SDK-12-plugin-publication-assets.csv).

## Build and validation record

The binaries were built from frozen connector source commit `7bc881b5bed77d8dad63a32a8d5d63bccaaf525f`. The current publication catalog declares six target triples and 84 variants; this MacBook staged 44. Fourteen macOS x86_64 and 26 Windows variants are pending. The catalog defines no Linux musl connector artifacts. Docker's free disk space stayed above the owner's 30 GiB floor: the recorded minimums were 39.60 GiB during the macOS target run, 55.16 GiB during Linux x86_64, and 55.89 GiB during Linux arm64. Connector Cargo target directories were cleaned after builds. A later interrupted repository validation reached 34 GiB free; `cargo clean` then removed 32.7 GiB and restored the host to 64 GiB free.

Linux builds used the pinned `quay.io/pypa/manylinux_2_28_x86_64` image (`sha256:a68affc83eb85ea2d53c3ae9a72166148da53633b0a0e78b09b4ada08d958f5e`) and `quay.io/pypa/manylinux_2_28_aarch64` (`sha256:daedec8eee37001857cff8e048a301ccb6b70ac8e3c7200b6c431a8748028e96`). Rust was `1.100.1`; protoc was `33.0` with verified per-architecture hashes. Cargo ran offline with `CARGO_BUILD_JOBS=3` and `RUSTFLAGS='-C debuginfo=0'`. The x86_64 target ran under Docker's `linux/amd64` emulation on the arm64 Mac.

The macOS sidecar builder ran connector unit tests before its release build. Results:

| Connector | macOS arm64 unit tests |
| --- | ---: |
| cache | 40 passed |
| data-plane | 20 passed |
| data-validation | 0 tests |
| dataframe | 33 passed |
| decision-table | 0 tests |
| docker | 21 passed |
| http | 60 passed on retry |
| kubernetes | 22 passed |
| messaging | 66 passed |
| python | 21 passed |
| reconcile | 0 tests |
| s3 | 25 passed |
| shell | no macOS target |
| sql | 16 passed |
| ssh | 17 passed |

The first HTTP test invocation reported 35 passed and 25 failed; the immediate retry passed all 60. The three zero-test results are not test coverage.

Linux x86_64 tests passed for HTTP (60), S3 (25), and SQL (16). Shell ran 45 tests: 29 passed and 16 failed because nested process enforcement was unavailable in the Docker environment. The remaining Linux connector test suites were not run. The arm64 Linux sidecars were built in release-only mode without connector test suites. Both Linux target builds staged all 15 release sidecars successfully.

The Linux installed Node consumer conformance smoke could not be run under the no-registry constraint. The local npm cache had no Linux Koffi prebuild tarball, and resolving cached Koffi metadata with `npm pack --offline koffi@3.3.8 --pack-destination /private/tmp/flektor-sdk12-koffi-offline` failed with `ENOTCACHED`. No online npm command was run.

## Commands executed

The sidecar package set and target-specific feature flags came from `scripts/release/build_plugin_sidecars.py` and the publication catalog. For each listed target, the release build command form was:

```sh
cargo +1.100.1 build --package <cargo-package> --bin <sidecar-binary> [--features <catalog-features>] --target <target-triple> --release --locked
```

The package/feature mapping was: `http` → `flektor-connector-http-provider` / `flektor-http-sidecar`; `s3` → `flektor-connector-s3-provider` / `flektor-s3-sidecar`; `sql` → `flektor-connector-sql-provider` / `flektor-sql-sidecar` with `sql-postgres,sql-mysql`; `shell` → `flektor-connector-shell-provider` / `flektor-shell-sidecar` (Linux only); `docker` → `flektor-connector-docker-provider` / `flektor-docker-sidecar`; `kubernetes` → `flektor-connector-kubernetes-provider` / `flektor-kubernetes-sidecar` with `kubernetes`; `ssh` → `flektor-connector-ssh-provider` / `flektor-ssh-sidecar` with `ssh`; `python` → `flektor-connector-python-provider` / `flektor-python-sidecar`; `dataframe` → `flektor-connector-dataframe-provider` / `flektor-dataframe-sidecar` with `dataframe`; `data-validation` → `flektor-connector-data-validation-provider` / `flektor-data-validation-sidecar`; `decision-table` → `flektor-connector-decision-table-provider` / `flektor-decision-table-sidecar`; `reconcile` → `flektor-connector-reconcile-provider` / `flektor-reconcile-sidecar`; `messaging` → `flektor-connector-messaging-provider` / `flektor-messaging-sidecar` with `messaging-kafka,messaging-amqp,messaging-sqs`; `cache` → `flektor-connector-cache-provider` / `flektor-cache-sidecar` with `cache-redis`; `data-plane` → `flektor-connector-data-plane-provider` / `flektor-data-plane-sidecar` with `data-plane-postgres`.

The target build invocations were:

```sh
python3 scripts/release/build_plugin_sidecars.py aarch64-apple-darwin
/private/tmp/flektor-sdk12-linux-connector-build.sh x86_64-unknown-linux-gnu
/private/tmp/flektor-sdk12-linux-connector-build.sh aarch64-unknown-linux-gnu
```

The Linux wrapper used the manylinux images and offline Cargo settings above. In the disposable checkout only, its sidecar build script was made resumable and ran the exact catalog release build command without rerunning unit tests for the arm64 target and remaining x86_64 packages. The checked-in source was not changed.

The official package builder was first run with the filtered temporary catalog still at version `1.0.0`; this command failed at the embedded package identity check:

```sh
python3 scripts/internal/publish_plugin_packages.py \
  --catalog /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/catalog.json \
  --builds-dir /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds \
  --archives-dir /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/archives \
  --output /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/publication.json \
  --source-revision 7bc881b5bed77d8dad63a32a8d5d63bccaaf525f \
  --release 1.0.0-local
```

After aligning the package versions in that temporary catalog to the binaries' `0.1.0` identity, the diagnostic command that succeeded was:

```sh
python3 scripts/internal/publish_plugin_packages.py \
  --catalog /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/catalog.json \
  --builds-dir /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds \
  --archives-dir /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/archives \
  --output /private/tmp/flektor-sdk12-connector-measurements-7bc881b5/publication.json \
  --source-revision 7bc881b5bed77d8dad63a32a8d5d63bccaaf525f \
  --release 0.1.0-local
```

The SDK and runtime baseline command was `npm pack --offline --ignore-scripts --json` in each SDK/runtime package directory. It accessed no registry. The archive builder verified all 44 archive hashes, package manifests, embedded executable digests, provenance, and unpacked sizes. The external library inspections were:

```sh
for f in /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds/*/aarch64-apple-darwin/binary; do otool -L "$f" | sed '1d'; done | awk '{print $1}' | sort -u
docker run --rm --platform linux/amd64 --memory=2g -v /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds:/plugins:ro quay.io/pypa/manylinux_2_28_x86_64 bash -euo pipefail -c 'for f in /plugins/*/x86_64-unknown-linux-gnu/binary; do ldd "$f"; done | awk "/=>/ {print \$1} /not found/ {print \"NOT_FOUND:\" \$0}" | sort -u'
docker run --rm --platform linux/arm64 --memory=2g -v /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds:/plugins:ro quay.io/pypa/manylinux_2_28_aarch64 bash -euo pipefail -c 'for f in /plugins/*/aarch64-unknown-linux-gnu/binary; do ldd "$f"; done | awk "/=>/ {print \$1} /not found/ {print \"NOT_FOUND:\" \$0}" | sort -u'
```

Earlier repository checks (before the publication-flow changes):

- `./scripts/check.sh docs` passed: 695 Markdown links, 11 Rust documentation snippets compiled, and doctests passed for `flektor-sdk` (3) and `flektor-plugin-sdk` (2); one snippet was intentionally ignored with a reason.
- `./scripts/check.sh plan`, `./scripts/check.sh evidence`, and `git diff --check` passed. The plan classified all three changed files as documentation with no compiling Rust owners.
- `./scripts/check.sh` first failed before checks because the default Python 3.9 lacks `tomllib`. Retrying with `PATH=/private/tmp/flektor-sdk12-python312-bin:$PATH ./scripts/check.sh` passed the disk guard, architecture, inventories, formatting, workspace check, Clippy, benchmark checks, rustdoc, documentation, and SDK Wasm checks. It was interrupted while compiling workspace tests at 34 GiB free to preserve the 35 GiB safety margin; no workspace test binaries ran. The completed configuration inventory unit step ran 21 tests. `cargo clean` removed 71,096 files (32.7 GiB), leaving 64 GiB free.
- Docker Desktop was restored to `MemoryMiB=8192` and restarted after the temporary build setting. Its engine reports 8,317,202,432 bytes of available memory.

### Current version-aligned local preview

The official catalog was changed from `1.0.0` to `0.1.0` for all 15 connector providers, matching
the Cargo workspace and embedded sidecar identities. The current validation commands passed:

```sh
python3.12 scripts/tests/test_publish_plugin_packages.py
python3.12 scripts/tests/test_fetch_plugin_registry.py
python3.12 scripts/internal/publish_plugin_packages.py --check
```

The 44 archives were regenerated from the already staged binaries with a temporary catalog filtered
to `aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`, and `aarch64-unknown-linux-gnu`. The complete
command was:

```sh
python3.12 scripts/internal/publish_plugin_packages.py \
  --catalog /private/tmp/flektor-plugin-publication-0.1.0-local-preview/catalog-available-targets.json \
  --output /private/tmp/flektor-plugin-publication-0.1.0-local-preview/publication \
  --archives-dir /private/tmp/flektor-plugin-publication-0.1.0-local-preview/publication/packages \
  --builds-dir /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds \
  --release v0.1.0-local-preview \
  --source-revision local-preview-7bc881b5 \
  --base-url https://github.com/flektor-io/flektor/releases/download/v0.1.0
```

A local audit reopened and verified all 44 archives against their index entries and package
manifests, confirmed 15 package entries and 44 target artifacts, and checked every archive size and
SHA-256. The combined local preview is 345,546,232 raw binary bytes, 104,673,017 compressed
archive bytes, and 369,158,445 unpacked bytes. The per-target SDK/runtime totals are in the tables
above. Package dependencies in all 15 catalog entries are empty; the shared dependencies are the
target operating-system libraries listed above.

The [asset inventory](SDK-12-plugin-publication-assets.csv) lists all 84 declared package targets,
with exact sizes and hashes for the 44 measured assets and blank measurements for the 40 pending
variants. Missing variants are 14 macOS x86_64 and 26 Windows; Windows remains pending the PC. The
preview index was generated from the filtered temporary catalog and is unsigned. The production
signature was not generated because no release private key was supplied. No release asset was
uploaded, no GitHub CLI publication command was run, and no npm registry was accessed.

At the start of package generation, 59.89 GiB were free; after packaging, 59.89 GiB remained free.
No Cargo build ran during that package-generation phase. Later Rust validations built disposable
workspace `target` output and are recorded below. The previous frozen Mac/Linux builds had recorded
minima of 39.60 GiB (macOS), 55.16 GiB (Linux x86_64), and 55.89 GiB (Linux arm64).

The manual, no-Actions publication commands, CycloneDX SBOM generation, root-certified inventory
signing, and immutable-tag verification steps are documented in [manual connector
publication](../releasing/manual-plugin-publication.md). No package was published, and the connector
measurement commands made no npm registry request.

### Validation after the publication-flow update

| Command | Result |
| --- | --- |
| `python3.12 scripts/internal/publish_plugin_packages.py --check` | Passed; all 15 catalog entries and provider Cargo versions validate. |
| `PATH="$(brew --prefix openssl@3)/bin:$PATH" python3.12 scripts/internal/publish_plugin_packages.py --check --for-release` | Passed with OpenSSL 3.5.10; all 15 catalog entries and the existing root-certified release key validate. macOS system LibreSSL 3.3.6 cannot verify this Ed25519 certificate and misleadingly reports a trust-root mismatch. |
| `python3.12 scripts/tests/test_publish_plugin_packages.py` | Passed, 27 tests; version alignment is covered and embedded sidecar mismatches remain rejected. |
| `python3.12 scripts/tests/test_fetch_plugin_registry.py` | Passed, 6 tests, including Release-first and Pages fallback behavior. |
| Full-catalog package command using the staged Mac/Linux builds | Failed closed at `flektor-http@0.1.0` target `x86_64-apple-darwin`; only the 44 available artifacts are measured. |
| `./scripts/check.sh fast flektor-app-cli` | Passed in 42 s. |
| `cargo test -p flektor-app-cli --lib redirects_are_limited_to_signed_or_known_release_asset_origins --locked` | Passed, 1 test; 84 filtered out. |
| `cargo test -p flektor-app-cli --bin flektorctl redirects_are_limited_to_signed_or_known_release_asset_origins --locked` | Ran 0 tests; this is not coverage. |
| `./scripts/check.sh docs` | Passed: 703 Markdown links, 11 compiled Rust snippets, and 5 doctests (3 `flektor-sdk`, 2 `flektor-plugin-sdk`). |
| `cargo fmt --all -- --check`; `git diff --check` | Passed after formatting the added CLI test. |
| `./scripts/check.sh plan`; `./scripts/check.sh evidence` | Passed. The plan identifies `flektor-app-cli` as the compiling owner for the Rust source and classifies the catalog as unmapped, requiring the full suite. The final tree digest is recorded in the completion report. |
| `./scripts/check.sh` | Incomplete. Disk guard, architecture, inventories, config tests (21), workspace all-target/all-feature check, Clippy, benchmark checks, rustdoc, documentation, and initial SDK checks passed. The monitor interrupted a later Cargo stage at 35.93 GiB free; no workspace test suite ran. |
| `cargo clean` after interruption | Passed; removed 74,853 files (32.6 GiB) from disposable `target`; free space returned to 65.23 GiB. The staged connector binaries under `/private/tmp` were retained. |

The full-catalog availability preflight used this exact command and exited with the missing-target
error shown in the table:

```sh
python3.12 scripts/internal/publish_plugin_packages.py \
  --output /private/tmp/flektor-plugin-publication-full-catalog-preflight \
  --archives-dir /private/tmp/flektor-plugin-publication-full-catalog-preflight/packages \
  --builds-dir /private/tmp/flektor-sdk12-connector-root-7bc881b5/dist/plugin-builds \
  --release v0.1.0 \
  --source-revision 7bc881b5bed77d8dad63a32a8d5d63bccaaf525f \
  --base-url https://github.com/flektor-io/flektor/releases/download/v0.1.0
```

The release trust check requires Homebrew OpenSSL 3 on macOS; using the system LibreSSL gives a
misleading certificate mismatch. A prior attempt to derive the release public key with LibreSSL
failed because it does not support Ed25519. Syft was not installed and Docker daemon access returned
`permission denied`, so no SBOMs were generated or schema-validated. A read-only `gh release view v0.1.0` check could not reach
`api.github.com`; the exact attempted command was
`gh release view v0.1.0 --repo flektor-io/flektor --json tagName,isDraft,assets,isImmutable`.
No `gh release create`, `gh release upload`, or npm registry command was run.
