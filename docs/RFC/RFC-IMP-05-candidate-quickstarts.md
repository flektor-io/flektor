# RFC IMP-05 · Connect both quickstarts to local candidate artifacts

**Implemented · P1 · S · SDK and developer experience**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [DX-A01](../analysis/sdk-and-developer-experience.md)

## Problem and evidence

The [Rust](../getting-started/rust.md) and [TypeScript](../getting-started/typescript.md) entry points send pre-publication readers to contributor setup. The standalone manifests still require registry packages. Both clean offline probes stopped at dependency resolution. [SDK-13](RFC-SDK-13-consumer-profiles.md) already demonstrated packed consumers.

## Starting point

**First task** — Run the existing [external verifier](../../scripts/internal/verify_quickstarts.py) for one language at a time and identify the shortest supported path from checkout to the shared order result.

**Dependencies** — Use OSS-03 for publication status and REL-08 for installed consumer evidence.

## Proposal

1. Deliver the missing reader instructions under [OSS-03](RFC-OSS-03-quickstarts.md). Separate builder prerequisites and artifact staging from consumer installation. Reuse its local dependency mechanism and target-matched TypeScript runtime.
2. Link the exact commands and expected output from both guides and standalone READMEs. Keep CLI help and playground development optional.
3. Explain how to distinguish a missing native payload, authentication error and unavailable server. Keep registry commands visibly pending until availability receipts exist.

## Acceptance and evidence

On a clean builder stage artifacts, then run the two isolated consumers with only those artifacts and documented dependencies available. Check orderId 42, processed status and clean session closure. Exercise Node and Bun independently. Remove the optional native package and check the remedy. Record OS, toolchain, setup, build and first-run time separately. Do not count a cache miss as a workflow failure.

## Compatibility and rollback

Keep registry manifests and default features unchanged. Remove the candidate branch of the instructions only after real registry consumption is verified. Fall back to the external verifier if a simplified command breaks.

## Implementation record

Recorded on 2026-12-26 from `main` at `4459660`. Every case used local artifacts. No registry package
exists yet. The change holds documentation only: both guides and both standalone READMEs.

### Environment

Ubuntu 24.04, x86-64, glibc 2.39, 4 CPU cores. Rust 1.100.1, Python 3.13, `protoc` 3.21.12,
Bun 1.4.5, Node.js 22.24 with npm 10.9. The builder was a fresh container without a `target` directory.

### Consumers

Each consumer ran in its own directory with an empty home directory and only the tools of its runtime
on `PATH`. A mount namespace hid the checkout. The commands were read from the guides. Third-party
packages came from the public npm registry and crates.io.

| Consumer | Setup | Build | First run | Second run | Result |
| --- | --- | --- | --- | --- | --- |
| Node.js | 3.9 s install | None | 0.90 s | 0.45 s | `{"orderId":42,"status":"processed"}`, exit 0 |
| Bun | 0.4 s install | None | 0.87 s | 0.39 s | The same |
| Rust, debug profile | 3.5 s extract and fetch | 500 s | 0.03 s | 0.04 s | The same |

The exit status 0 includes a clean session close. The Rust times of the run are those of the built
executable. A `cargo run` after the build took about 17 s, see the open points.

The builder installed the Wasm tools in 9 s. A first build without them stopped at the Wasm step after
1360 s. The complete verifier run for both languages then took 3429 s and reused that Cargo output.
The verifier ended with `verified quickstart: rust` and `verified quickstart: typescript`.

### Failure checks

| Check | Result |
| --- | --- |
| Native package removed, Node.js and Bun | `NATIVE_BRIDGE_LIBRARY_MISSING` with the package name. Installing the two files again restored the result |
| Wrong token | Node.js: code 16. Rust: HTTP 401 |
| No server at the endpoint | Node.js: code 14. Rust: `TRANSPORT_UNAVAILABLE` |
| npm 11 instead of npm 10 | The install warns about the Koffi install script and the example passes |

### Open points

- **A Rust consumer needs `protoc`.** The guide said the opposite. Without `protoc` the build script of
  the packed `flektor-host` fails. The guide now lists it as a requirement. Removing the requirement
  means packaging the generated code, which is a change of the product.
- **Every Cargo build of a consumer compiles `flektor-host` again.** Its build script watches
  `../Cargo.toml`, which does not exist outside the workspace, so Cargo marks the crate as changed.
  The repair belongs to `hosting/build.rs`.
- Only Linux x64 with glibc was tested. The Rust consumers used Rust 1.100.1, not the minimum 1.95.
- After publication, run the registry commands of both guides and then remove the candidate sections.
