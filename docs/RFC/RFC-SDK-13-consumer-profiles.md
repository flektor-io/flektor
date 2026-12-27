# RFC SDK-13 · Simplify installation and SDK profile selection

**Implemented · P1 · Rust and TypeScript SDKs**

## Context and problem

Flektor offers workflow authoring, a managed local Host and remote sessions.
[The Rust manifest](../../sdk/rust/Cargo.toml) defaults to authoring. Local
[session creation](../../sdk/rust/src/client/session.rs) requires runtime. The
[Rust quickstart](../getting-started/rust.md) currently includes testing. The
[TypeScript SDK](../../sdk/typescript/README.md) loads a target-specific native bridge
for local creation and offers a remote connection. Its workspace packages and optional
native dependencies need not be consumer entry points. Cargo publication was deferred
in the [initial runbook](../releasing/0.1.0-manual-runbook.md).

## Starting point and prerequisites

**First task** — Compile two minimal consumers outside the workspace.

- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Create an evidence table for validate-only, embedded run, remote client and server.
   Record minimal features, runtime dependencies, host target, install source, build
   tools and unsupported combinations. Keep kernel and testing as advanced paths.
2. Compile the exact Rust starter with runtime alone against a clean packaged consumer.
   Remove testing from the starter only after the resulting example and output pass.
   Keep a separate testing recipe and leave default features unchanged initially.
3. Test TypeScript remote connection with native payloads absent and downloads disabled.
   Measure cold install bytes, imported modules and startup. Evaluate lazy loading or a
   lightweight entry point only if the existing package cannot meet the remote use case.
4. Preserve the main import and explicit organization, project and environment scope.
   Align documented differences with [the capability matrix](../reference/sdk-differences.md)
   through its source inputs. Coordinate quickstart edits with DOCS-02.

## Acceptance criteria

Verify all four consumer cases from isolated directories without workspace dependencies.
Check missing target errors, offline local startup with staged artifacts, remote auth failure,
shutdown and identical order output. Compare clean build time, dependency tree, package
bytes and API snapshots. State which cases used local artifacts versus registry installs.

## Scope and rollback

Keep working imports, feature defaults and target verification. Revert packaging
experiments that introduce implicit downloads or break supported targets. Do not treat
an unpublished package as available to consumers.

## Verification and handoff

Use clean packaged consumers and the affected SDK test suites. For Rust changes run
`bash ./scripts/check.sh fast <package>` and focused tests. Run API, contracts and
generated suites as applicable. Verify TypeScript declarations and actual runtime use.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

Recorded on 2026-12-23. **Every case used local artifacts.** No registry package exists yet, so the
Rust consumers used packed `.crate` files and the Node.js consumers used packed `.tgz` files, each in a
directory outside the workspace and with no network.

### Consumer profiles

| Case | Rust feature | npm packages | Host needed | Verified result |
| --- | --- | --- | --- | --- |
| Validate only | `authoring` (default) | `@flektor-io/sdk` | None | An unknown operation is reported with a suggestion |
| Embedded run | `runtime` | SDK and the runtime package of the target | In the same process | `{"orderId":42,"status":"processed"}` |
| Remote client | `client` | SDK alone | A running server | Same output. A wrong token and a stopped server fail with distinct codes |
| Server | `server` | Not available | The consumer is the Host | Same output, exit status 0 |

Build tools: Rust 1.95.0 or newer for the Rust cases and Node.js 22.13 or newer for the Node.js cases.
`kernel` and `testing` stay advanced paths. Default features did not change.

### Measurements

Rust, Windows x86-64, release profile, one run each. The remote case reused some compiled crates, so
its time is not comparable with the others.

| Case | Build | Crates | Executable |
| --- | --- | --- | --- |
| Validate only | 93 s | 126 | 2.1 MB |
| Remote client | 135 s, partly reused | 192 | 7.3 MB |
| Embedded run | 275 s | 213 | 73.1 MB |
| Server | 380 s | 213 | 73.4 MB |

Node.js 26.14, Linux x86-64 with glibc:

| Item | Value |
| --- | --- |
| Packed SDK | 3.8 MB |
| Packed runtime package | 17.4 MB |
| `node_modules` for a local Host | 41 MB |
| `node_modules` for a remote client | 24 MB |
| First local run, empty cache | 567 ms |
| Second local run | 266 ms |
| Import without a native package | 105 ms |

The main import works with the native package absent and never loads it, so a remote client needs no
second entry point or lazy loader.

### Changes

- The Rust starter now depends on `runtime` only. `testing` is a development dependency in the example,
  with its own section in the [workflow test guide](../guides/write-and-test-a-workflow.md).
- `quickstarts/projects.py` builds the starter with the same features and the default thread stack.
- The Host gateway now delivers a rejected credential to HTTP/1.1 clients. Before, a TypeScript client
  with a wrong token saw a broken connection and an "outcome unknown" error.

### Failure checks

| Check | Result |
| --- | --- |
| Native package absent, local Host requested | `NATIVE_BRIDGE_LIBRARY_MISSING` with the package name and the remedy |
| Local start with staged artifacts and no network | Passed |
| Wrong token, Rust and TypeScript | HTTP 401 and gRPC code 16, exit status 1 |
| Server stopped | `TRANSPORT_UNAVAILABLE` in Rust, code 14 in TypeScript, exit status 1 |

### Open points

- **Terminal output, corrected on 2026-12-24.** Offline validation reported three false
  `operation_input_mismatch` errors for the canonical `workflow.yaml`. The catalog schema of `core.end`
  required `kind` and rejected other properties, while the executor accepts any input. By decision of the
  repository owner, the schema now accepts any output. It checks `statusCode` and `headers` only when
  `kind` is `http`. The catalog digest changed before the first publication. The compatibility check
  proves that every input that the old schema accepted is still valid.
- `npm install --omit=optional` also omits the native part of Koffi, the FFI dependency of the SDK. The
  installer then tries to compile it. A remote client does not use Koffi, but its install can still fail
  for this reason. RFC SDK-12 recorded the same result on macOS. The release workflow and the manual
  runbook install with this option, so check that step before the first publication.
- The error for an unsupported processor could not be tested on real hardware.
- API snapshots did not change for this RFC. The exact comparison is part of the `api` suite.
