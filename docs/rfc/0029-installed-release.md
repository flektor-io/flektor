# RFC 0029 — Installed artifacts and final compatibility rehearsal

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0021](0021-state-races.md), [RFC 0022](0022-storage-modules.md), [RFC 0024](0024-provider-profiles.md), [RFC 0025](0025-connector-promotion.md), [RFC 0026](0026-diagnostics.md), [RFC 0027](0027-developer-experience.md), [RFC 0028](0028-bounded-performance.md)

## Evidence and ownership

The earlier unoptimized native package terminated with signal 4 under both Node and Bun. Increasing
Rust and Koffi stacks together let the external sample run. An optimized workspace suite passed on
another branch. These observations do not isolate the cause or certify the unified release. The
optional runtime package is checked against the SDK manifest and the CLI launcher is separate.

- [scripts/conformance/consumers/smoke_rust_consumer.py](../../scripts/conformance/consumers/smoke_rust_consumer.py)
- [scripts/conformance/consumers/smoke_typescript_consumer.py](../../scripts/conformance/consumers/smoke_typescript_consumer.py)
- [scripts/release/package_native_hosts.py](../../scripts/release/package_native_hosts.py)
- [apps/cli/npm/cli/bin/flektorctl.js](../../apps/cli/npm/cli/bin/flektorctl.js)
- [.github/workflows/release.yml](../../.github/workflows/release.yml)

The [clean declaration experiment](0.2.0/investigations/README.md#consumer-and-tooling-investigation)
reproduced stale build output rejecting connector names. PR 29A must compile both supported
forms against the same archive and reject a stale declaration manifest before packaging.

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Validate the archive that will ship. Workspace imports mask missing dependencies. Isolate each platform run and retain compact manifests instead of full environments.

[investigations](0.2.0/investigations/README.md) · [cross layer](0.2.0/test-matrices/cross-layer.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Require 30I before 29A. Include 30 connector crates, 15 wrappers, 87 target packages and the legacy signed bundles in the rehearsal.

## Required behavior

Build optimized candidate packages from the same source and contract. Run a clean local registry and
fresh caches with downloads disabled. Test Node alone and Bun alone, optional dependencies installed
and omitted, process and in-process modes, strict .mts and .cts consumers, all nine public entry
points and optional Nest peers. Exercise the SDK runtime prepare command and flektorctl argument,
signal and exit forwarding. Validate native identity mismatches before loading.

Reproduce the debug failure in a disposable child, changing only one variable per run across build
mode, Rust stack and Koffi stack. Capture exit status and sanitized diagnostics. A public quickstart
must work with default settings in release. Test macOS arm64, Windows x64 MSVC, Linux x64 and arm64
on glibc and musl using native runners. Run a fresh Cargo consumer with packaged crates and no
workspace patches. Preserve supported target selection and feature flags.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```text
npm install @flektor-io/sdk@0.2.0
node src/main.mjs
bun run src/main.ts
cargo add flektor-sdk@=0.2.0 --features runtime
cargo run --locked
```

## Implementation changes

### PR 29A

[Implementation and regression case](0.2.0/pull-requests/29A.md)

After 21B,22K,24C,25D,26B,27B,28B,30I. Branch suggestion — `feat/020-installed-release-a`.

Create an isolated package rehearsal per target and capture tarball and crate checksums. Reproduce
or isolate native startup failures. Confirm missing optional dependency guidance and incompatible
manifests fail clearly.

### PR 29B

[Implementation and regression case](0.2.0/pull-requests/29B.md)

After 29A. Branch suggestion — `feat/020-installed-release-b`.

Freeze a candidate after all dependency PRs. Rebuild generated contracts, public baselines, session
and provider manifests from owners. Run upgrade, rollback, integrated services and consumer suites
on the exact SHA and publish an internal evidence report.

## Acceptance and rollback

Use separate empty projects and local registries for the example commands. Prepare lockfiles before
locked runs. Compare signed-off scopes and documentation to observed rows. Reject stale or skipped
evidence. Leave merge, tags, external publication and release decisions to the owner.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
python3 scripts/tests/test_package_native_hosts.py
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
