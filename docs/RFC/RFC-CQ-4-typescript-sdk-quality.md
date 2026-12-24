# RFC CQ-4: TypeScript SDK quality

**Current audit, 2026-12-22:** At `11fbb1b`, the worker frame encoder and shared queue remain in the
client package, and the workspace check still includes declaration, package, architecture, unused
code, and engine-backed conformance gates. `node scripts/check-sdk-facade-exports.mjs` passed for
all three curated facades. The workspace TypeScript dependency is absent and local C storage is
almost full, so no workspace install, build, packaged Host, or engine-backed conformance was run
for this audit. Complete those gates against the final candidate before closing this RFC; the
historical results below belong to their recorded revisions.

**Current audit, 2026-12-23:** Implemented. WP1 through WP6 are complete and the final gates ran on
Linux with the locked npm packages and Binaryen 133, both downloaded with owner approval. See
[Final validation](#final-validation).

**Status:** implemented. WP1 now uses generated protobuf message-init types through the RPC input
boundary; the client typecheck and focused worker suites pass. The engine-backed conformance suite
must be rerun after packaging artifacts for the final source commit. WP2 checks the curated SDK
re-export lists against their source barrels; WP3 has one generated `limits.ts` owner. WP4 shares Wasm port-call,
state-store, plugin-host lifecycle, and workflow builder helpers. WP5 re-enables Biome's
`noStaticOnlyClass`; utility classes use module functions while NestJS keeps its decorated module
constructor. WP6 enables unused-code checks and removes unused source and package dependencies.
The Windows Wasm toolchain and package gates now pass: generated SDK and kernel modules contain no
builder paths, the direct SDK package typecheck passes, and the packaged Wasm checks pass. The
Windows native Host package was built and its recorded artifacts pass package verification.
Reusing `WorkerFrameQueue` also brings `packages/client/src/graph-worker.ts` under the file-size
limit. `check:unused`, `check:architecture`, `check:packages`, `check:no-comments`, and
`format:check` pass. The full workspace typecheck invocation reached native ZIP staging but could
not write through the `target` junction to D: without elevation; the direct SDK typecheck and
elevated native packaging check pass.

**Owners:** `sdk/typescript/packages/*`, `sdk/typescript/scripts/`, `sdk/typescript/tsconfig.base.json`,
`sdk/typescript/biome.json`, and `scripts/internal/generate_contract_bundle.py` (the `limits.ts`
generator).

**Code baseline:** commit `9986c0e62` on `dev`.

**Evidence:** [Code quality, memory ownership, and simplification analysis](../analysis/code-quality-memory-and-simplification.md),
section "TypeScript SDK".

**Related:** [RFC SDK-12](RFC-SDK-12-typescript-package-footprint.md) (package footprint and bundle
graph), [CQ-2](RFC-CQ-2-rust-behavior-ownership.md) (the same behavior-ownership goal on the Rust
side).

## How to use this RFC

Read [AGENTS.md](../../AGENTS.md), the [SDK README](../../sdk/typescript/README.md), and the
source-to-output map in [scripts/README.md](../../scripts/README.md). Generated files are never
edited by hand. Run `git status --short` and preserve other authors' changes. One WP per commit;
`bun run check` from `sdk/typescript` must pass after each.

## Summary

The SDK is already strict: `strict`, `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`, Biome
`recommended`, and zero `any`. The remaining issues are unchecked casts on a wire protocol,
hand-copied re-export lists and helpers, one triplicated generated file, and no detection of unused
exports.

| WP | Change | Effect |
| --- | --- | --- |
| WP1 | Typed worker frames instead of `as unknown as JsonObject` | implemented; generated message-init types reach the RPC input boundary |
| WP2 | Re-export with `export * from` / `export type * from` instead of copied lists | facade lists stop drifting |
| WP3 | Generate `limits.ts` once, in `contracts` | implemented; one source of truth |
| WP4 | Merge duplicated helpers | ~300 lines fewer |
| WP5 | Class and function placement rules | consistent structure without bundle growth |
| WP6 | Unused-code detection (`knip`, `noUnusedLocals`) | unused exports, files, and dependencies surface locally |

## Design

### WP1: typed worker frames

`packages/client/src/worker.ts` builds worker protocol frames as object literals and casts each
one with `as unknown as JsonObject` (lines 141–169 and nearby). The client already depends on
`@bufbuild/protobuf` and uses `create` in `admin-scope.ts`, `admin-queries.ts`, and
`blob-transfer.ts`. Build frames with `create(WorkerFrameSchema, { payload: { case: 'activation', value } })`
and serialize with `toJson(WorkerFrameSchema, frame)`. If the JSON shape intentionally differs from
the protobuf JSON mapping, define a discriminated union type for it and let the compiler check each
branch.

Gate: the client tests, `test:conformance`, and `test:conformance:code-worker` pass unchanged. The
wire JSON stays byte-identical; add a fixture comparison if none exists.

Implementation: `workerFrameWire` now returns `MessageInitShape<typeof
WorkerActivationFrameSchema>`, so the compiler checks each oneof variant against the generated
protobuf schema. `RpcInput` carries protobuf message-init objects through `FlektorEngineClient` and
`RpcTransport` to `inputMessage`, which retains the existing bytes and 64-bit conversion. The
worker encoder's ten unchecked casts are removed. Credential renewal converts its `uint64` delay
to `bigint` before the transport normalizes the request, matching the protobuf field type.

### WP2: re-export without copied lists

`packages/sdk/src/nestjs.ts` repeats the type list of `packages/nestjs/src/index.ts` (64 repeated
windows). `sdk/src/plugins.ts` and `sdk/src/runtime.ts` do the same for `plugin-api` and `contracts`.
Replace the copied lists with `export type * from '@flektor-io/nestjs'` and `export * from '…'`,
which TypeScript 5 and later support. Where the facade intentionally exposes a subset, keep an
explicit list and add a test that compares it with the source package, so the two cannot drift
silently.

Gate: `check:dts` (declaration baselines), `check:bundle-graph`, `check:sdk`, and
`check:packages`. The published declaration surface must be identical, or every difference must be
listed and approved.

Implementation: the three SDK facades expose curated subsets of their source barrels, so replacing
them with `export *` would expand the published surface. `check-sdk-facade-exports.mjs` records each
source barrel's type/value export inventory and confirms that every explicitly re-exported source
name exists. It is part of `check:sdk-facades` in the SDK check chain; source API changes require a
review of the curated lists before updating the inventory.

Validation: `node scripts/check-sdk-facade-exports.mjs`, `bun run check:sdk-facades`,
`bun run check:packages`, and `bun run check:no-comments` passed. Declaration, bundle, and SDK checks
could not run because the SDK build artifacts are absent; the build is blocked because `tsdown` is
not installed and Bun cannot create its temporary Node alias. `check:architecture` is blocked by a
missing `typescript` package, and `check:file-size` currently fails on the unrelated 304-line
`packages/client/src/graph-worker.ts`.

### WP3: one `limits.ts`

`scripts/internal/generate_contract_bundle.py` writes `limits.ts` into `contracts`, `plugin-host`, and
`sdk` from `contracts/1.0.0/limits.json` (70 repeated windows). Generate it once in `@flektor-io/contracts`
and import the constants from there in `plugin-host` and `sdk`, provided the package dependency
graph allows it (`check:architecture` and `check:bundle-graph`). If a package must stay independent
of `contracts`, keep its copy and record the reason in the generator. Update the generator, its
test (`scripts/tests/test_contract_bundle.py`), the generated manifest, and the `biome.json`
exclusions together.

Implementation: the generator now writes only `packages/contracts/src/limits.ts`, removes its two
obsolete duplicate outputs, and reports either duplicate as stale in check mode. The plugin host and
SDK import constants from `@flektor-io/contracts`; generated manifest metadata and Biome exclusions
were refreshed. The focused contract-bundle suite and generator check pass. SDK typecheck, package
architecture, and bundle graph checks remain blocked because Bun cannot access a temporary directory
in this environment (`EBADF`), and the workspace dependencies are absent.

### WP4: duplicated helpers

| Files | Change |
| --- | --- |
| `core/src/public-workflow.ts` and `core/src/workflow.ts` | Derive the public builder from the internal one, or share one implementation module |
| `runtime/src/memory-state.ts` and `runtime/src/state.ts` | Shared base class for the state store |
| `plugin-host/src/json-server.ts` and `plugin-host/src/server.ts` | Shared request-handling base |
| `wasm/src/code-port-streams.ts` and `wasm/src/code-ports.ts` | Shared port adapter |

Each change keeps exported names and types. `check:dts` confirms it.

### WP5: class and function placement

Bundlers cannot drop unused methods of a class, but can drop unused exported functions. The
published packages therefore follow these rules:

- **Classes** for objects with state or a lifecycle: clients, workers, registries, servers,
  connections, test sessions, and state stores. Their behavior is methods.
- **Functions**, grouped in a module named after the type they act on, for stateless utilities
  (encoding, validation helpers, pure transforms).
- **No static-only classes** in published packages. Enable Biome's `noStaticOnlyClass` again and
  convert existing static-only classes into module functions.
- **Private helpers** that read or write one class's state become private methods (`#method`) of
  that class.

Gate: `check:bundle-graph` and the SDK-12 size budget must not grow.

### WP6: unused-code detection

- Set `noUnusedLocals` and `noUnusedParameters` in `tsconfig.base.json`. Use a leading `_` for
  intentionally unused parameters in callbacks.
- Add `knip` as a dev dependency and a `check:unused` script configured for the Bun workspace,
  generated files, and package entry points (including subpath exports such as
  `@flektor-io/runtime/bridge`). Add it to the local `check` chain, not as a new CI job.
- Fix or explicitly ignore each finding, with a reason for every ignore entry.

## Compatibility

The published declaration surface (`api/typescript` baselines, checked by `check:dts`) must not
change except where a WP lists an approved difference. Wire JSON produced by the worker client must
stay byte-identical (WP1).

## Validation

From `sdk/typescript`: `bun run check`, which includes contracts, manifest, packages, architecture,
no-comments, file size, build, typecheck, tests, conformance, bundle graph, SDK, tarball, declaration
baselines, and Wasm package checks. Also, from the repository root, `./scripts/check.sh generated` for
WP3 and `./scripts/check.sh affected --docs` when this RFC is updated.

## Owner decisions

| ID | Decision | Recommendation |
| --- | --- | --- |
| D1 | Allow `plugin-host` and `sdk` to depend on `contracts` for `limits` | Accept if `check:architecture` permits it |
| D2 | Add `knip` as a dev dependency | Accept; local check only |
| D3 | Re-enable `noStaticOnlyClass` | Accept |

## Implementation record

### WP1 — typed worker frames

Worker frames now use the generated protobuf message-init shape from the encoder through the
transport boundary. The existing Connect client test exercises the encoded worker stream, and a
focused assertion checks the credential-renewal `uint64` field. The conformance script now resolves
its shared fixture with `fileURLToPath`, which works on Windows.

Validation: client typecheck passed; `clients.test.ts` and `protocol-worker.test.ts` passed 27 tests
with 120 assertions. `test:conformance:code-worker` passed its end-to-end workflow run. The
`test:conformance` script now resolves the fixture but cannot start its local test session until
the Windows native package manifest is staged for the final source commit. Staging rejected the
prior native build record because it records the previous source SHA.

### WP4 — Wasm Code port adapter helpers

The stream and request routers now share port-call validation, record checking, and JSON response
encoding through a private `code-port-utils.ts` module. Their request envelopes and error replies
remain in their owning routers, and exported names and types are unchanged.

Validation: Bun bundled the three changed modules with the workspace package imports externalized;
`bun run check:packages`, `bun run check:no-comments`, `git diff --check`, and both direct Markdown
checks passed. `bun test ./packages/wasm/src/__tests__/code-ports.test.ts` was blocked before test
collection because the configured preload could not resolve the missing `ajv/dist/2020.js`
dependency; zero tests ran. `bun run format:check` was blocked because the Biome binary is absent.
`bun run check:file-size` still reports the unrelated `packages/client/src/graph-worker.ts` at 304
lines.

### WP4 — shared state-store helpers

The in-memory and file-backed stores now share pure helpers for state diffs, batched reads, cloning,
and key pagination. Persistence and the store classes remain in their existing owners; public
exports and method signatures are unchanged.

Validation: the focused helper suite passed 4 tests with 6 assertions, both store modules bundled
with `@flektor-io/contracts` externalized, and `bun run check:packages` plus
`bun run check:no-comments` passed. The workspace test preload cannot resolve `ajv/dist/2020.js`, so
the focused suite ran with the package preload disabled. `bun --check` passed for the helpers and
in-memory store under a temporary config that omits unavailable global types. Full package type
checking remains blocked because `@types/bun` and `@types/node` are absent; the Biome binary is also
absent, so the formatter check could not run. The direct Markdown checks and `git diff --check`
passed.

### WP4 — plugin-host HTTP lifecycle

The JSON and Connect plugin servers now share private helpers for listening, closing, and reading
their bound address. Their request handling and transport setup remain in their existing server
classes; public exports and option types are unchanged.

Validation: the focused lifecycle suite passed 1 test with 2 assertions, both server modules bundled
with imports externalized, and `bun run check:packages` plus `bun run check:no-comments` passed. The
workspace test preload cannot resolve `ajv/dist/2020.js`, so the focused suite ran with the preload
disabled. Full package type checking and Biome formatting remain blocked by missing local
dependencies.

### WP4 — core workflow builder helpers

`Workflow` and `PublicWorkflow` now share their node creation, workflow-call input, edge append, and
condition endpoint helpers. Builder classes and public signatures remain in their existing modules.

Validation: the focused helper suite passed 3 tests with 6 assertions, and Bun bundled both builders
and the test module. Package visibility, the TypeScript comment policy, direct Markdown language and
link checks, and `git diff --check` passed. Package type checking is blocked because the local `tsc`
binary and Bun/Node type packages are missing; Biome formatting is blocked because its binary is
missing.

### WP4 — worker frame queue reuse

`GraphNodeWorker` now uses the existing `WorkerFrameQueue` instead of its duplicate private queue.
The worker keeps its FIFO send behavior and closes the queue through the same session lifecycle;
removing the duplicate also brings `graph-worker.ts` under the 300-line source limit.

Validation: `bun run check:file-size` and the client typecheck passed. The client and protocol worker
focused suites passed 26 tests with 119 assertions.

### WP5 — static-only helper classes

Descriptor digest operations and the private Connect port bridge adapter now use module functions.
`DescriptorDigest.canonicalJson` and `DescriptorDigest.calculate` remain available, and digest
inputs and outputs are unchanged.
`FlektorModule` remains a decorated NestJS module constructor; its dynamic module factories are
functions in a merged namespace, preserving the `FlektorModule.forRoot(...)` call surface and the
constructor required by NestJS. Biome's `noStaticOnlyClass` override is removed so the recommended
rule applies to the workspace.

Validation: Bun bundled the changed modules. The shared descriptor digest fixture test passed. Port
bridge tests could not load because `@bufbuild/protobuf` and `@connectrpc/connect` are absent; the
remaining plugin API tests require initialized Rust Wasm utilities, unavailable without the normal
workspace preload. Full TypeScript type checking and Biome formatting remain blocked because the
local `tsc` and Biome binaries are missing.

### WP6 — unused-code detection

The TypeScript workspace now enables `noUnusedLocals` and `noUnusedParameters`, and the local check
chain runs Knip through `check:unused`. The Knip configuration covers workspace entry points and
generated files; each retained finding has a reason, including generator binaries resolved by
string path and source workspaces bundled by the public SDK facade. Removed unused source files and
package dependencies, narrowed internal exports, and retained the sidecar manifest type still used
by the plugin host.

Validation at the initial WP6 review: `bun run check:unused`, `bun run check:architecture`,
`bun run check:packages`, `bun run check:no-comments`, and `bun run format:check` passed. Typechecks
passed for runtime, client, plugin-host, plugin-api, code, and Wasm. The runtime helper test uses
explicit expected entries under `noUncheckedIndexedAccess`; its focused suite passed 4 tests with 6
assertions. Focused client, runtime, SDK, plugin-host, and contract-format suites passed. The SDK
typecheck and Wasm package gates were still blocked by missing local outputs and tools at that
point; the Windows validation follow-up below records their results. WP4 above resolves the
`graph-worker.ts` size violation noted in the initial review.

### Windows Wasm and package validation

The Windows builder's Wasm artifacts retained `.cargo` and `.rustup` source paths because the
generator passed remap arguments through `RUSTFLAGS`, whose quoted Windows paths were not treated as
individual Rust flags. Both Wasm generators now pass Windows flags through `CARGO_ENCODED_RUSTFLAGS`
and include case and separator variants of each remap prefix. The generated package scan confirms
there are no `C:/Users/dylan` or `C:\Users\dylan` strings in either Wasm module.

With verified Windows Binaryen 133 and `wasm-bindgen-cli 0.2.130`, both Wasm artifacts build and
package successfully. The authoring and kernel package checks pass 3 decision-table fixtures, 13
definition-diff fixtures, 73 shared kernel cases, 2 schema/profile gates, and an external-handler
run. The root SDK bundle and declarations build; direct SDK typecheck passes. The Windows native
Host package was compiled, its build record was verified, and packaging produced 3 logical profile
entries for the Windows target. `format:check` passes with 4 existing warnings.

### Final validation

Recorded on 2026-12-23 on Linux x86-64 (glibc) with the working tree of this commit. The local Bun is
1.4.5; the repository pins 1.5.0, so the run with the pinned version is pending in CI.

| Gate | Result |
| --- | --- |
| `typecheck` | 22 of 22 tasks passed |
| `turbo run test` | 22 of 22 tasks passed: SDK 180 tests, client 111, runtime 37, NestJS 30, authoring 25, Wasm 19, Code 12, kernel 9, plugin host 7 |
| Client tests after the last change | 112 passed |
| `host.e2e.test.ts` with the packaged native Host | 19 passed |
| `test:conformance` | Passed |
| `build`, `test:wasm:package`, `check:wasm:kernel:package` | Passed |
| `check:sdk`, `check:tarball`, `check:dts`, `check:bundle-graph`, `check:sdk-facades` | Passed |
| `check:contracts`, `check:manifest`, `check:packages`, `check:native-packages`, `check:architecture`, `check:unused`, `check:no-comments`, `check:file-size` | Passed |
| `lint`, `format:check` | Passed. The generated manifest of the staged native package was set aside; Git ignores it |

These gates found defects that the earlier partial runs could not show:

- `bun run build` used all memory while it wrote declarations. The declaration plugin lost the base
  directory of the `paths` in `tsconfig.base.json`, so it walked into wrong directories. The paths now
  start at `${configDir}`.
- Both Wasm generators read `target/` and ignored `CARGO_TARGET_DIR`.
- A local native package on Linux got a build record without the builder image digest, which the
  verifier then rejected. A local Linux build now has no record, so it runs locally and cannot be
  released.
- One end-to-end test expected a close with the shortest timeout to always finish. It may also report
  `EMBEDDED_SHUTDOWN_TIMEOUT`, and the test now accepts both.
- A native runtime test read `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` from the shell of the developer.

### macOS arm64, 2026-12-23

At `3e4e73428` with the pinned Bun 1.5.0 and a native Host packaged on the same Mac, `build`,
`typecheck` (22 tasks), `test:conformance`, and the checks in the table passed. All 22 test tasks passed
with `--concurrency=1`: 532 tests passed and 13 were skipped. Twelve of those need PostgreSQL or a service
fixture, and passed in the separate run that [OSS-04](RFC-OSS-04-bun-node.md) records.

A second pass on 2026-12-24 corrected the defects that this run found:

- **Races between parallel tasks.** The `build` scripts of the SDK and the kernel also rebuilt sibling
  packages, which cleaned their `dist` while other tests imported it. The bundles are byte for byte the
  same without those builds, so they were removed. Each package now builds before its own tests, because
  the tests of `authoring` rebuild the SDK. Two runs with the default concurrency, without a cache or any
  `dist`, passed all 26 tasks.
- **`check:dependency-ranges`.** Without a lockfile, Bun 1.5 installs each workspace package in
  isolation, so the SDK could not resolve its siblings. The check now uses the hoisted layout of the
  committed lockfile, copies the metadata to its real path, builds the packages, and uses the native
  Host. The minimum and the maximum ranges each pass 180 tests. Its workflow has the same steps but has not
  run.
- **Release validation.** `release.yml` tested the SDK before it built the packages that the tests import.
  It now builds them. That step has not run.
- **`lint` and `format:check`.** They no longer read the generated manifest of a local native package.

Not covered: other native targets.
