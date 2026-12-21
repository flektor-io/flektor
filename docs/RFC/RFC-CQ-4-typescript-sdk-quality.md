# RFC CQ-4: TypeScript SDK quality

**Status:** in progress. WP3 has one generated `limits.ts` owner; TypeScript package validation is
blocked because the local Bun install cannot access its temporary directory and dependencies are
not materialized.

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
| WP1 | Typed worker frames instead of `as unknown as JsonObject` | 77 unchecked casts in `client` removed |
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
