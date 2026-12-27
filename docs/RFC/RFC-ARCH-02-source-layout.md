# RFC ARCH-02 · Align source paths with component ownership

**Implemented as navigation; move rejected · P2 · Workspace layout and developer tooling**

## Context and problem

Flektor has both Rust domain contracts and versioned wire fixtures. The package
[engine/host-api](../../engine/host-api/Cargo.toml) is named `flektor-contracts`.
[transport](../../transport/README.md) owns private protobuf inputs while
[contracts](../../contracts/1.0.0/proto/flektor_engine_v1.proto) contains versioned
protocols. [Plugins](../../plugins/README.md) distributes SDK, test and catalog inputs
across several directories. Runtime plugin implementations live under `hosting/src`.
These distinctions are useful but cannot always be inferred from directory names.

## Starting point and prerequisites

**First task** — Inventory path consumers before moving anything.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Build a current-to-proposed path table with the canonical package, consumers and
   migration cost. Search tracked manifests, build scripts, CI filters, documentation,
   ownership rules, fixture loaders, package includes and generated inventories.
2. First fix navigation. In [the plugin guide](../features/17-plugins.md) check old
   `plugins/host/src` and `plugins/manager/src` references against
   [Host code](../../hosting/src/plugin_host/wasm.rs) and
   [manager code](../../hosting/src/plugin_manager/verification.rs).
3. Evaluate `engine/contracts` as a single pilot rename. Keep Cargo package identity,
   imports and wire paths stable. Compare the benefit against a directory README.
   Defer moving PostgreSQL, bridge or plugin owners until their own decisions settle.
4. If justified, move one owner in one atomic change. Update path-dependent checks
   and regenerate derived files from their inputs. Do not combine moves with logic edits.

## Acceptance criteria

Compare normalized Cargo graphs, package contents, public API snapshots and contract
digests before and after. Exercise clean Rust consumers and platform path handling.
Check the advisory planner still selects the owner and reverse dependencies. Require
zero stale live references to the pilot path, excluding explicit historical examples.

## Scope and rollback

A navigation-only outcome is acceptable. Revert the move with its path consumers as
one unit if packaging, history navigation or CI routing deteriorates. Avoid duplicate
source trees or compatibility symlinks.

## Verification and handoff

For Rust edits run `bash ./scripts/check.sh fast <package>` and focused owner tests
with a positive test count. Select packages from manifests. Check affected consumers
and run API, contract and generated checks when those boundaries change.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Decision (2026-12-23)

Adopted: the navigation outcome. No directory moves.

| Path today | Package | Proposed path | Consumers of the path | Decision |
| --- | --- | --- | --- | --- |
| `engine/host-api` | `flektor-contracts` | `engine/contracts` | 92 tracked files, 1,655 references: 4 manifests, 26 Python tools, 11 JSON inventories (1,330 references), 43 documents, 3 shell scripts, 1 workflow, `CODEOWNERS` | Keep. The first lines of its README already give the package name and the reason |
| `plugins/host`, `plugins/manager` | `flektor-host` | None | Protocol and guest fixtures, publication catalog | Keep. Their README files point to `hosting/src/plugin_host` and `hosting/src/plugin_manager` |
| `extensions` | None | None | One README | Keep. It now points to the Code sources |
| `transport/proto`, `contracts/1.0.0/proto` | `flektor-host` | None | Private inputs and versioned contracts | Keep. They have different owners and lifecycles |

The rename would only make one name more obvious. It would also rewrite generated inventories, path
filters, and history lookups. A reader needs one sentence, which exists.

Changes: 24 guides named removed directories such as `plugins/host/src`, `plugins/manager/src`,
`plugins/sandbox-linux`, `extensions/code`, and `infrastructure/storage/postgres`. They now name current
files. `AGENTS.md` and `extensions/README.md` give the real place of the Code sources. The report added by
[DOCS-03](RFC-DOCS-03-documentation-quality.md) finds the next stale path.

Because nothing moved, Cargo graphs, package contents, API snapshots, and contract digests are the same.
Reopen this decision if the package changes its owner or its name.
