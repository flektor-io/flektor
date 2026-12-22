# RFC SDK-13 · Simplify installation and SDK profile selection

**Proposed · P1 · Rust and TypeScript SDKs**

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
