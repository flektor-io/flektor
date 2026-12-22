# RFC RELEASE-01 · Distinguish product versions, compatibility and availability

**Proposed · P0 · Release inventory and SDK owners**

## Context and problem

The workspace and [TypeScript SDK](../../sdk/typescript/packages/sdk/package.json)
declare 0.1.0. The [native inventory](../../sdk/metadata/inventory/native-host-support.json)
also identifies contract 1.0.0 and bridge ABI 2.4. [The connector catalog](../../plugins/manager/publication-catalog.json)
has its own compatibility ranges. [Version policy](../reference/versioning-policy.md)
defines support rings and independent contracts. The [first release runbook](../releasing/0.1.0-manual-runbook.md)
defers Cargo publication, while [the Rust starter](../getting-started/rust.md)
assumes a registry package. Source version alone cannot resolve availability.

## Starting point and prerequisites

**First task** — Reconcile the initial release claims.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Inventory the six Cargo owners, CLI, Host archives, npm SDK and target runtimes,
   Plugin SDK, provider index, protocols, persisted formats and ABI. Record the
   authoritative field, consumer, compatibility rule and actual evidence for each.
   Trace which version the plugin resolver uses before interpreting its engine range.
2. Define one consumer release label with independent component identities. Classify
   each artifact per target as planned, built, validated, published, deferred or
   withdrawn. Record immutable digest and evidence reference for verified states.
   Keep compatibility separate from publication and support maturity.
3. Derive a human-readable matrix and machine-readable inventory from existing inputs
   plus verified publication receipts. Avoid a second hand-maintained version list.
   Link release notes, quickstarts and support pages to the resulting view.
4. Preserve independent protocol and persisted-data gates. Document when a component
   may ship separately and how consumers select a compatible tuple.

## Acceptance criteria

Test a deferred Cargo release, partial npm publication, unsupported native target,
independent plugin update and conflicting manifest versions. Fail contradictory
claims and verify a clean consumer for each advertised path. Keep unknown external
status pending. Check generated output is deterministic from frozen inputs.

## Scope and rollback

Start with a reconciliation report. No package bumps, tag creation, compatibility
range widening or publication. Withdraw unsupported instructions rather than
manufacturing evidence. Leave historical release records immutable.

## Verification and handoff

Use isolated dry runs and repository script tests. Run contract and generated checks
when inventories change. Validate packaged consumers on claimed targets. No external
publication, live signing, tag creation or registry mutation is part of this proposal.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Initial reconciliation at `52df2b4`

The consumer release candidate is `0.1.0`. The following values identify different surfaces; none
of the source declarations establishes that an artifact has been published or validated.

| Surface | Source and identity | Availability evidence at this revision |
| --- | --- | --- |
| Six Rust owners, including Plugin SDK | [Cargo workspace version](../../Cargo.toml) and the [package ownership map](../../ARCHITECTURE.md) | `0.1.0` in source; crates.io publication is deferred by the [first-release runbook](../releasing/0.1.0-manual-runbook.md). |
| TypeScript SDK | [`@flektor-io/sdk` manifest](../../sdk/typescript/packages/sdk/package.json) | `0.1.0` candidate; publication and clean-consumer evidence are pending. |
| Native Host, CLI, and target npm runtimes | [native Host inventory](../../sdk/metadata/inventory/native-host-support.json) and [release scope](../releasing/README.md) | Six release targets are selected. Build, validation, digest, and publication receipts for each target remain pending reconciliation. Intel macOS and Windows ARM64 local Host artifacts are outside this release scope. |
| Connector packages and index | [publication catalog](../../plugins/manager/publication-catalog.json) | Source inventory declares 87 package and target variants. A catalog entry does not establish a signed artifact or public availability. |
| Wire contracts and SDK ABI | [versioned contract bundle](../../contracts/1.0.0/) and [SDK ABI](../../contracts/1.0.0/sdk-abi.json) | Contract bundle `1.0.0`; its SDK ABI envelope major is `1`. Compatibility is independently gated by the [version policy](../reference/versioning-policy.md). |
| Native bridge ABI | [native Host inventory](../../sdk/metadata/inventory/native-host-support.json) | Bridge ABI `2.4`; this is distinct from the SDK ABI envelope and package version. |
| Persisted durable control records | [durable record schema](../../engine/host-api/src/durable_types.rs) and [PostgreSQL migrations](../../hosting/src/migrations/) | The durable control record schema is `1`; database migrations and record compatibility have separate checks. No migration or restore result is implied by the version number. |

The existing `python3 scripts/internal/check_first_release_scope.py --json` command derives the
planned product and target inventory from the checked sources. At this revision it reported 193
items and an empty Cargo publication list. `python3 scripts/internal/release_version.py --check
--tag v0.1.0 --first-release` reported matching release manifests. These checks establish planned
scope and version consistency; they do not supply publication receipts or consumer validation.
The `--availability-json` mode derives per-artifact scope from the same checked inputs and explicitly
marks availability, digest, and receipt evidence as unknown. Its tests cover deferred Cargo,
excluded targets, and deterministic output. It does not yet ingest or verify publication receipts.

### Resolver discrepancy requiring a decision

The CLI's [component resolution call](../../apps/cli/src/commands/components.rs) passes its Cargo
package version as `engine_version` and `1.0.0` as `protocol_version`. The
[resolver](../../hosting/src/plugin_manager/resolver.rs) compares the supplied engine version against
both the candidate's engine and ABI ranges. The publication catalog declares `^1.0.0` for both
ranges, and [index generation](../../scripts/internal/publish_plugin_packages.py) copies those
fields. The current CLI package version is `0.1.0`, which does not satisfy `^1.0.0`. Consequently a
generated index with those catalog ranges cannot select its candidates through that CLI path. The
focused resolver test `resolver_rejects_candidate_engine_before_required_major_version` passed with
one test on Windows at this revision. It checks the range behavior with a verified fixture; the CLI
input and catalog-to-index mapping are source-traced, not a claim that a production index has been
published or tested.

Resolve which version represents the engine compatibility surface, add a regression covering the
actual CLI inputs and generated index, and review any contract impact before changing the resolver
or published ranges. The existing resolver success fixture supplies `1.0.0` explicitly and does not
cover the current CLI input. Keep component preparation pending until this discrepancy is resolved.

### Outstanding work

Reconcile per-artifact immutable digests and actual publication receipts, produce a derived inventory
and consumer view, and exercise deferred Cargo, partial npm, unsupported targets, independent plugin
updates, and conflicting versions. No external registry state was checked in this reconciliation.

### Validation and current blockage

At source revision `52df2b4`, the release-scope suite passed 10 tests, release-version tests passed
19 tests, the Host fast check passed, and the focused resolver test passed one test. The complete
script suite ran 715 tests and failed with 17 failures and 47 errors; its output included a
production-guide length regression and disk exhaustion while packaging quickstarts. The test suite
is not a passing release gate. The local C drive has insufficient free space to continue builds.
The release inventory and compatibility decision remain partial; recheck the exact candidate and
complete the required documentation, script, full, and applicable contract checks before adoption.
