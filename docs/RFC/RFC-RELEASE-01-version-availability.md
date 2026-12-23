# RFC RELEASE-01 · Distinguish product versions, compatibility and availability

**Implemented; publication evidence pending · P0 · Release inventory and SDK owners**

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
marks availability, digest, and receipt evidence as unknown.

### Validation and current blockage

At source revision `52df2b4`, the release-scope suite passed 10 tests, release-version tests passed
19 tests, the Host fast check passed, and the focused resolver test passed one test. The complete
script suite ran 715 tests and failed with 17 failures and 47 errors; its output included a
production-guide length regression and disk exhaustion while packaging quickstarts. The test suite
is not a passing release gate. The local C drive has insufficient free space to continue builds.
The release inventory and compatibility decision remain partial; recheck the exact candidate and
complete the required documentation, script, full, and applicable contract checks before adoption.

## Implementation (2026-12-23)

| Field | Result |
| --- | --- |
| Engine version of the resolver | The CLI passed its package version `0.1.0`, so the resolver rejected every package whose ranges are those of the publication catalog (`^1.0.0`). The engine and ABI ranges describe the contract, as every other caller, fixture, and the project field `runtime.version` already assumed. The CLI now passes the contract version. No published range changed |
| Receipts | `--availability-json` reads `docs/releasing/receipts/`, checks each claim, and fails on a contradiction. `--artifacts` compares digests with the candidate archives. The format is in the [release checklist](../releasing/README.md#publication-receipts) |
| Views | [Release availability](../reference/release-availability.md) is generated in the `references` scope from the same inputs. There is no second version list |
| Independent versions | Each row keeps the version of its own source. A connector update changes neither the candidate nor other rows |
| Rollback | Delete a wrong receipt before it is merged; afterwards add a `withdrawn` receipt |

Tests in `scripts/tests/test_first_release_scope.py` cover the deferred Cargo release, a partial npm
publication, an unsupported target, an independent plugin update, conflicting versions and digests,
a missing consumer check, any receipt order, and archive digests. The CLI test
`the_cli_resolves_packages_with_the_published_compatibility_ranges` reads the real catalog; it failed
before the change with `ComponentUnavailable`.

Pending, because it needs a real release: receipts of published artifacts and the clean consumer
checks for the twelve advertised combinations of runtime and target. Every artifact therefore shows
`planned`, `deferred`, or `excluded`.
