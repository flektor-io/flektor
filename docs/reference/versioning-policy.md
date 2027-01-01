# Versioning policy

Flektor's first public release establishes the supported API and contract baseline. Pre-release
implementation details and unpublished package shapes are not compatibility commitments. The
release contains only the supported Rust and TypeScript SDKs, Plugin SDK, and declared Host,
connector, and CLI artifacts.

The first release is `0.1.0`. It publishes the TypeScript packages to npm and the six Rust crates of
the [first-release scope](../releasing/README.md) to crates.io. The versioned contract bundle remains
`contracts/1.0.0`. During the 0.x series, compatible additions increment the minor version, compatible
fixes increment the patch version, and incompatible changes may increment the minor version. After
1.0, incompatible changes require a major version.
The Plugin SDK may be versioned independently. The contract bundle uses its own `contractVersion`
because wire and persisted contracts have separate gates.

### Exception for 0.1.3

The owner decided on 2026-12-31 that the capabilities of the [adapter RFCs](../rfc/README.md) ship in
0.1.3, a patch release. This exception applies to 0.1.3 only, and it overrides two rules of this
page: compatible additions increment the minor version, and a patch release breaks nothing.

0.1.3 changes some public Rust types in ways that can stop dependent code from compiling. A Cargo
requirement such as `0.1` or an npm range such as `^0.1.1` takes 0.1.3 automatically, so the
[0.1.3 release notes](../releasing/notes/0.1.3.md) list each break and how to adapt. The other rules
of this page still apply.

The implementation-facing contract map is in [feature 24](../features/24-versioning-compatibility-and-contracts.md).

## Compatibility promise

Each release stays compatible with the previous minor release in the way this table states. The
promise applies to the Core and Extended [support rings](#support-rings).

| Surface | What a user can rely on | What a breaking change needs |
| --- | --- | --- |
| Patch release | Nothing breaks | Not allowed, except for a security fix that states the break in its release notes |
| Data and executions in progress | A deployment upgrades from the previous minor without losing either | A minor release, a migration that reads the data of the previous minor, and a test of it |
| Public Rust and TypeScript APIs | Code keeps compiling and behaving within a minor series | A minor release, the deprecation below, and a migration note |
| Protocols | A protobuf package changes only by addition | A new package version next to the old one, which stays for at least one minor release |
| PostgreSQL schema | An earlier binary restarts after an additive schema file | A schema file that declares the [oldest version that can use it](../../hosting/postgres.md) |
| Engine semantics | An execution never continues silently under other semantics | A new `ENGINE_SEMANTICS_VERSION`, so that an operator [re-pins or migrates](../operations/engine-upgrades.md) |

Upgrades that skip a minor release are not covered: upgrade one minor release at a time. Workers move
to a new contract digest as the [worker rollout guide](../operations/worker-rollout.md) describes.

Only the latest minor release receives fixes. A patch for an earlier line starts from a branch at its
tag, and its npm packages use a distribution tag other than `latest`.

The API and protocol checks compare against a baseline. Tests that run the artifacts of the previous
release against the new one cannot exist before `0.1.0` is published. Until they are automated, the
release owner records that evidence by hand before publishing a later minor release.

While a previous release is being prepared, keep its active release manifest intact. Pin the
provisional source commit, Git tree and SHA-256 hashes of its API snapshots, feature manifests,
TypeScript package exports, versioned contracts and release inventories in
[`api/release-baselines/0.1.3.json`](../../api/release-baselines/0.1.3.json). Mark registry artifact
hashes unavailable until the release is actually published. After publication, use its immutable
tag and signed release receipt as the compatibility baseline for the next release.

While that provisional baseline is active, `./scripts/check.sh api` rejects removed Rust and
TypeScript declarations, removed Rust features, changed Rust defaults, removed npm exports, and
removed release artifacts or targets. New declarations, features, exports, artifacts and targets
are allowed. Protobuf and serialized contract changes continue through their own compatibility
checks.

## Support rings

Every release states which capabilities belong to each support ring. The checked inventory covers
connector packages, SDK capability rows, Rust features, TypeScript exports and transitional packages,
operator kinds, and versioned contract files. The generated [feature status](status.md) is the
human-readable view of the current contract inventory.

| Ring | Compatibility promise |
| --- | --- |
| Core | Follows the owning package's versioning rules and feature 24 contract compatibility. During 0.x, breaking API changes may use a minor version; after 1.0 they require a major version. |
| Extended | Compatible within a minor series, with documented limits and a migration note for minor-version changes. |
| Incubating | No compatibility promise; capabilities may change or be removed in any release. Rust features use `unstable-*` and TypeScript SDK paths use `./unstable/*`. |

Before promoting an Incubating capability, record the owner's decision with the release evidence.
Verify the real providers and their failure and cancellation paths, then confirm the user guide and
conformance coverage. Update the canonical ring inventory and release statement in the same change.
Check target and deployment availability in the capability inventory.

The authoritative package versions are listed in [RELEASE.md](../../RELEASE.md). The release
preparation and publication steps are in the [release checklist](../releasing/README.md).

## Maintenance and security support

Flektor currently has one maintainer and no second regular reviewer with merge rights or backup
release signer. This single-maintainer continuity risk is explicitly accepted for the current
release programme and should be considered by adopters. General questions have no committed
response time.

Security reports follow the response expectations and reporting routes in [SECURITY.md](../../SECURITY.md):
best effort, with no guaranteed response time and no backup responder. The route is GitHub private
vulnerability reporting when enabled, with the published security email as fallback. Before release the
maintainer must confirm mailbox monitoring. Check GitHub availability from a non-maintainer account. A login
redirect or a configured address alone cannot prove delivery. Record the date, responder and outcome
privately. Use only an authorized benign delivery test.

## Compatibility baselines

| Surface | Source of truth | Validation |
| --- | --- | --- |
| `flektor-contracts`, `flektor-plugin-sdk`, `flektor-core`, `flektor-runtime`, `flektor-host`, and `flektor-sdk` public Rust APIs | `api/public-api/` | `./scripts/check.sh api` |
| Rust API compatibility | `api/compatibility-baseline.json` (`baseline`) and `api/semver-baseline.txt` | `./scripts/check.sh semver` |
| Protobuf compatibility | `api/compatibility-baseline.json` (`protocolBaseline`) | `./scripts/check.sh proto-breaking` |
| Wire and serialized contracts | `contracts/1.0.0/` | `./scripts/check.sh contracts` |
| Core and Wasm ABI catalog | `contracts/1.0.0/sdk-abi.json` | `./scripts/check.sh contracts` |

Review changes to feature defaults, trait requirements, re-exports, stable errors, canonical hashes,
persisted state, protobuf, WIT, C ABI, generated SDK output, and contract schemas as compatibility-
sensitive. Run the gate for every affected surface. `./scripts/check.sh gates-selftest` verifies
that public Rust API changes are rejected by the API baseline.

Before the first publication, `proto-breaking` compares its three modules to the reviewed
pre-publication protocol checkpoint while Rust SemVer compares with the initial Rust API tag.
The current protocol checkpoint records the approved draft Control changes in feature 24. The Rust
SemVer comparison prints an explicit skip because there is no released API; `api` still checks the
frozen Rust snapshots. After a release is public, update both manifest references and the Rust API
reference file in a reviewed follow-up commit so both compatibility gates use that release's
immutable `vX.Y.Z` tag. For the first release, both baselines must become `v0.1.0` before preparing
another release. The release workflow checks that a tag matches the manifest; it never guesses a
local branch or silently substitutes another baseline.

The Rust ABI is not stable. Flektor does not hot-load Rust libraries. Binary plugins cross the
sidecar protocol; Wasm plugins cross the component protocol. Host contracts compiled into
`flektor-sdk` are composed statically.

## Deprecation and breaking changes

Prefer additive changes. Before removing a public API after publication, mark it deprecated and
document the planned removal in the generated changelog. Keep it for at least one minor release and
60 days, whichever is longer. During 0.x, remove it in a minor release. After 1.0, remove it only in a
major release.

The compatibility promise is the explicit requirement to read the persisted data of the previous
minor release. Do not add readers or legacy aliases beyond it. A breaking format change needs a
focused migration and a test that proves that an unsupported format fails clearly. Runtime migration features, where provided,
are separate product behavior and do not imply general compatibility with pre-release APIs.

## Changelog and commits

`CHANGELOG.md` is generated from Conventional Commits and verified against release tags. A first
section without a tag is the candidate of the next release. Write the summary for users in
`docs/releasing/notes/X.Y.Z.md`; the generator puts it before the list of commits. The commit that
writes the section cannot list itself, so describe its change in that summary. Do not edit the changelog by
hand or add an `Unreleased` section. Preview pending changes with
`./scripts/check.sh changelog --unreleased`; generate a release section with
`./scripts/check.sh changelog --release X.Y.Z`. The checker validates the generated sections
against commit history.

Use commit types `feat`, `fix`, `perf`, `refactor`, `docs`, `build`, `ci`, `test`, and `chore`. Keep
the subject at or below 72 characters, start it with a lowercase imperative, and omit the trailing
period. Mark incompatible changes with `!` or a `BREAKING CHANGE:` footer. Write commit messages in
English.
