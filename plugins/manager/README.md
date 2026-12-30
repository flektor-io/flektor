# Plugin manager

The `flektor-host` package owns private modules for selecting, verifying, installing, recovering,
and pinning connector packages. This directory keeps the first-party publication catalog and trust
root inputs; implementation lives in `hosting/src/plugin_manager/`.

## Responsibilities

The Host's plugin-manager module owns:

- versioned plugin indexes and engine/protocol compatibility selection;
- native-target and Wasm artifact selection;
- Ed25519 trust roots and detached signature verification;
- registry-bound signed indexes, embedded first-party roots, persisted root revocations, and an
  atomic anti-rollback trust ledger;
- dependency resolution across target-specific package variants and signed transitive dependencies;
- private content-addressed artifact/index cache, offline lock verification, bundle export, and
  lease-aware garbage collection;
- normalized permissions, permission fingerprints, and major-version consent reuse;
- install planning and explicit confirmation;
- `.tar.zst` package manifests, digest and file-set verification, staged installation, interrupted
  install recovery, installation state, and append-only transition history.

`PluginRegistryService` plans selection and consent. `PluginTrustStore` verifies exact signed bytes
and returns a `VerifiedPluginIndex`; only that value can construct a registry service presented as
verified. `ComponentResolver` resolves workflow packages and local adapter package declarations
against verified indexes and explicit targets; it applies dependency constraints and project
grants, and returns target-scoped consent requests alongside a canonical lock. Adapter roots must
have signed `adapter` package metadata and declare every authority bound by the project. The CLI
records explicit approval before writing that lock.
`ComponentCache` stores verified index and archive bytes by SHA-256,
records package identities, and holds OS file leases while bytes are consumed. Its garbage collector
retains lock-referenced and leased objects; the CLI adds durable execution pins before collecting.
`PluginInstaller::inspect_tar_zst` validates local archives without installing them,
then `install_tar_zst_with_consent` requires the exact normalized permissions hash. Signed installs
use `verify_indexed_tar_zst` and `install_verified_indexed_tar_zst_with_consent` to bind the archive
to a verified index. `PluginInstallRecovery` recovers interrupted directory staging. `PluginPins`
is an in-memory index used by the manager; the Host instead obtains active pins from its configured
`ExecutionStore` through `FlektorRuntime::uninstall_plugin_package`. TestStore and PostgreSQL implement
that query. Stores without support fail closed, and the installer reports the number of active
executions that block removal. Failures are represented by the focused `PluginError` enum.

`PluginInstaller::verified_installed_package` returns an opaque `VerifiedInstalledPlugin` after
checking the installed files and metadata. The hidden Host builder accepts this value to register
descriptors and a real package pin for planning and validation; it does not install execution
factories or activate the plugin.

The 0.1.0 release supports native sidecar package preparation through `flektorctl components prepare`
and offline SDK activation. Registry network resolution and the Wasm component runner remain outside
the first release; the signed catalog omits Wasm components and `flektor.component-runner`. The opt-in Rust SDK startup path uses
`ComponentBootstrapOptions` to re-verify locked native and Wasm packages for the selected target.
Wasm guests in this retained implementation require exactly one signed dependency on
`flektor.component-runner`; preparation installs the native runner and portable component from the
same registry and lock, including in offline mode. The manager verifies and prepares packages; it
does not start processes or publish factories.

The signed index identifies its registry, revokes compromised roots through the persisted trust
ledger, and can announce a root already embedded in the SDK for planned rotation. The store
records the signer in `VerifiedPluginIndex::signed_by()`. An installed package keeps its registry
origin; reinstalling the same package identity through another registry returns `RegistryConflict`
until the installed package directory is removed. Consent is scoped to its source registry. The
first-party public roots and root-certified CI release keys are embedded from
`trust-roots/first-party.json`; `TrustRoot::first_party_roots()` verifies each Ed25519 certificate
and applies the issuer's revocation and expiry. The release publisher accepts only a valid,
active, unexpired delegated key and rejects the repository's test-only root.

The implementation keeps `manager.rs` as a module boundary while responsibility seams live
in `manager/manifest.rs` (package/permission types and validation), `manager/installer.rs` (archive
inspection, verification, installation, and recovery), `verification.rs` (trust roots and signed
index verification), `installation.rs` (manifest file verification, staging, atomic activation,
and executable permissions), and `state.rs` (pins and detached signature decoding). These are
private implementation modules; public crate paths remain unchanged.

Network download remains outside the manager: `flektorctl components prepare` owns bounded HTTPS
transport, redirect policy, and cancellation, then supplies exact index and archive bytes for manager
verification. `components verify` reuses cached signatures and indexes without distribution network
access; the cached acceptance time preserves the offline expiry policy, while locally known root
revocations still block verification. The CLI does not expose `components gc` until a provider-neutral active-pin authority is available. `RegistryMode` records `online`,
`offline`, `private`, or `mirror` without fetching. Package manifests require source provenance.
Consent remains local to the destination user and platform and is never copied into a bundle. When
preparing an existing lock on a new machine, `--accept-grants-hash` or interactive confirmation
records the exact signed grants in that destination's consent store before the lock is accepted.
On macOS and Windows a component for the local target always needs the interactive confirmation,
because the grants hash does not cover the missing isolation of those platforms.
By default the CLI and the Host keep downloaded components in `$XDG_CACHE_HOME` or `~/.cache`, and
accepted permissions in `$XDG_STATE_HOME` or `~/.local/state`. The home directory is `HOME`, or
`USERPROFILE` on Windows.
Official publication is
`scripts/internal/publish_plugin_packages.py` and the `publish-plugins` release job; it is not an
SDK registry upload.

The publication catalog describes each first-party package's type, MIT license, provenance,
compatibility ranges, dependencies, permissions, capabilities, operators, profile, and artifact
variants. Every signed package manifest carries typed `environmentRequirements` for external
services with a minimum version, plus supported operating systems; activation rejects an unsupported
host operating system. The catalog versions match checked-in service fixtures or protocol floors.
Adapter packages carry a signed, bounded `adapterDescriptor` for their ports, Host
authority families, atomic groups, versions, capabilities, limits, and service dependencies; they
do not declare connector operators. The publisher rejects missing or extra target assets, overlapping native and portable
variants, mismatched provider metadata, unsafe URLs, and archives above the installer's 64 MiB
compressed limit. Native packages carry the provider executable, `LICENSE`, and
`THIRD-PARTY-NOTICES.txt`; each file hash is included in the package manifest. The signed index
contains the artifact SHA-256, exact executable hash, operator descriptor digest, size, and mirror
URLs. Online download and mirror selection remain the responsibility of the configured transport.
The v1 publication catalog contains 15 connector providers and 84 native package/target
variants. Shell targets Linux; Docker targets Linux and macOS; the other packages target all six
declared systems. Required Cargo features are recorded per package and applied consistently to the
provider test, build, and metadata steps. The publisher compares package IDs with the official
first-party connector inventory and fails on omissions, unexpected entries, missing target builds,
or missing archives. LLM, crypto, notify, and git are omitted. Release publication and static Pages
deployment remain fail-closed until production trust roots and the protected signing environment
are configured.

`ComponentProject` and `ComponentLock` own the version-1 project and lock contracts. Project input
is strict, normalized before hashing, and limited to an explicit file path; the parser never searches
parent directories. Lock validation checks the project digest, exact runtime identity, requested
version ranges and registries, explicit targets, dependency graph, provider authority conflicts,
grant digests, and target-scoped approval in `PluginConsentStore`. `write_atomic` writes a canonical
lock through a synced temporary file. These contracts do not fetch registry metadata or activate
packages; `ComponentResolver` and the CLI download path implement resolution and preparation, while
activation remains separate lifecycle work.

Project package `config` rejects nested keys that resemble secret material and known `secret:` or
`@secret.` references; callers put secret handles in `secretRefs`. This structural check cannot
classify arbitrary values under innocuous keys. Project values are not logged, and the lock stores
the canonical project digest instead of config values.

The version-1 project also accepts a versioned `hostProfile` and typed `adapters` declarations.
Each adapter binds one or more unique authority families and selects exactly one local package or
authenticated HTTPS endpoint. Local package versions and registries are validated; endpoint
identity, protocol and schema versions, and secret-reference authentication are required. Profile
composition rejects duplicate authority owners and missing family coverage before a project is
accepted. These declarations are included in the canonical project digest. Component resolution and
artifact preparation includes local adapter package bytes but does not launch adapter services. The
Rust managed Host can connect remote endpoint declarations after resolving their auth refs and
checking service health and the advertised descriptor before readiness. Local adapter packages
remain unlaunched until a Host service manager exists. Remote endpoint declarations do not cause
package downloads.

`ComponentBootstrapOptions` carries `project`, `componentCache`, and `offline` separately from
`HostOptions`. The loopback bridge parses the explicit project in Rust. The bootstrap surface does
not activate packages; resolution and preparation are separate manager/CLI operations. Shared JSON
schemas and fixtures live in `contracts/1.0.0/schemas/` and `contracts/1.0.0/fixtures/`.
Operational key custody, release verification, four-step rotation, emergency revocation, and
ledger recovery are described in [the plugin registry operations guide](../../docs/security/plugin-registry-operations.md).

`GetHostStatus` reports only packages the Host actually composed in-process. Native sidecar status
includes signed identity, lifecycle, verification flags, and bounded active-execution pin counts.
The manager's pins or an installed-package listing do not imply that a package is active or healthy;
Wasm package status remains outside the current status projection.

## Security and filesystem invariants

Treat index sequence and expiry, signatures, engine/protocol requirements, target lane, permission
hash, descriptor digest, artifact digest, manifest identity, and exact file inventory as one
verification chain. Never install before consent and verification complete. Local unsigned archives
remain supported only through the consent-bearing path; package identity and normalized permissions
must be shown before an explicit interactive response or exact permissions-hash acceptance.

Archive paths must remain relative safe components. Preserve compressed/unpacked byte limits,
file-count limits, declared sizes and digests, executable permissions, staging and backup recovery,
and target-specific directory separation. The default installer bounds compressed archives to
64 MiB, 256 files, and 256 MiB unpacked; changing these limits is a resource-policy decision.

Install and recovery operations are synchronous filesystem work. Do not call them directly on a
Tokio worker when they may block. Avoid loading or copying archive contents more than the verifier
requires.

## Extending and testing

Extend an existing versioned index or package schema deliberately; do not silently reinterpret a
field. Keep new validation adjacent to the type that owns the invariant, and test malformed,
rollback, mismatch, partial-install, and recovery cases as well as success.

Tests are unit tests in `hosting/src/plugin_manager/manager/tests.rs` and use local temporary
package fixtures.

```sh
cargo test -p flektor-host --features plugin-manager --lib --locked
```

## Related documentation

- [Plugin system](../README.md)
- [Plugin API](../api/README.md)
- [Plugin host](../host/README.md)
- [Compatibility](../../docs/features/24-versioning-compatibility-and-contracts.md)
- [Repository architecture](../../ARCHITECTURE.md)
