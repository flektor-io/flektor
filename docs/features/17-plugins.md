# Plugins

<a id="resumen"></a>
## Summary

The plugin system separates a neutral public contract from private invocation, host, and manager
implementations. A package declares a manifest, operators, validators, backends, and permissions; a
handler processes an `Invocation` with host services. The engine must not import concrete
connectors.

The standalone Rust contract is the `flektor-plugin-sdk` Cargo package owned by `plugins/api`.
It is packaged directly from its owner manifest. Its default feature set is empty and its normal
dependency graph contains no Core, Contracts, Runtime, Host, Wasmtime, or SQLx. Async/client/provider/server/transport helpers and JSON
Schema validation are explicit features. The Rust engine SDK reexports this same crate as
`flektor_sdk::plugins::api`; it does not embed a second contract copy. `flektor-contracts` may use
the plugin SDK's JSON Schema profile, while the plugin SDK remains independent of engine contracts.

Host object storage is a separate infrastructure boundary. The private
`flektor-infrastructure-objects-s3` package in `infrastructure/objects/s3/` owns Host-side S3 access
and PostgreSQL-backed catalogs; it does not move the S3 workflow connector or provider into the
plugin system. Its implemented contracts and service-backed evidence are recorded in [feature 15](15-persistence-and-storage.md).

<a id="contrato-público"></a>
## Public contract

`ConnectorPackageManifest` requires an ID, lowercase namespace, SemVer, API version, modes, and
state compatibility. `OperatorDescriptor` requires an uppercase/namespaced kind, positive schema
version, input/output schemas, and an explicit effect declaration (`pure`, `idempotent`,
`idempotent_by_key`, or `at_least_once`). Configuration-selected classes provide one variant for
each value of the declared enum field; the class and key boundary are part of the operator identity
digest. `ConnectorPackage::validate` checks uniqueness, namespace, effect declaration,
backend/mode, and the in-process handler. `StaticConnectorPackage` helps build a static package.

Rust authors can implement `TypedOperator` with associated input and output types, then wrap it in
`TypedHandler` to use the existing `OperatorHandler` registration path. Input decode failures keep
the `FLEKTOR.OPERATOR.INVALID_INVOCATION` code and include a structured `details.path` without
echoing the input value. An output serialization failure returns
`FLEKTOR.OPERATOR.INVALID_OUTPUT`. The opt-in `json-schema-derive` feature on either
`flektor-plugin-sdk` or `flektor-sdk` adds `OperatorDescriptor::typed::<T>(kind)`, which derives and
validates both schemas with Schemars before registration. Unsupported profile keywords return
schema diagnostics; `title` and `description` annotations are omitted from the contract schemas.
The profile also accepts the additive `x-flektor-classification` string annotation on schema nodes.
Its lowercase label is metadata for opt-in authoring guardrails and does not change schema
validation or runtime payloads.

`Invocation` carries operation/schema, execution/node/attempt, an idempotency key, input/state,
metadata, secret/resource handles, hermeticity posture, and trace context. `ConnectorServices`
mediates cancellation, deadlines, limits, secrets, resources, telemetry, artifacts, and
capabilities. Its defaults deny sensitive or unconfigured services. An unbound capability is
reported as `CAPABILITY_UNAVAILABLE`; there is no protocol alias.

The engine sets `Invocation.idempotency_key` for every node activation. It remains stable across
attempts and redeliveries, and changes across executions, runs, nodes, and repeat iterations.
Connectors document the provider field or header that consumes it; the contract does not promise
exactly-once external effects.

The TypeScript SDK exposes the plugin host surface (`defineOperator`, `validateManifest`,
`createPluginHost`, `register`, `serve`, `invoke`, `returnOutput`, and `returnError`). The
`flektor.plugin.v1` protocol covers Handshake, Describe, Execute, Health,
ResolveSecret, InvokeCapability, artifacts, and Shutdown. Remote control does not register
operators: the only supported path is a verified package; `RegisterOperator` responds with
`OPERATOR_REGISTRATION_UNAVAILABLE`. Shared fixtures live in
`contracts/1.0.0/fixtures/plugin-protocol.json` and are consumed by Rust and TypeScript. Replay
does not invoke the handler again. The SDKs make no claims about sandboxing, cgroups, or a root of
trust.

The Rust `conformance` profile also installs the first-party package
`flektor-plugin-conformance`. Its validation, execution, and lifecycle operators are invoked as
public workflow nodes (`FLEKTOR.PLUGIN:*`); the logic remains in `apps/loopback/src/conformance.rs`, and
TypeScript only builds the document and projects the response.

The TypeScript managed Host also accepts trusted in-process operators through
`defineHostOperator` and `Flektor.create({ hostOperators })`. Their descriptor is registered at Host
startup and invocation is routed over the authenticated local PortBridge. Kinds use the reserved
`APP.<area>:<operation>` namespace; `FLEKTOR.*` and `CORE.*` are rejected. This path accepts only
handlers defined in the embedding process and does not change remote `RegisterOperator` behavior.
It provides no sandbox or plugin isolation: the application owns the handler's egress, TLS, and
credentials, and the Flektor egress authorizer does not mediate its I/O. Secret handles are exposed
only through the invocation context and an application supplied resolver. Descriptor versions,
effect classes, invocation/failure counts, and latency by kind are available through the managed
session's `hostOperatorMetrics()` diagnostics surface. Handler code is not included in the pin; bump
the descriptor version when behavior changes.

<a id="hosting-package-management-y-seguridad"></a>
## Hosting, package management, and security

`flektor-plugin-runtime` selects and runs in-process, gRPC, or Wasm; `flektor-plugin-host` manages
the loopback sidecar, callbacks, lifecycle, and enforcement. Its optional `wasm` feature links
Wasmtime; `flektor-app-component-runner` is the internal dedicated sidecar package configured to
enable it. The runner and Wasm components are excluded from the first-release signed index and
return only in a later additive release. The SDK's default profile and native provider sidecars do
not link Wasmtime.
`flektor-plugin-manager`
validates Ed25519-signed indexes, consent, digests, `.tar.zst`, staging, target selection, and
transitive dependency locks. The manager does not download packages on its own or invoke operators.
It persists consent by registry, package major,
normalized permission hash, and platform, including the actor and approval time. It records verified,
installed, rejected, and quarantined transitions beside the package store. Reinstalling an existing
`package_id@version@target` with changed content fails and preserves the installed bytes; identical
content is idempotent. Production hosting requires Linux with
delegated cgroups v2 and Landlock ABI 10; development mode does not guarantee isolation.

Native sidecars use the neutral `ComponentExecutionPolicy`: `isolated` is the production default
when the supervisor setting is omitted and requires Linux cgroups v2 plus Landlock before launch;
`trusted-native` requires a manager-issued receipt for the signed package, target, executable and
artifact digests, descriptor digest, and explicit permission consent. Trusted native code runs with
the Host user's OS privileges and is not sandboxed. macOS and Windows admit only this verified
trusted-native profile and reject isolated native processes. `AllowUnverifiedInDevelopment` is a
separate explicit mode; it cannot downgrade an explicit isolated policy. Wasm remains inside the
Wasmtime limits and capability boundary. See the
[plugin trust model](../security/plugin-trust-model.md) for the platform table and protocol limits.

In the Rust SDK, enable both `plugin-host` and `plugin-manager` to pass the manager's verified
installation receipt into the supervisor; `plugin-manager` enables the private Host bridge only when
`plugin-host` is selected.

The supervisor reports `prepared`, `starting`, `healthy`, `draining`, `stopped`, and `failed`.
Startup failure and cancellation clean up all locally owned children and generation credentials.
Verified sidecars are keyed by package ID, version, artifact digest, target, and Host instance, so
two versions can run during replacement with separate credentials and directories. Remote
endpoints are not owned or terminated by the Host.

The Linux implementation lives in `plugins/api/src/sandbox_linux.rs`, a private unit absorbed by
the SDK through `plugin_sandbox_linux`; it is not an independent Cargo package. Its
`PreparedEnforcement` and `Generation` types encapsulate preparation, installation in the child
process, and cgroup cleanup. The Host uses this safe API from `supervisor.rs`. Module unit tests and
Linux enforcement cases sit beside the implementation; cgroup integration requires delegated
cgroups v2, and the combined sidecar isolation cases also require Landlock ABI 10.

Under Linux `isolated`, the Host probes and enters a fresh user and network namespace before running
the sidecar; it refuses startup when namespace creation is unavailable. The namespace has no external
interfaces, and its loopback device remains down. Both Host channels use pathname Unix sockets inside
the private launch directory.
The Host and sidecar check `SO_PEERCRED` against the socket owner's UID, while existing launch-token
authorization remains in place. Landlock grants no TCP connect or bind port in this mode, keeps
pathname sockets under the working directory, and scopes abstract Unix sockets and signals to the
sidecar's domain. Seccomp returns `EPERM` for UDP, raw, packet, netlink, other socket families,
non-Unix socket pairs, and `io_uring_setup`. Same-UID processes are not distinguished by UID checks;
the private directory and launch-token authorization remain part of the boundary. See
[security limits](23-security.md#plugin-sidecars-by-platform).

The Wasm host advances Wasmtime epochs from a dedicated 10 ms system thread, so execution deadlines
also interrupt guests that do not yield to Tokio. Fuel, epoch, stack, and memory failures retain
typed categories. `PluginPidRegistry` records sidecar PID, start time, executable, working directory,
and supervisor identity; Linux additionally arms `PR_SET_PDEATHSIG` in the authorized sandbox
owner. Sources are `hosting/src/plugin_host/wasm.rs`,
`hosting/src/plugin_host/supervisor/pid_registry.rs`, and
`plugins/api/src/sandbox_linux.rs`. The hostile guest suite is
`sh scripts/tests/test_wasm_guest_fixture.sh`; native crash recovery runs in the manually
started platform nightly workflow. The startup campaign and its current recommendations are in.

The Host stores sidecar files in a verified private root. Unix defaults to
`$TMPDIR/flektor-sidecars-<euid>` with mode `0700`; on Unix, a configured `working_directory` is the
root for per-launch directories and must be Host-owned, non-symlinked, and not group/world writable.
A configured `0755` root remains valid. On Unix, each launch directory and verified executable use
mode `0700`, and recovery records use mode `0600`. The launch credential stays in the child environment and
in-memory process generation; directory names, executable paths, and recovery records use a separate
instance ID. Other platforms reject a symlinked root but make no Unix ownership or mode claim.

The recovery sweep reads only regular, Host-owned records without group/world write permission and
caps each record at 16 KiB. Before signaling a process or removing its working directory it verifies
the recorded directory is a real, Host-owned direct child of the root, then matches PID, start time,
executable, and supervisor identity. On Linux, the start time is the kernel value in clock ticks and
the record also has the boot id, so a clock adjustment does not change the identity. Untrusted records are counted and left untouched. Stale files
from the old shared temporary-directory layout are not swept after upgrade; operators remove those
legacy `flektor-plugin-*` entries manually. During stale cleanup, zombie process entries count as
already terminated and are never signaled; their trusted working directory can still be removed.

`PackageRuntime` applies the lower of its transport limit and the descriptor's `PayloadBounds` to
inline input and serialized output. The core adapter reapplies per-invocation upload/download limits
and combines them with its global limits; download limits are checked against both the declared
size and the bytes delivered by the stream. Cancellation propagates in both directions between
`NodeContext` and `CancellationContext` for the lifetime of the invocation. For egress, the adapter
first checks `CapabilityDescriptor.egress`; older callers retain compatibility through a closed
list of known capability IDs. A custom capability that accesses the network must publish its
descriptor.

`CapabilityDescriptor.awaits_external` (`awaitsExternal` in JSON, default `false`, omitted when
false) is a separate additive declaration that a call mostly awaits an external system. It does not
change routing, retries, cancellation, or egress checks, and it is not part of the descriptor digest.
The worker releases its admission permit only while it calls a capability whose descriptor has this
name and declaration. Capabilities served by a remote provider over `flektor.capability.v1` never
release the permit, because the protobuf descriptor has no `awaitsExternal` field.
`CapabilityDescriptor` keeps `deny_unknown_fields`, so a host older than this field rejects a
descriptor that declares `awaitsExternal`; omit it when a package must load on older hosts.

`flektorctl plugin list|inspect|install|run` provides local tooling over the existing manager and
host. `list` reports verified packages as inactive because installation does not compose or start
them. `inspect` shows identity, digest,
permissions, capabilities, operators, and provenance; `install` validates the manifest and every
digest before activating atomic staging. Before installation, it shows normalized identity and
permissions and requires interactive acceptance or `--accept-permissions-hash <sha256>` with the
exact hash it prints. A generic `--yes` is not accepted. If it finds `index.json` and
`index.json.sig` alongside the package, it requires both files and `--trust-root-key <hex>`,
verifies the Ed25519 signature over the exact index bytes, checks expiration and monotonic
sequence, and matches the artifact to the signed entry. The signed index names its registry, and the
CLI keeps the accepted sequence and the consent under that name. Without sidecars, the package is allowed
only with explicit consent and is marked `local_unverified`; output distinguishes
`signed_registry` from `local_unverified`. `run` verifies the executable against the digest in its
package manifest, performs a smoke run against the existing loopback sidecar, and collects the
process. The commands do not manage plugins remotely: in a gRPC context,
they require `--root` or an explicit local package. The smoke run uses the host's development mode
and does not replace production isolation.

The Host keeps one operator registry, then applies each organization's operator allow-set during
workflow registration and again on every execution delivery. A tenant operator can read its own
allow-set; only a Host administrator can change it with an audited compare-and-set command. The
allow-set names operator kinds and may pin a package identity. Removing a kind prevents new workflow
registrations and pauses an existing execution at its next delivery with
`PINNED_DEPENDENCY_UNAVAILABLE`; it does not terminate a running attempt. Per-tenant allow-sets do
not install or activate separate packages. One verified sidecar may serve invocations for several
organizations; the Host binds each invocation's egress policy to its callbacks, while the process
and its operating-system isolation remain shared across those organizations.

`GetHostStatus` exposes each activated package's desired/applied signed identity, lifecycle,
installed/verified/active/failed flags, and active execution pin count. Its response is bounded to
256 package entries, reports truncation, and excludes secret values. The CLI renders the additive
protobuf fields through its existing JSON projection. `FlektorRuntime::uninstall_plugin_package`
queries active pins from the configured `ExecutionStore`; `VolatileExecutionStore` and PostgreSQL implement the query,
and stores without it fail closed. Active legacy pins for the same package also block removal.

<a id="identidad-procedencia-y-distribución"></a>
## Identity, provenance, and distribution

The installable identity is `package_id@version` (`flektor-http@1.0.0`). The namespace
(`flektor.http`) and operator kind (`FLEKTOR.HTTP:REQUEST`) are not aliases for that identity.
`PluginPackageManifest` requires provenance (`sourceRevision`, `repository`, `builder`); an index
requires `sourceRevision`. `VerifiedPluginIndex` is created only after validating the signature
over the exact bytes, structure, expiration, and sequence; `PluginRegistryService::from_verified_index`
requires this type. The manager remains transport-agnostic: the host or CLI supplies the index,
signature, and package bytes. `RegistryMode` records `online`, `offline`, `private`, or
`mirror` without having the manager download packages. `apps/cli/src/plugin_registry.rs` is the
first-party file transport.

Connector/plugin publishing has its own workflow:
`scripts/internal/publish_plugin_packages.py` and the `publish-plugins` job in
`.github/workflows/release.yml` (environment `plugin-registry`). It does not use crates.io, npm,
PyPI, or Maven. The publication catalog is in `plugins/manager/publication-catalog.json`; its
v1 packages cover all fifteen connector providers across 87 declared native package/target
variants: macOS arm64, four Linux GNU/musl x64/arm64 targets, and Windows x86_64. Shell targets all
four Linux variants, Docker targets macOS arm64 and all Linux variants, and the remaining connectors
target all six release targets. Catalog `buildFeatures` select the same provider backend for tests, release
binaries, and metadata capture. The publisher cross-checks package IDs against the first-party
connector inventory and fails closed on omissions or missing build artifacts.
Each sidecar exposes `--flektor-package-metadata` so CI reads its identity, permissions, operators,
capabilities, and descriptor digest from the provider owner before packaging. Signed manifests also
declare external services, evidence-backed minimum versions, and supported operating systems.
Packages include `LICENSE` and `THIRD-PARTY-NOTICES.txt`; the signed index binds the exact archive
and executable hashes, target, profile, mode, permissions, capabilities, environment requirements,
descriptor digest, sizes, compatibility, and permitted mirrors. The automated release path generates
CycloneDX SBOMs and records archive digests plus validation identity in the root-certified signed
release inventory. The manual first-release procedure generates its SBOMs and signed inventory
locally. The default official resolver first loads `index.json` and `index.json.sig` from the
latest GitHub Release, then tries the existing GitHub Pages registry path as a compatibility
mirror. Package downloads use version-specific GitHub Release asset URLs. The local manual release
procedure can build, sign, upload, download, and verify the complete asset set with GitHub CLI
without GitHub Actions. The existing automated release path continues to deploy its signed index
to Pages. In either path, the index signer must match an active release key certified by an
embedded offline Ed25519 root. The current bundle contains active primary and recovery roots and a
certified release key.

Docker, Kubernetes, and SSH use the `flektor-host/external-execution` feature, which does not
activate the embedded Core Host. Data-plane providers use `flektor-host/host-support`, whose
CDC, ETL, service-invoker, and audit support also compile without runtime, application, or
composition crates. These source boundaries are mapped in `architecture/layers.toml`.

Each signed index identifies its `registry`; the manager requires it to match the requested
registry before admitting packages. Trust is limited to active, unexpired Ed25519 roots and their
valid delegated release keys; the signer is available through `VerifiedPluginIndex::signed_by`.
The offline root signs the canonical `flektor.plugin-release-key/v1` certificate payload; the
release key signs the index in CI. An authenticated index can revoke roots
and announce a next root already distributed in the SDK bundle. Sequences and revocations are kept
in a versioned ledger that can be migrated from the previous sequence map and is written with sync
and atomic replacement. The first-party bundle is in
`hosting/trust-roots/first-party.json`; the publisher blocks releases while it contains a
`test-only` root.

The manager rejects installing the same `package_id` from another registry while the previous
installation remains. Indexes and the publication catalog reject repeated operator kinds within a
registry; packages may share a namespace when their operator kinds are distinct. Consent records the
source registry and is not reused across registries. The [registry operations guide](../security/plugin-registry-operations.md)
covers offline root custody, key certification, signature verification before upload, rotation,
emergency revocation, and ledger recovery. Evidence: `hosting/src/plugin_manager/{verification.rs,manager.rs,manager/installer.rs,manager/manifest.rs}`,
`hosting/src/plugin_manager/manager/tests.rs`, `scripts/internal/publish_plugin_packages.py`,
`scripts/tests/test_publish_plugin_packages.py`, `scripts/tests/test_package_native_hosts.py`,
`hosting/src/plugin_host/server.rs`, the first-party provider sidecar binaries,
`tests/plugin_trust.rs`, and `.github/workflows/release.yml`.

Version-1 component projects and locks are strict JSON contracts in
`contracts/1.0.0/schemas/component-project.schema.json` and
`component-lock.schema.json`. The private manager parses and normalizes `ComponentProject`, hashes
its canonical form, and validates `ComponentLock` against requested versions, registries, targets,
dependency edges, provider authorities, grant digests, and target-scoped consent read from
`PluginConsentStore`. Lock output has stable ordering and no download timestamp. These models do not
download packages or activate them. The embedded first-party bundle contains active production
roots and a delegated release key; release publication still validates the signer, tagged bundle,
and exact candidate artifacts. Project config rejects nested keys that look like secret material and known
`secret:`/`@secret.` reference forms; secret handles belong in `secretRefs`. This is a structural
guard, not a detector for arbitrary secret values placed under innocuous keys. Project content is
not logged, and lock output contains its digest rather than package config values.

The project schema also models `hostProfile` as a versioned selection and `adapters` as a typed
list. A declaration binds one or more unique authority families and must choose exactly one local
package or authenticated HTTPS endpoint. The parser checks profile coverage and includes the
normalized declarations in the project digest. Local adapter packages participate in target lock
resolution only when their signed index type is `adapter` and their signed `adapterDescriptor`
declares authorities covering the project bindings. The descriptor declares backend ports, atomic
groups, contract/schema versions, capabilities, limits, and service dependencies; it is copied into
the component lock. Artifact security capabilities remain distinct from Host authority families.
The publication catalog requires adapter packages to declare no connector operators.
Service activation and lifecycle remain separate work.

`ComponentResolver` selects compatible direct and transitive packages from verified indexes for
explicit targets, checking version constraints and project grants before returning a lock. The
engine and ABI ranges of a package are compared with the contract version, not with the package
version of the CLI or Host.
`ComponentCache` stores exact signed indexes and `.tar.zst` bytes by SHA-256 in private directories;
leases protect bytes held by a prepare operation from garbage collection. Hosts that start at the
same time can share one cache: they take turns to install packages and to record accepted index
sequences. The Rust manager API is feature-gated and hidden behind the SDK facade.
Network access belongs to the local
`flektorctl components` command: `prepare` uses HTTPS with a 30-second request timeout, a 300-second
per-index or artifact deadline, at most five redirects to approved origins, 8 MiB index and 64 MiB
archive limits, and four concurrent downloads. The command spelling is `--bundle` because global
`--output` selects the CLI response format. `verify` consumes cached signatures, indexes, artifacts,
and consent without distribution network access; it honors recorded acceptance time and all known
local or bundled root revocations. The shipped CLI supports `components prepare` and `components verify`; it does not expose garbage
collection until a provider-neutral active-pin authority is available. Evidence:
`hosting/src/plugin_manager/{cache.rs,resolver.rs}`, their adjacent tests, and
`apps/cli/src/commands/components.rs`.

The installer accepts at most 512 raw tar entries (including directories and GNU/PAX metadata),
256 regular files, 256 MiB of regular-file contents, 16 KiB in one metadata entry, and 1 MiB of
metadata in total. The full decompressed stream is capped at 270,009,344 bytes, including tar
headers, block padding, and the end marker; nonzero data after the tar terminator is rejected.
These defaults are in `contracts/1.0.0/limits.json`. The exact maximums are ceilings, not a target
for normal package size.
Consent is local to the destination user and platform; bundles do not transfer approval. Preparing
an existing lock records consent locally only after interactive confirmation or an exact
`--accept-grants-hash` match, then verifies the lock against that local store. On macOS and
Windows, which have no process isolation, approving a component for the local target always needs
the interactive confirmation.

<a id="ejemplo-manifest-y-package-estático"></a>
## Example: manifest and static package

Use the handler from [02](02-rust-fundamentals-and-public-api.md) with
`OperatorRegistration::new`, `StaticConnectorPackage::from_registrations`, and
`ConnectorPackage::validate`; the test
`neutral_package_validates_and_fingerprints_deterministically` in `neutral/tests.rs` shows the
actual calls. A fictional manifest is not reproduced here.

The full external path compiles as an integration crate in
`tests/consumer_extensibility.rs`. `external_consumer_registers_invokes_fails_and_closes_its_operator`
installs a `StaticConnectorPackage`, registers a workflow, verifies output and a typed error, and
closes the injected resource. `external_provider_uses_host_secret_deadline_and_typed_failure`
covers Host-mediated access to secrets and capabilities, the deadline, and a provider error. The
file imports `flektor_sdk` (including `flektor_sdk::plugins::api`); it does not access private Core.

Command: `cargo test -p flektor-sdk --features protocol,postgres --test consumer_extensibility
--locked`. Adapter composition and the durable test kit are described in
[Persistence](15-persistence-and-storage.md).

<a id="código-fuente-y-tests-relacionados"></a>
## Source code and related tests
