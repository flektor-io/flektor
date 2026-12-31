# RFC 0030 — Install official connectors from crates.io and npm

Specified for **0.2.0** · [Plan](implementation-0.2.0.md) · [Decisions](0.2.0/decisions.md)

Adapted from [PR 140](https://github.com/flektor-io/flektor/pull/140) at
`e045a78864c478e277142cad453e28a304bdf540`. The [review](0.2.0/investigations/registry-140.md)
records the differences. The owner selected registry distribution with **both owner signature
and registry provenance** for official binaries. The earlier 0012 identifier belongs to release
compatibility. Keep RFC 0011 as the CLI packaging baseline.

## Problem and scope

A Rust consumer cannot currently obtain most providers as crates. JS applications have four
built-in names. The remaining connectors use separately prepared packages. Make dependency
selection visible to Cargo, npm and Bun, with deterministic offline startup. Keep current
workflow documents, operator identities, permissions, egress checks and saved state unchanged.
Preserve third-party, private and signed-index projects. No new operation, dynamic loading of
Rust libraries, automatic download during startup or installation script is part of this change.

## Artifact contract

Derive the [target matrix](0.2.0/inventories/registry-targets.md) from
[the publication catalog](../../plugins/manager/publication-catalog.json). Fail on duplicate
target keys or unexpected omissions. The snapshot yields 15 connector and 15 provider crates,
15 wrappers and 87 native packages. Keep each Cargo provider a library and a binary named by
binaryName. Publish the contract before the provider. Drivers remain opt-in. Build official
sidecars with catalog buildFeatures. Pin package versions exactly to the SDK release, including
prerelease identifiers. Record build features, SBOM, license and notices per payload. Reject a
compressed target package over 20 MiB or metadata wrapper over 256 KiB. Keep connector payloads
out of the SDK archive.

Contract crates own definitions and neutral descriptors. Provider crates own I/O, the static
package factory and capability implementation. Expose the package through the provider library
and use the same provider inside its binary. In 30B add a neutral ProviderContext to the
plugin SDK exposing only scoped settings, Host-authorized egress and a scoped secret resolver.
Adapt ConnectorProviderContext at the Rust facade. Never import Host or SDK into providers.
The factory returns Result<Arc<dyn CapabilityProvider>, OperatorError> for the existing Host
registration slot. Share the provider across invocations. Compile an external consumer with
a matching connector profile and explicit allowed origins. A linked library runs with application
privileges and never receives a verified sidecar receipt.

```toml
[dependencies]
flektor-sdk = { version = "=0.2.0", features = ["runtime"] }
flektor-connector-sql-provider = { version = "=0.2.0", features = ["sql-postgres"] }
```

```text
use flektor_connector_sql_provider::SqlProvider;
use flektor_sdk::host::HostComposition;

let composition = HostComposition::stateless()
    .install_connector(SqlProvider::package())
    .register_connector_provider(|ctx| SqlProvider::from_context(ctx.provider_context("flektor-sql")?));
```

The wrapper name is @flektor-io/connector-NAME. Its exact-version optionalDependencies include
only supported payloads named @flektor-io/connector-NAME-SUFFIX. Map darwin, win32 and linux
to os, arm64 and x64 to cpu, gnu to glibc and musl to musl on Linux. No libc selector elsewhere.
Export a static manifest as ./manifest.json. Payloads contain the sidecar and immutable signed
metadata. No lifecycle scripts. The CLI must resolve global metadata by explicit installation
root. An npm wrapper is not an adjacent executable.

## Selection and examples

Extend the TS facade with FirstPartyConnectorName generated from the 15 IDs after removing the
flektor- prefix. Retain BundledConnectorName and existing options. For external names add a
selection object with name, optional settings and source equal to registry. Bare names resolve
to built-in for the four legacy names and registry otherwise. Explicit registry selection is
required to replace a built-in. Duplicate selections are errors. A project is required for
external sidecars. Pass the prepared project through the existing bootstrap path. The following
target API adds componentProject as a convenience selector, mutually exclusive with bootstrap.

```sh
npm install --save-exact @flektor-io/sdk@0.2.0 @flektor-io/connector-sql@0.2.0
flektorctl components prepare --update
```

```ts
import { Flektor } from "@flektor-io/sdk"
const app = await Flektor.create({
  scope: { organization: "acme", project: "orders", environment: "test" },
  componentProject: process.cwd(),
  connectors: ["sql"]
})
try {
  await app.diagnostics.modules()
} finally {
  await app.close()
}
```

Use an existing project declaring SQL and its permissions. Prepare obtains explicit consent.
The example covers startup only. The SQL query fixture in 30H proves delivery.
Remote SDKs use the server's selected packages. Never upload a client binary on connect.

## Discovery, trust and offline behavior

1. An existing lock pins origin and target. For fresh preparation select the explicit project
   location first, otherwise resolve the wrapper relative to the consuming application and its
   target dependency relative to that wrapper. CLI-only roots must be explicitly configured.
   Do not resolve from the SDK, current shell PATH or unrelated global stores. Reject ambiguous
   roots, traversal, escaped links, unsupported targets and version mismatches without fallback.
2. Use the existing owner trust roots and signature verification implementation for a versioned
   detached manifest covering package identity, release, target, profile, entrypoint and its
   digest, descriptor digest, sorted features, requested permissions and dependency identities.
   Sign the canonical manifest before packaging. Store the final tarball digest and registry
   attestation outside the tarball to avoid circular hashes. Verify the downloaded archive
   against its registry integrity and the verified provenance subject. Pin the repository,
   release workflow, source revision, version and intended registry in release policy. Do not
   trust assertions made by package code. An absent or unverifiable proof fails admission.
3. At prepare, verify both proofs, match the installed files to the verified archive, validate
   descriptor, grants and platform policy, then bind consent to the entire verified identity.
   Store the verified evidence and immutable payload in the manager cache. At launch recheck
   evidence, executable, descriptor, consent, target and profile before issuing the opaque
   [receipt](../../plugins/api/src/api/neutral/credential.rs). Preserve
   [platform restrictions](../security/plugin-trust-model.md). No automatic elevation from
   isolated to trusted-native. Revalidate before restart. Lock edits cannot create trust.
4. Cargo installs compile locally. Registry provenance of source alone does not attest the
   resulting executable. Use linked Rust providers for application code. For CLI, an explicitly
   selected local build uses existing private signed admission with independent consent, or an
   exact match to a verified official payload. Otherwise refuse official admission. Never accept
   an unsigned sibling because it shares a directory. CLI installed by either tool can consume
   a verified target package through the same manager.
5. Pass scoped secret handles only. Host-mediated operations resolve them after authorization
   for package, capability, destination and scope. Never put plaintext in arguments, metadata,
   environment, locks or diagnostic details. Deny unsupported mediation. Keep address pinning
   and per-request egress authorization. Exercise a denied use across packages.
6. Offline prepare uses previously cached archives and verification material only. A cold
   offline cache fails. Every start is offline for package discovery. Distinguish this from the
   actual connector's authorized service traffic. Do not bypass current revocations or expiry
   checks. Refresh expiring evidence through explicit prepare. Keep the signed index renewed
   while supported legacy projects need it.

## Lock evolution

Keep [v1](../../contracts/1.0.0/schemas/component-lock.schema.json) byte-compatible. Add a
sibling component-lock-v2.schema.json and new Rust DTOs. Dispatch on schemaVersion before
deserialization. Keep the same top-level fields and size cap, set schemaVersion to 2.
Use a closed union per package. Legacy entries contain source=index and an unmodified v1
package under record. Registry entries contain source=npm, id, version, target, profile,
wrapper, payload, integrity, archiveSha256, entrypoint, entrypointSha256, descriptorDigest,
ownerManifestDigest, provenanceDigest, grantsDigest, consentRef, dependencies and buildFeatures.
Use existing digest formats. Store relative entrypoints only. Key by id and target, sort in
that order and reject duplicates. Preserve dependency ordering constraints. No absolute cache
paths or secrets. Local private sources stay on their current signed route.

Open v1 unchanged by default. Only explicit update migrates eligible first-party entries.
Validate all selected platforms before committing the replacement. Stage payloads first,
fsync and atomically replace the lock last. Keep the old lock and cache until explicit cleanup.
A failed update preserves the previous installation. Concurrent updates compare the starting
lock digest under the writer lock and reject stale changes. Restore the saved v1 lock before
rolling back to an old CLI. Support both channels throughout 0.2.x. Earliest removal is 0.3.0
and requires a separate decision after the last supported legacy consumer. Never delete archives.

## Stable diagnostics and release gates

Use existing outer SDK codes CAPABILITY_UNAVAILABLE for absent targets or packages and
INVALID_INPUT for invalid configuration. Keep existing manager denial codes. Expose these
stable detail reasons across CLI and SDKs in validation order: unsupported_target,
package_missing, version_mismatch, integrity_mismatch, provenance_invalid, signature_invalid,
descriptor_mismatch, consent_required, isolation_unavailable, secret_denied and lock_conflict.
Do not retry implicitly. Only an explicit new preparation may replace a previously pinned source.

Build once and rehearse with test authorities. Publish crates in dependency order, payloads
before wrappers and wrappers before advertising SDK support. Use a resumable receipt ledger
keyed by registry, package, version, target and checksum. On throttling respect retry guidance
and resume missing entries only. If a version exists with different bytes, stop. Validate live
registry constraints during release preparation. The owner controls bootstrap credentials,
trusted publisher configuration and signing. Use synthetic evidence for PRs and require real
verified evidence before production admission. Attach SBOMs and retain signed bundles in parallel.
No PR in this sequence publishes, signs with an owner key or changes registry settings.

## Implementation changes

### PR 30A

After 12B. Branch suggestion — `feat/020-registry-a`.

[Freeze package identities and target mapping](0.2.0/pull-requests/30A.md). Duplicate a package-target pair and remove one declared variant. Generator rejects both changes and reports 30 crates, 15 wrappers and 87 payloads for this baseline.

### PR 30B

After 30A,25A. Branch suggestion — `feat/020-registry-b`.

[Expose neutral provider factories and opt-in sidecars for all 15 connectors](0.2.0/pull-requests/30B.md). Build without optional drivers and request a disabled backend. No accidental driver linkage, explicit unavailability and working external consumer with each enabled backend.

### PR 30C

After 30A,24A. Branch suggestion — `feat/020-registry-c`.

[Build metadata wrappers, platform packages, SBOMs and size reports](0.2.0/pull-requests/30C.md). Remove an optional package and substitute the wrong libc. Resolver detects the missing or mismatched target before loading.

### PR 30D

After 30B,30C,18C. Branch suggestion — `feat/020-registry-d`.

[Verify the owner manifest and registry provenance before issuing any receipt](0.2.0/pull-requests/30D.md). Independently alter descriptor, signer, origin and grants. Each mutation denies admission before spawn and no secret is resolved.

### PR 30E

After 30D. Branch suggestion — `feat/020-registry-e`.

[Add lock v2, explicit migration and atomic offline preparation](0.2.0/pull-requests/30E.md). Interrupt update before replacement and race another writer. Original lock starts offline, stale writer conflicts and renewed consent is scoped to the replacement.

### PR 30F

After 30E,13C,26A. Branch suggestion — `feat/020-registry-f`.

[Resolve all first-party names from the consuming project in Node and Bun](0.2.0/pull-requests/30F.md). Use a monorepo with conflicting SDK-local package and no optional target. Application pin wins, absent payload fails closed and built-ins need no extra dependency.

### PR 30G

After 30E,24C. Branch suggestion — `feat/020-registry-g`.

[Integrate CLI and server preparation with scoped sidecar secret mediation](0.2.0/pull-requests/30G.md). Select an unsigned local build and attempt cross-package secret access. Both denied before use, existing private signed route and offline CLI still work.

### PR 30H

After 30F,30G,25D,27B. Branch suggestion — `feat/020-registry-h`.

[Run cross-language provider and sidecar conformance for every supported target](0.2.0/pull-requests/30H.md). Deny an origin, omit a permission and request unavailable isolation. No outbound effect or downgrade, every supported positive case has destination evidence.

### PR 30I

After 30H. Branch suggestion — `feat/020-registry-i`.

[Rehearse dual-channel release, receipt resumption and downgrade](0.2.0/pull-requests/30I.md). Simulate throttle, conflicting registry bytes and a missing wrapper. Resume only missing entries, reject mismatches and recover old lock without network.

## Acceptance and rollback

Run the [shared cases](0.2.0/test-matrices/acceptance.md). Test every supported target,
the three unsupported pairs and a deliberate proof failure per verification stage.
Keep rollout disabled until both old and new consumers pass on packaged artifacts. On failure
stop advertising the new route, restore the previous lock and retain verified caches and receipts.

## HTTP provider regression

Repeat [the activation cases](../../apps/playground/tests/connector_activation.rs)
with the signed bundle and installed registry package. Register a custom provider without
a connector profile and count one invocation. Remove it and exercise the package sidecar
against a local fixture. Deny egress and require zero requests on either path. A secret
handle requires an application provider. Reject its absence without exposing the handle.
Preserve the CapabilityProvider error variants. Test a missing S3 provider separately.
Package provenance never grants network access.
