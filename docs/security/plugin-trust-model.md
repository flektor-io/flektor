# Plugin Sidecar Trust Model

This document describes the native sidecar admission policy, the boundary provided by the
sidecar-host channel, and the evidence available in the Rust workspace. Flektor does not provide
equivalent filesystem or resource isolation on every supported operating system.

## Platform admission

| Platform tier | `isolated` native sidecar | `trusted-native` sidecar | Rejection behavior |
| --- | --- | --- | --- |
| Linux `Full` | Admitted only after cgroups v2 and Landlock are prepared before spawn | Admitted with a target-matched manager receipt; runs with Host-user privileges and no OS isolation claim | Missing isolated enforcement fails closed with `CapabilityUnavailable` |
| macOS `TrustedOnly` | Rejected, including in development mode | Admitted only with a target-matched manager receipt and consent; filesystem and resource enforcement are unavailable | Untrusted packages fail with `PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED`; isolated native packages fail closed |
| Windows `TrustedOnly` | Rejected, including in development mode | Admitted only with a target-matched manager receipt and consent; filesystem and resource enforcement are unavailable | Untrusted packages fail with `PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED`; isolated native packages fail closed |

When production `PluginConfig.execution_policy` is omitted, the effective native posture is
`isolated`. `AllowUnverifiedInDevelopment` is a separate supervisor setting: it applies only when
no explicit execution policy is configured and cannot convert `isolated` into `trusted-native`.
Wasm uses the Wasmtime runner's fuel, epoch, stack, memory, and capability restrictions regardless
of native policy.

The CLI's local unverified installation route does not issue a verified installation receipt; its
smoke-run uses the explicit development mode.

## Verified and consented installation

The plugin manager creates an opaque `VerifiedPluginInstall` receipt only after checking a signed
`VerifiedPluginIndex`, the selected artifact and package contents, target, and approved permission
consent. The receipt binds the installed executable path to its SHA-256 digest, descriptor digest,
package ID, version, target triple, and artifact digest. The host consumes that receipt to create a
`PluginConfig` whose `SidecarTrust` is `VerifiedConsented`; `trusted-native` additionally requires
the explicit execution policy. Manual configurations default to `Untrusted`; serialized
configuration cannot assert verified trust in production mode.

On `TrustedOnly` platforms, a consent record contains a no-isolation disclosure for its target
platform. A persisted consent without that disclosure is not reused for a sidecar installation on
`TrustedOnly`. Permission-hash acceptance alone does not replace the interactive acknowledgement. On
macOS and Windows, `flektorctl components prepare` therefore asks for confirmation in a terminal
when the target is the local platform. Without a terminal it stops with
`COMPONENT_CONSENT_REQUIRED`. The answer is stored for later runs on that machine.

The `permissions` of a component project must cover what every selected package declares. When one is
missing, `components prepare` stops with `COMPONENT_PERMISSIONS_MISSING` and prints the exact values to
add.

Selecting a bundled connector by name grants the permissions that the connector declares. It does
not grant network access: the Host still denies every origin outside `egressOrigins`.

For first-party connectors, consent scope is declared by `consentPermissions` in
`contracts/1.0.0/first-party-connector-catalog.json` and copied into the signed publication catalog.
The promotion checker requires those documents to match. These declarations describe access the
operator is approving; `trusted-native` does not enforce the listed filesystem, environment, or
process scopes. Host-mediated egress still passes through the Host egress policy. Shell and Docker
also apply their own profile checks, with the platform limits described above.

SQL, Cache, Messaging, and Data Plane use Host-mediated egress for PostgreSQL, Redis, or Kafka.
Kubernetes receives kubeconfig material through configured secret handles rather than reading a
local kubeconfig file. SSH and Docker declare the profile-approved local paths and sockets they
use. Review the connector catalog for each package's exact consent summary.

The supervisor status includes `PlatformTier` and the lifecycle states `prepared`, `starting`,
`healthy`, `draining`, `stopped`, and `failed`. A verified and consented `trusted-native` sidecar
may become ready on `TrustedOnly`, while `PluginEnforcement` reports the filesystem and resource
controls as `Unavailable`.

`PluginInstanceIdentity` binds package ID, version, artifact digest, target triple, and Host instance.
Its opaque instance ID lets callers select a specific version when several versions of a package
run side by side. Each version has a fresh generation credential and private working directory.
Shutdown terminates only children launched by that Host; a declared remote process is outside its
ownership.

## Sidecar-host channel

The host creates a fresh `ConstantTimeToken` for each process generation. The sidecar server uses
the neutral token comparison implementation, and stopping or restarting the process revokes the
old generation's token. The token has no independent TTL; its lifetime is bounded by the supervised
process.

Sidecar gRPC servers and clients set explicit encoded and decoded message limits to
`MAX_PAYLOAD_BYTES + SIDECAR_ENVELOPE_MARGIN`. The payload ceiling is 4 MiB and the protobuf
envelope allowance is 64 KiB.

## Source and test evidence

- Admission, trust propagation, lifecycle, enforcement, generation rollback, and rejection: `hosting/src/plugin_host/supervisor.rs` and `hosting/src/plugin_host/supervisor/tests.rs`.
- Opaque verified installation receipt and identity binding: `plugins/api/src/api/neutral/credential.rs`, `hosting/src/plugin_manager/manager/installer.rs`, and `hosting/src/plugin_manager/manager.rs`.
- Consent disclosure and target-specific consent reuse: `hosting/src/plugin_manager/manager/manifest.rs` and `hosting/src/plugin_manager/manager/tests.rs`.
- Linux cgroup and Landlock enforcement cases: `plugins/api/src/sandbox_linux.rs`; cgroup integration needs a delegated v2 subtree, and combined sidecar isolation needs Landlock ABI 10.
- Constant-time channel credentials and message limits: `hosting/src/plugin_host/server.rs`, `host.rs`, `host_client.rs`, `protocol.rs`, and `tonic_transport.rs`.
- Native policy test job: `.github/workflows/platforms-nightly.yml`.

The manager registry planner accepts only a `VerifiedPluginIndex`, so an untrusted index cannot
reach its `plan_install` API. The separate CLI local-archive route uses `PluginInstallAdmission`
and rejects an unverified native package on `TrustedOnly`; Linux development installation does not
create a receipt, and the supervisor remains the production admission boundary.
