<a id="seguridad"></a>
# Security

<a id="resumen"></a>
## Summary

Flektor provides boundaries and validation; it does not replace host configuration or promise a
universal sandbox. The secure posture is to fail closed when a required authenticator, capability,
egress authorizer, or sidecar enforcement is missing.

Hermetic-activity enforcement does not require an HTTP client. `flektor-contracts` exposes the
egress authorization ports behind `egress-policy`, which needs only URL parsing; `flektor-runtime`
and the SDK's base profile use it. `http-egress` implies `egress-policy` and adds the bounded HTTP
client, so the SDK `protocol` feature does not enable HTTP egress
(`scripts/internal/check_sdk_product_profiles.py`).

The product bridge uses `ring` as its only compiled Rustls crypto provider. Workspace `reqwest`
disables its default TLS provider and uses `rustls-no-provider`; the bridge's `tonic/tls-ring`
feature selects `ring`. Host composition installs the provider once before exposing the Host, the
SDK session client installs it before building its HTTP clients whenever `protocol` is enabled (with
or without `egress`), and the bounded egress pool ensures it is installed before building a client. Certificate verification
settings remain unchanged. `cargo tree -p flektor-app-loopback -e features` confirms that the bridge
does not include `aws-lc-rs` or `aws-lc-sys`; the `ring` dependency is selected by reqwest, tonic,
and sqlx. The implementation is in `engine/host-api/src/tls.rs`,
`hosting/src/host/builder/materialize.rs`, and `sdk/rust/src/client/mod.rs`; the Host composition test is
`hosting/tests/rustls_provider.rs`. Other workspace profiles may still bring their own crypto
provider through optional dependencies.

<a id="perfiles-de-despliegue"></a>
## Deployment profiles

| Profile | Guarantee |
| --- | --- |
| `remote-production-engine` | Authenticated Rust engine, injected durable authorities, and remote SDKs. A non-loopback listener without an authenticator is rejected. |
| `local-single-node-development` | Stateless loopback and `AllowUnverifiedInDevelopment`. Durable execution requires the configured PostgreSQL profile. This is not HA or production isolation. |
| `native-sidecar-production` | Isolated Linux execution with delegated cgroups v2 and Landlock ABI 10. Without them, the package is unavailable; there is no silent downgrade. |
| `native-sidecar-trusted` | Linux, macOS, or Windows with a target-matched signed package receipt and explicit consent. Code runs with Host-user privileges and receives no OS sandbox claim. |
| `docker-oci-packaging` | Optional. The Docker socket is highly privileged and must be declared. |
| `external-provider-host` | Provider host through an authenticated bridge; it is not a second durable engine. |

The local SDK listener and the PortBridge are separate trust boundaries. The local engine listener
uses a bearer token and remains loopback-only. A consumer-operated PortBridge may be remote, but its
endpoint and bearer token must be protected as infrastructure credentials; engine, bridge, plugin,
provider, and secret credentials remain distinct. Rust applications can also compose durable
adapters in-process through `HostComposition::durable`. See the [native Core bridge](33-native-core-bridge.md)
for the ABI and lifecycle contract.

Managed TypeScript and Rust SDK sessions create a private session credential for the local Host,
granted `workflow_user` and `host_administrator` roles at the organization scope. `withScope` changes
the project and environment used by requests without exposing the Host credential to the embedding
application's workflow handlers.

`PortBridgeAdapterDescriptor` contains service identity and non-secret contract metadata only.
Credentials remain in the authenticated transport configuration; descriptors never carry bearer
tokens, DSNs, or resolved secret values. The multi-service Rust router checks each service's own
identity/schema/capability response before readiness and closes the client transport after Host
drain within the shutdown deadline, without terminating remote processes.

Engine, bridge, plugin, provider, and secret credentials are distinct. Reusing a token across
boundaries is rejected. The env/file secret adapters are opt-in local adapters; the host supplies
Vault/KMS.

Landlock port rules do not form a network namespace or constrain an IP destination. macOS and
Windows do not claim production sidecar isolation.

## Plugin sidecars by platform

Production configuration without an explicit `executionPolicy` selects `isolated` for native
sidecars. Linux reports `Full` and must prepare cgroups v2 and Landlock enforcement before launch;
missing enforcement fails closed. macOS and Windows report `TrustedOnly` and reject native
`isolated`. An explicit `trusted-native` profile can run on all three OS families only when the
manager receipt binds signed package identity, target, executable and artifact digests, descriptor
digest, and user consent. It runs with the Host user's privileges, so it does not claim OS
isolation. A manual supervisor configuration cannot assert verified trust.
`AllowUnverifiedInDevelopment` remains a separate explicit mode and does not override `isolated`.
A Wasm guest can run under Wasmtime inside the internal `flektor.component-runner` process. Wasm
components and the runner are excluded from the 1.0 signed index and return only through an additive
release.
The runner's native executable uses its target-bound trusted-native receipt; this does not change the
guest's Wasm sandbox or grant the guest ambient filesystem or network access. The internal runner
supports HTTP and secret callbacks; unsupported declared capabilities fail before readiness.

Linux `isolated` sidecars launch through the Host's absolute `unshare --user --map-root-user --net`
executable after a capability probe. Namespace creation failure returns `CapabilityUnavailable`;
isolated mode never falls back to TCP. The fresh namespace has no external interfaces, and its
loopback device remains down. Landlock grants no TCP connect or bind port. The Host and sidecar
communicate over pathname Unix sockets under the
private launch directory and check `SO_PEERCRED` against the socket owner's UID. Existing launch-token
authorization remains in place; UID checks do not distinguish processes running under the same UID.
Landlock scopes abstract Unix sockets and signals to the sidecar's domain, while seccomp returns
`EPERM` for UDP, raw, packet, netlink, other non-stream socket families, non-Unix socket pairs, and
`io_uring_setup`.

Trusted-native sidecars retain their configured TCP endpoint and do not receive the isolated network
namespace guarantee. macOS and Windows reject isolated native sidecars. See
[plugin hosting](17-plugins.md#hosting-package-management-and-security) for the protocol handshake and
transport behavior.

The plugin manager issues the opaque installation receipt only after validating the signed index,
artifact and executable digests, target, and approved permission consent. On `TrustedOnly`, consent
records the applicable no-isolation disclosure. Supervisor status exposes the platform tier and
the `prepared`, `starting`, `healthy`, `draining`, `stopped`, or `failed` lifecycle. An untrusted
native package is rejected during install planning and, at supervisor start, before any process
registry or working directory is created, with `PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED`. A verified install proof must include the signed operator
descriptor digest; `Describe` is canonicalized and compared with that digest before the supervisor
allows readiness. Startup cancellation rolls back the local children, credentials, and temporary
directories owned by that startup. Two verified versions use separate instance IDs, credentials,
and working directories; remote services are not terminated by local Host shutdown.

The sidecar launch credential uses the neutral `ConstantTimeToken`, remains bound to one process
generation, and is replaced when that process restarts. Sidecar gRPC servers and clients cap
encoded and decoded messages at the 4 MiB payload limit plus a 64 KiB protobuf envelope allowance.
See the [platform trust model](../security/plugin-trust-model.md) for the admission table and
source-level evidence.

Sidecar files are confined to a private, verified root. Unix defaults to
`$TMPDIR/flektor-sidecars-<euid>` with mode `0700`. On Unix, a configured `working_directory` is the
root under which the Host creates per-launch directories; it must be a real directory owned by the
Host user and must not be group/world writable. Configured `0755` roots remain compatible. Unix
launch directories and verified executable copies use mode `0700`, while recovery records use mode
`0600`.
Each directory name uses an instance ID separate from the authentication credential, which remains
only in memory and the child environment. On non-Unix targets, the Host rejects a symlinked root and
relies on the per-user temporary-directory ACL without making an ownership or mode claim.

The recovery sweep bounds each record to 16 KiB and skips symlinks, non-regular files, records not
owned by the Host user, and records writable by another user. It acts only when the recorded working
directory is a real Host-owned direct child of the verified root and the process identity still
matches. Untrusted records remain untouched and are counted. The Host does not sweep legacy
`flektor-plugin-*` directories and `.pid` files from the shared temporary root; remove those stale
entries manually after upgrading.

## Opt-in Shell Host runner

The Rust Shell runner is installed only by an explicit connector profile. The Host allowlists
absolute executable files and may pin their SHA-256 digest; the runner does not search the Host
`PATH`. Each command receives structured arguments, an empty base environment, declared variables
and resolved secret handles. Secret values do not enter argv or logs, and bounded output is
redacted. The private working directory is mode 0700 and rejects parent traversal and symlinks.

Linux execution requires delegated cgroup v2 CPU, memory, and pids controllers. Hermetic networking
uses a user and network namespace through the Host's absolute `unshare` executable and fails closed
when that namespace is unavailable. Other targets allow the runner only in Development mode, with
a warning; hermetic networking remains unavailable. The runner has no filesystem sandbox and
commands retain the Host user's filesystem permissions, so only trusted executable files belong in
the allowlist. Evidence: `connectors/shell/provider/src/{profile,runner}.rs` and
`plugins/api/src/sandbox_linux.rs`;.

<a id="controles-existentes"></a>
## Existing controls

`ControlService.GetHostStatus` uses the same authentication and scope authorization as `GetInfo`.

| Area | Mechanism |
| --- | --- |
| Listener | Non-loopback requires `EngineAuthenticator`; bearer/identity are verified before admission. The managed Host rejects non-loopback binds unless `HostOptions` explicitly enables them with a bearer; the loopback ABI remains loopback-only. |
| Authorization | `AuthorizationPort`, validated resources/permissions, and allow/deny decisions on the operations that explicitly invoke the port. Rust `RuntimeBuilder::with_authorization` installs the optional port; durable `PlanMigration` requires it and authorizes `execution.migrate.plan` against the requested product scope before reading execution state. See the [embedded Control authorization inventory](../security/control-authorization.md) for the exact operation coverage. |
| Egress | `EgressPolicy`, resolver/authorizer, origin/address; hermetic denial before capability invocation. HTTP uses `url`, GraphQL uses `endpoint`, and S3 uses `endpoint` or `https://{bucket}.s3.{region}.amazonaws.com`. The loopback SDK allows private networks only with the explicit `allowPrivateNetworks` opt-in and `egressOrigins`. The invoker passes egress-approved DNS addresses in internal metadata, and first-party clients connect through `PinnedClientPool`; a DNS hostname without pinning fails closed. IPv4-mapped and common translation/transition IPv6 ranges are denied by default. `AuthorizedUrl` diagnostics show only scheme, host, and port; paths and queries are omitted. |
| SSH/SFTP | The opt-in Rust Host provider requires both a SHA-256 fingerprint and an exact `knownHosts` key match before authentication. It rejects unknown keys, bypass/TOFU behavior, and unsafe algorithm selections. The Host profile grants exact host/port pairs and approved path roots; SSH egress policy is applied before DNS, then every resolved address is checked before connection. `RUN` shell-quotes structured `argv`; SFTP uses bounded buffers, transfer ceilings, temporary files, and atomic rename. Uncertain outcomes retain their reservation for reconciliation. |
| Secrets | Handles, `SecretProvider`/store, `SecretString`, rotation metadata, and redaction. Local resolution uses the internal `flektor-infrastructure-secrets-env` and `flektor-infrastructure-secrets-file` packages; production Vault/OpenBao resolution and storage use `flektor-infrastructure-secrets-vault`. These are opt-in SDK modules (`secret_env`, `secret_file`, `secret_vault`), and no backend is installed by default. The S3 connector passes `@secret.NAME`; the `aws-s3` provider resolves the handle after authentication. The SSH Host provider resolves each `@secret.NAME` attempt and zeroizes its temporary credential buffers. |
| Plugins | Ed25519 index bound to a registry, roots with expiration/revocation, root-certified release keys, a synced anti-rollback ledger, persisted consent by registry/platform/actor/package-major/permission hash, immutable package identity, and an append-only installation transition ledger. Archive extraction caps compressed bytes, total archive entries, file count, and unpacked bytes. The release lane builds target-specific sidecars, packages signed file inventories and licenses, attests CycloneDX SBOMs, and verifies immutable public asset bytes before signing/deploying the index. Uninstall requires an available pin-usage query and rejects active matching digests. The [registry operations guide](../security/plugin-registry-operations.md) covers offline root custody, release-key certification, rotation, and revocation; `hosting/trust-roots/first-party.json` contains active production roots and a certified release key. The Actions release requires its configured secrets and validated candidate; the connector-only manual route uses the certified offline signer without Actions and records its narrower validation evidence. |
| Sidecars | Loopback, filtered environment, limits, token callbacks; Linux production cgroups/Landlock. |
| Data | Log/API/persistence redaction, artifact scopes, and input validation. The log, API, and persistence redaction entry points apply one plan derived from the workflow definition at their call sites; it is not encryption at rest (`engine/runtime/src/policy/redaction.rs`). See the [data handling guide](../operations/data-handling.md) for storage, retention, and per-profile purge. |
| Capabilities | Requirements `flektor.<area>.<operation>.vN`, per-capability schema digests, and rejection before I/O. `flektor.capability.v1` authenticates external providers and describes catalog/health/invoke without transporting secrets; it bounds input/output before materialization. `FLEKTOR.CAPABILITY.{MISSING,UNAUTHORIZED,SCHEMA_INCOMPATIBLE,PROVIDER_FAILED}` are distinct; `FLEKTOR.EGRESS.{DENIED,UNAVAILABLE}` map to `ErrorCode` at the engine boundary. |
| Execution | CPU/memory/storage/parallelism/wall grants, command/image/policy profiles, fencing, and bounded cleanup. |
| Cryptography | Opaque handles only; the host resolves Ed25519, P-256/SHA-256, and RSA-PSS/SHA-256. |
| Messaging | Kafka, AMQP 0-9-1, and SQS Host providers; broker/endpoint egress authorization, secret handles, opaque process-local leases, and post-commit acknowledgement. |

Capability egress authorization covers workflow HTTP/GraphQL, S3 and SSH/SFTP paths that use the
Host egress policy. Separate operator-configured clients fetch OIDC JWKS, export OTLP telemetry,
access Vault/OpenBao, resolve the signed component registry in `flektorctl`, and let the optional
Console reach its configured Host. These destinations are controlled by deployment configuration;
they do not inherit a workflow's `EgressPolicy`. Their clients use bounded timeouts and disable
redirects. The shared Reqwest dependency is built without its system-proxy feature, so these
requests do not follow ambient `HTTP_PROXY`/`HTTPS_PROXY` settings. Configure explicit endpoints
and network policy for those operator-owned connections.

The local component downloader caps indexes at 8 MiB and archives at 64 MiB, limits each request to
30 seconds and each index/artifact operation to 300 seconds, allows at most five redirects, and
limits concurrent artifact fetches to four. It does not log URLs or transport credentials. The
content-addressed cache publishes only verified bytes through atomic writes; process leases prevent
active artifacts from being removed. Owner evidence: `apps/cli/src/commands/components.rs` and
`hosting/src/plugin_manager/cache.rs`.

### HTTP source ingress

The opt-in `flektor-host` HTTP ingress adapter checks an exact peer-IP allowlist and bearer credentials
before reading the request body or constructing the source delivery identity. Non-loopback listeners
cannot start without a bearer profile; TLS termination is external. Bearer values are resolved from
secret handles at adapter construction and retained for the adapter lifetime in the neutral,
redacting constant-time token type. Invalid temporary secret buffers are zeroized. Current and next
credentials use explicit validity windows; configured scope/binding boundaries must use distinct
tokens, including their rotation slots. Authentication failures and unknown routes use bounded response codes and do not include
tenant, binding, header, secret, or payload values. Logs and traces receive no request data from this
adapter. Body bytes, rate, deadline, route count, and concurrency are bounded; requests over the
concurrency limit are rejected without a waiting queue..

GitHub webhook routes use HMAC-SHA256 over the original HTTP entity bytes and constant-time digest
comparison before JSON parsing or source-binding lookup. The profile accepts its configured current
and next secret only within their explicit validity windows, with at most 24 hours of overlap; key
bytes are zeroized when the adapter is dropped. Signature failures share one redacted 401 response,
while a bounded metric may distinguish missing, malformed, mismatched, or out-of-window signatures.
Installation identity is read only from the configured JSON Pointer and accepted only when its
value is allowlisted. The adapter emits no request headers, body, or secret values to logs, traces,
status, or response bodies. A proxy must preserve the signed entity bytes..

GitHub routes also bind each event to declared payload fields and use the body digest for replay
identity by default; the replay window ends when the durable ledger expires the receipt. See
[Replay and event binding](34-http-ingress.md#replay-and-event-binding).

Bearer credentials are stored by the public neutral `flektor_sdk::plugins::api::ConstantTimeToken`
type, which redacts `Debug` output and compares equal-length byte strings with
`subtle::ConstantTimeEq`. Engine authentication, Connect JSON, embedded control, capability hosting,
and both sides of plugin sidecar authorization use this type. The directly constructed
`CapabilityGrpcService::for_listener` requires a token of at least 64 bytes for non-loopback listeners; loopback remains optional.
The former `FLEKTOR_GRAPH_NODE_DEBUG` worker-command dump has been removed, and architecture checks prevent production payload
traces from being reintroduced. Evidence: `plugins/api/src/api/neutral/credential.rs`,
`hosting/src/transport_impl/capability_service.rs`, `hosting/src/plugin_host/server.rs`,
`hosting/src/plugin_host/supervisor.rs`, SDK PortBridge tests, and `scripts/tests/test_check_architecture.py`.

## Panic containment and fallible input

Workspace Clippy enables `unwrap_used` and `expect_used` as warnings, and the strict all-targets check treats new warnings as
errors. Values derived from external input return typed errors at the owning decoder or validator. Remaining invariant-based
sites use a local `#[expect(..., reason = "...")]`; the architecture check compares those function scopes against
`scripts/internal/expect-usage-inventory.json`. Test-support modules keep module-level lint allowances only while they remain
documented and guarded by `test` or the `testing` feature.

`PanicContainmentLayer` wraps the Rust engine, control, Connect JSON, capability, and composed Host request services. A panic during
dispatch or future polling becomes a fixed HTTP 500 body or gRPC internal status; the panic payload is neither returned nor
logged. The layer records `flektor_handler_panics_total` when the `metrics` feature is enabled. The production TypeScript
PortBridge is registered by `registerPortBridgeServer` in `sdk/typescript/packages/client/src/port-bridge-server.ts`; its
adapter converts unexpected handler exceptions into a generic terminal `PORT_FAILED` response, uses Connect `INTERNAL` for
unary failures, and emits generic stream errors while preserving typed port, Connect, and cancellation errors. The original
exception detail is not returned, and the service remains available for later requests. This SDK boundary is covered by
`sdk/typescript/packages/client/src/__tests__/port-bridge-server.test.ts`. The Rust protocol module still has no production
PortBridge server; any future Rust server must use `PanicContainmentLayer`. Selected volatile stores and bounded in-memory caches recover poisoned locks where
their protected state remains coherent; this is not a blanket guarantee for every lock. Evidence: `hosting/src/transport_impl/panic_containment.rs`,
`hosting/src/transport_impl/engine_service/server.rs`, `hosting/src/transport_impl/engine_service/control.rs`,
`hosting/src/transport_impl/connect_json.rs`, `hosting/src/transport_impl/capability_service.rs`,
`sdk/rust/src/host/internal.rs`, `engine/runtime/src/local/volatile/`, `engine/runtime/src/telemetry/sampling.rs`,
`engine/host-api/src/domain/workflow/remote/durable.rs`, and `engine/runtime/src/adapters/remote/jobs_events.rs`.

## Continuous fuzzing of external-input decoders

The decoders that read bytes from untrusted peers are fuzzed with `cargo-fuzz`: workflow JSON and YAML documents, engine
worker frames and requests, Connect JSON request bodies, the JSON port bridge replies, and `tar.zst` plugin packages. A
manually started workflow runs every target, and each minimized finding becomes a regression file replayed by the
normal test suite after the decoder is fixed to return a typed error instead of panicking. Fuzz targets never open
sockets, reject oversized inputs before decoding them, and are compiled only under `cfg(fuzzing)` or in unit tests, so the
control adds nothing to production builds. See [25](25-testing-and-validation.md#fuzzing-external-decoders) for
commands and evidence; the source is `sdk/rust/src/fuzzing.rs` and `fuzz/`.
The plugin archive unpacker caps compressed input at 64 MiB, total tar entries at 512 (including directories), regular files at 256, and unpacked file contents at 256 MiB. Its initial per-file buffer reservation is capped at 64 KiB and grows only as bounded input is read. Fuzzing uses tighter limits of 1 MiB compressed input, 64 archive entries, 32 regular files, and 8 MiB unpacked data. The implementation and directory-entry regression test are in `hosting/src/plugin_manager/manager/installer.rs`.

Dependency security is checked weekly and on pull requests that change Cargo or npm manifests and lockfiles.
OSV-Scanner audits the Rust workspace and TypeScript packages, including native implementation crates such as `openssl-src` and `rdkafka-sys`. Findings at CVSS 7.0 or above block
the release unless a current exception covers the package. Tool versions, the release report, and
patch windows are described in the [security patching policy](../security/patching.md).

Local repository security checks run with `./scripts/check.sh security-static`. They scan tracked
files for secrets with redacted output, require immutable third-party action references, lint all
workflow and composite-action YAML, and run zizmor offline. The suite writes metadata-only JSON to
`target/security/` and uses exact, expiring exceptions. The optional pre-push hook checks pushed
commit ranges and action pins; it is installed with `scripts/install_security_pre_push.sh`. The
complete suite remains required before merge and release candidates.

The opt-in `./scripts/check.sh security-static --images` mode adds checksum-pinned Trivy 0.77.0
scans of every tracked maintained Dockerfile and locally built Flektor conformance and benchmark
images. It requires Docker, at least one local image in each category, and Trivy's database; missing
inputs are reported as unavailable and fail this mode. Findings are recorded as normalized metadata
only. Trivy is not used for lockfile dependency analysis, and this local mode does not run in CI.
The conformance image tag is `flektor-conformance:local`; benchmark image repository names start
with `flektor-perf`, `flektor-sdk05-perf`, or `flektor-benchmark`. Trivy reads images from the local
Docker daemon only and does not pull them from a registry. Build the conformance image from the
repository root with `docker build --file Dockerfile.conformance --tag flektor-conformance:local .`.

<a id="dns-pinning-de-egress"></a>
## Egress DNS pinning

The SQL providers authorize `postgres`, `postgresql`, and `mysql` destination origins before
resolving them; their default ports are 5432 and 3306. PostgreSQL requires `verify-full` and MySQL
requires `VERIFY_IDENTITY`. Kafka resolves and authorizes bootstrap and advertised broker addresses,
then pins librdkafka to those addresses while preserving each original hostname for TLS verification;
DNS brokers require TLS. The AMQP provider authorizes `amqp` and `amqps` origins (ports 5672 and
5671), dials an authorized address directly, and verifies TLS against the original DNS name. The
SQS provider authorizes its HTTPS endpoint and pins the reqwest client to the returned addresses.
IP-literal destinations must match an IP subject alternative name when TLS is enabled.

Local capability invocations retain the IPs validated by `PolicyEgressAuthorizer`.
`PinnedClientPool` in `engine/host-api/src/egress.rs` pins them with `resolve_to_addrs` by host, port, and
IP set. Metadata accepts up to 16 hosts and 32 addresses per host; the pool keeps at most 64 clients
with a 60-second TTL and does not hold its mutex during async operations. HTTP, OAuth, S3, and each
authorized `HttpRemoteResolver` hop use this pool. HTTP/S3 providers do not follow redirects
automatically. IP literals need no metadata; an unpinned DNS host returns
`FLEKTOR.EGRESS.PIN_MISSING`. The `flektor.egress.pinned.v1` metadata travels through the existing
context and adds no protobuf fields. An injected S3 backend must honor the `pinned_addresses` in its
request. Evidence: `engine/runtime/src/adapters/plugin/connector.rs`,
`engine/host-api/src/ports/egress.rs`, `connectors/http/provider/src/provider/tests.rs`,
`connectors/s3/provider/src/provider/mod.rs`, `hosting/src/remote_definition.rs`, and
`engine/host-api/src/egress.rs`.

## Transport threat model

The engine and capability gRPC servers use Tonic's transport without server-side TLS. A non-loopback
engine listener requires an authenticator and TLS terminated by an external component. Apply the
same transport protection to non-loopback capability listeners. The bearer authenticates a caller;
it does not encrypt workflow input, responses, headers, or metadata. If a bearer is exposed, a
captured request can be replayed until the service is restarted with a replacement token. Constant-
time comparison reduces timing leakage during verification, but does not prevent replay, endpoint
discovery, credential guessing, or denial-of-service traffic.

`ServerTransportLimits` caps gRPC message sizes, per-connection concurrency, HTTP/2 streams, and
keepalive. Worker Activation authenticates metadata before reading its hello frame and bounds that
handshake to 5 seconds with at most 128 concurrent handshakes per engine service. The standalone
Control gRPC listener is loopback-only because it has no authenticator. Connect JSON also limits request bodies to 16 MiB, applies a 30-second total body-read
timeout, and closes HTTP/1 connections that do not finish their headers within 10 seconds. These
services also close a socket whose response write or flush makes no progress for 30 seconds; the
deadline resets on write progress and does not run while an idle worker stream has no pending write.
Read limits do not place a deadline on handler execution or on long-lived worker streams. Defaults
and owning host paths are documented in [19](19-protocols-and-communication.md#server-transport-limits).
The hostile-client suite verifies oversized gRPC and JSON requests, a stalled HTTP/1 header, a slow
body, bounded same-connection stream concurrency, stalled socket-write expiry, and survival of a
worker stream beyond the read and response-write deadlines.

The runtime worker authorization audit exercises every current `start`, control, and `load` method
that calls `authorize`: 27 operation cases use a provider that permits scope A and denies scope B
with the typed `ScopeNotFound` error, and assert that denial performs no store load, commit, or queue
delivery. A source inventory assertion fails when an authorized method is added without a
corresponding case. Evidence: `engine/runtime/src/worker/loop/tests.rs`.

The Rust client bounds decoded response bodies from remote Hosts. Successful unary responses default
to 8 MiB and error bodies to 64 KiB; finite overrides are available through `HostOptions` within
1–64 MiB and 4–256 KiB respectively. The 1 MiB SSE budget applies per frame so a long stream remains
valid. The SDK redacts oversized error diagnostics and does not parse a truncated body as a
semantic envelope. Evidence: `sdk/rust/src/client/response_limits.rs` and its `response_limit_*` tests.

Use a trusted TLS boundary for each externally reachable listener. Typical topologies are:

- Remote client → TLS reverse proxy → isolated upstream connection → engine or capability service.
- Remote client → mutually authenticated service-mesh ingress/sidecar → engine or capability
  service on a protected local segment.

The engine and capability servers receive plaintext gRPC after TLS termination. Protect the
terminator-to-service hop with an isolated network or an encrypted mesh segment, and do not expose
that hop to untrusted networks. The proxy or mesh must preserve the authorization header for the
service authenticator. TLS termination and certificate lifecycle belong to that external component;
Flektor does not configure certificates or terminate TLS itself.

The Connect-JSON `/livez` and `/readyz` routes do not require bearer authentication when enabled,
so an orchestrator can probe the Host without credentials. They are enabled by default only on
loopback listeners; a non-loopback listener must opt in explicitly and still obey the Host's
authenticated non-loopback policy. Responses contain only fixed lifecycle or readiness reason
codes. They do not include resource identifiers, provider messages, request bodies, or credentials.
The Host engine `Health` RPC continues to use the authenticated engine service. Evidence:
`hosting/src/transport_impl/connect_json.rs` probe tests and
`sdk/rust/src/host/internal.rs::health_over_grpc_and_connect_json_share_redacted_readiness`.

## Bearer-token rotation

Execution, control, capability-provider, worker, sidecar, and PortBridge credentials remain
separate by boundary. A RuntimeConfig reload does not replace the embedded Host or capability
provider bearer. The `ControlService` embedded in a Host accepts one token; rotate it by replacing
the Host and draining the old instance. The capability provider fixes its token for the listener's
lifetime and also requires listener replacement. Sidecars receive a new token for each launch, and
PortBridge clients retain the token supplied when constructed. For these boundaries, deploy the
replacement endpoint with its new token, move clients and proxy or mesh forwarding, confirm traffic
uses the replacement, then drain the old endpoint and remove the old token. The Host and capability
tests are `runtime_config_reload_does_not_change_the_host_token` and
`capability_server_token_is_fixed_for_the_lifetime_of_the_listener`.

Durable promise callbacks use the authenticated `ControlService`; the application backend is
responsible for validating the third party before forwarding a callback with the Host bearer and
awakeable token. The promise token is a scoped capability, not caller authentication. Settlement
uses `workflow.control`, and lookup uses `workflow.read`. The Host redacts token parse, scope, and
expiry failures to `PROMISE_NOT_SETTLEABLE`; callback audit records contain operation and outcome
only. The current embedded listener uses one configured bearer credential, and the promise callback
rate limiter charges that credential against `promises.maxCallbackRequestsPerMinute`; its 60-second
window is local to the Host process..

`flektor-engine-host` requires separate control and engine tokens through
`FLEKTOR_CONTROL_AUTH_TOKEN` and `FLEKTOR_ENGINE_AUTH_TOKEN`; each must contain at least 64 bytes
and the values must differ. `FLEKTOR_ADMIN_AUTH_TOKEN` enables the administrative listener, which
defaults to `127.0.0.1:50052`; `FLEKTOR_ADMIN_BIND` selects another address and requires that token.
`SetAcceptedTokens`
provides independent `ADMIN` and `ENGINE` overlap windows, each with a maximum duration of 24 hours.
Both credentials are accepted through `next_not_after`; afterward only the next token works. Each
request must name `credential_scope`. Windows reset on restart. Status reports revisions and
deadlines, never token values. CLI and SDK token providers are
read on each request and stream reconnect so clients can move during overlap. The native bridge's
generated Host token remains fixed for its lifetime.

Generate new high-entropy tokens of at least 64 random bytes and keep them in the deployment's
secret manager. Do not reuse a token across execution, admin, engine, provider, worker, sidecar, or
bridge boundaries. For replacement-only credentials, route traffic to the replacement before
draining the old endpoint. For admin or engine overlap, configure the accepted window, move clients
before the deadline, and then retire the old value. Runtime configuration reload does not rotate a
credential.

## Unsafe code and trace data

Production `unsafe` code has two owners: the Core bridge at
`apps/loopback/src/ffi.rs` and Linux sidecar cgroups/Landlock enforcement at
`plugins/api/src/sandbox_linux.rs`. The sandbox implementation is a private SDK path module,
not a separately published Cargo package; `plugins/host` uses its safe API and contains no
unsafe code. The `check_unsafe_owners` architecture gate scans production code, unit tests, and
integration-test sources while ignoring comments and literals. The only source exception is the
standalone Wasm guest allocator fixture, recorded with its reason. Lifecycle integration tests use
the doc-hidden `BridgeSession` wrapper over the actual bridge exports; pointer-invalid tests remain
inside `apps/loopback/src/ffi.rs`. Its negative fixtures are in
`scripts/tests/test_check_architecture.py`. Worker-command and workflow payloads must not be emitted
in production traces. The removed debug dump and architecture guard are recorded in.

<a id="riesgos-y-límites"></a>
## Risks and limits

Landlock port rules are not a complete network namespace; macOS/Windows development does not claim
production enforcement. The configured Docker provider talks to Engine API through a Host-allowlisted
Unix socket and never mounts that socket inside the container. The grant still gives the provider
control of the daemon, so a privileged or compromised daemon can control the Host. Digest pins,
resource ceilings, a read-only root, dropped capabilities, `no-new-privileges`, and explicit mounts
are defense-in-depth; they do not isolate an untrusted image from a privileged daemon.

The configured Docker provider runs only with `networkMode: none`. It rejects `bridge` with
`EXTERNAL_CAPABILITY_UNAVAILABLE` until a trusted enforcement boundary filters destination traffic;
profile and tenant grants alone cannot limit a container because Docker does not route its traffic
through Flektor's destination filter. Docker secrets are mounted read-only as files and logs/errors
are redacted. See the [Docker connector limits](18-09-docker.md).

The configured Kubernetes provider accepts only a kubeconfig resolved through an allowed secret
handle. It rejects exec plugins, file-based credentials, proxies, redirects, and insecure TLS;
HTTPS certificates are verified against the kubeconfig CA, and DNS addresses are pinned and checked
against Host egress policy. Jobs come from a closed template with a digest-pinned image, non-root
execution, a read-only root filesystem, dropped capabilities, RuntimeDefault seccomp, and explicit
CPU/memory bounds. Namespace, service account, and pre-existing Secret names require profile
grants. Workflow Secret values are never added to the manifest or environment; when a Kubernetes
Secret is mounted, output logs are suppressed. The provider installs a destination-pinned egress
NetworkPolicy before each Job; a Kubernetes CNI must enforce NetworkPolicy for the egress boundary
to hold. If foreground cleanup cannot be confirmed, the provider reports an uncertain outcome and retains the external execution reservation. The default
capability-forwarding route remains governed by its Host capability's authorization and cleanup
policy. See the [Kubernetes connector limits](18-10-kubernetes.md).

`EnvSecretProvider` reads values and rotation state at use time. `EnvSecretHandles` accepts bounded
wildcard patterns grouped by organization, such as `env:ACME_*`; resolution receives the execution's
organization and denies missing policies or handles outside that organization's list with the
existing capability-denied error. A configured resolver also rejects unscoped reads. Custom
`SecretHandleResolver` implementations must opt into organization-aware resolution; the trait default
denies it. Managed local Rust Hosts install `*` only for their own organization to preserve the
quickstart. Host operators that serve several organizations should provide explicit lists. The code
lives in `infrastructure/secrets/env/src/` and the invocation contract in
`plugins/api/src/api/neutral/invocation.rs`.

`FileSecretProvider` opens the final file with no-follow and validates permissions on the open file
descriptor, preventing a symlink or path change between `stat` and `read` from redirecting the
secret. It reads at most 64 KiB by default (configurable up to 1 MiB) from that descriptor and reads
one extra byte to reject an oversized or concurrently growing file before UTF-8 conversion. Errors
do not include secret contents. On platforms without safe opening, the provider fails closed.
Evidence for bounded reads and symlink rejection is beside the implementation in
`hosting/src/secrets/file/mod.rs`.

## Secret rotation and pinned versions

The environment and file secret providers resolve values when an attempt opens its secret scope;
they do not cache the value between attempts. To rotate a file-backed secret, write the replacement
to a protected temporary file in the same directory, apply the provider's required file permissions,
and rename it over the configured secret path. An attempt that already received the old
`SecretString` keeps that value; the next attempt opens the replacement file. The focused atomic
replacement test is `file_secret_rotation_applies_to_next_attempt_and_not_to_inflight` in
`hosting/src/secrets/file/mod.rs`.

The private `flektor-infrastructure-secrets-vault` package resolves Vault/OpenBao KV v2 values by
`mount/path#field` for every request; it does not cache secret values. Token, AppRole, and Kubernetes
credentials are read through an injected `SecretProvider`, while only the Vault access token is kept
until its renewal deadline. Authentication failure is reported through the provider's readiness
health. `VaultSecretStore` writes beneath a scope- and idempotency-key-derived path with KV v2
compare-and-set; repeated content returns the same reference and changed content for the same key
is rejected. Requests have a 5-second default timeout, bounded response and secret sizes, and at most
two retries. Rotation reads the KV v2 `custom_metadata` pointers `flektor_current_version` and the
optional `flektor_next_version`. Both pointers must identify live, undeleted versions; the provider
returns version-pinned references in the form `vault:mount/path#field?version=N`. Resolving a pin
fetches that KV v2 version per call. The Vault policy therefore needs read access to the matching
`metadata/` and `data/` paths. Missing or invalid pointer metadata returns no rotation window. The
source and protocol/service tests live in
`infrastructure/secrets/vault/src/` and `infrastructure/secrets/vault/tests/vault_conformance.rs`;
the service test runs when `FLEKTOR_TEST_SERVICES=1` and Docker is available.

The optional `flektor-infrastructure-identity-oidc` package implements the existing
`RequestIdentityVerifier` contract. It accepts RS256, ES256, and EdDSA keys from a verified HTTPS
JWKS endpoint, with a bounded response, request timeout, TTL cache, and rate-limited unknown-key
refresh. Issuers and audience are exact allow-lists; `exp`, `nbf`, and the required `sub` are checked
before declarative mapping to `Principal`. Optional replay tracking stores only hashed `jti` values
in a bounded cache and rejects new identities rather than evicting live entries when full. Provider
errors redact tokens and claims and are covered by unit tests and local JWKS fixtures in
`infrastructure/identity/oidc/src/`.

Runtime profiles resolve `LatestAtAdmission` to an exact secret version at admission and preserve
that pin for the execution. A revoked pinned version produces `SECRET_VERSION_REVOKED` and pauses
the execution. The engine does not restart it automatically: an operator resolves the provider
state and resumes the execution, or uses `RestartAsNew` with a profile that pins an available
version. The behavior is covered by
`revoked_pinned_secret_pauses_the_execution_without_restarting_it` in
`engine/runtime/src/engine/execution/node/tests.rs`; pin validation and version selection live in
`engine/runtime/src/profile/`.

## Host and tenant control model

Control requests now carry an explicit `organization`, `project`, and `environment`. Rust and
TypeScript sessions require that scope when they are created; `with_scope`/`withScope` derive a
project and environment in the same organization. CLI contexts store the same three values, and the
CLI has no default organization. `ProductScope.organization_id` continues to scope workflow data,
runtime profiles, operational selectors, and audit queries.

Scope-bound Control credentials are configured in `HostOptions.security.credentials`. Static bearer
values use secret references; OIDC issuer/subject mappings require the configured identity verifier.
Each Control operation verifies the caller and checks its permission against the requested
organization, project, and environment through one shared authorization path. A configured
`AuthorizationPort` replaces the built-in role grants; without it, a matching grant is required and
missing grants fail closed. The managed local Host creates a credential scoped to its own session.

This supports operational multi-tenancy between tenants that trust the Host operator. It is not
isolation against mutually untrusted workflow authors sharing one process: workflow caches, Host
defaults, and process credentials remain shared. Operator allow-sets and effective egress policies
are organization-specific, while limits, retention, accepted credentials, and worker concurrency
remain Host-wide. Use separate Hosts and processes when that threat model requires isolation.
HostOptions can set organization-wide defaults for concurrent executions,
starts per minute, and concurrent activations. The audited Host Admin `SetTenantQuota` operation
sets revisioned overrides per organization. Quota state uses the configured flow-control store;
starts fail closed when limits are configured without that store. Start denials return the retryable
`TENANT_QUOTA_EXCEEDED` code, scheduled occurrences defer on quota pressure, and tenant activation
pressure requeues work. Author-declared flow control remains in effect inside these host quotas.
The store, start admission, activation gate, and deferred schedule behavior are covered by focused
tests in `engine/runtime/src/adapters/flow_control.rs`, `engine/runtime/src/adapters/flow_control/tenant.rs`,
`engine/runtime/src/engine/lifecycle/start/receipt.rs`, and
`hosting/src/embedded_host/schedules/dispatch.rs`.

The flow-control store keeps an organization's quota state as a config key, one marker per in-flight
execution, 16 usage shards chosen by execution digest, and, only while a quota needing a shared
count is in effect, one admission key. Starts and terminals of executions in different shards
therefore do not conflict, and their cost does not grow with the number of executions in flight. An
organization with a concurrent-execution, starts-per-minute, or concurrent-activation quota still
serializes admissions on its admission key, so those quotas stay exact. State written by earlier
versions as one record per organization migrates on first access; run old and new Hosts against
one state store only after draining quota-limited organizations, because an old Host cannot
release executions recorded in the new layout.

Removing the shared limits leaves an empty value in the admission key. A start that repeats an existing
execution releases only its own reservation, so it does not change the number of running executions.

`GetTenantUsage` reads an organization's execution, activation, and current quota consumption
through Host Admin. It accepts `PT1H`, `PT24H`, `P7D`, and `P30D` windows aligned to completed UTC
hours. The flow-control store keeps at most 744 hourly buckets per organization; stateless Hosts use
their in-memory state store. A `tenant_operator` can read its own organization's usage, and a Host
administrator can select any organization. These counters use no tenant metric labels.

Tenant offboarding uses an audited preview and apply flow. The preview binds organization counts and
cleanup policies to a digest. Apply pauses admission, cancels or waits for running executions,
optionally exports archives, and records a durable receipt after each cleanup stage. It removes
organization registrations, executions, schedules, quota and usage state, and secret allowlists.
Receipt reads are authorized and audited separately. Archive export fails before cleanup begins if
the Host has no archive control adapter. The operation does not resume admission after completion.

When the optional environment secret adapter is enabled, supported connector fields such as
`@secret.NAME` can send an allowlisted value to a destination permitted by Host egress policy. The
allowlist restricts which process environment values each organization can resolve; it does not
isolate tenants from process memory or from a trusted Host operator. Keep credentials for untrusted
tenants out of that process environment and isolate those tenants in separate processes and Hosts.

The scope-taking embedded Control operations use the common authorization decision:

| Surface | Verified behavior | Isolation limit |
| --- | --- | --- |
| Embedded Control | A scoped static credential or configured OIDC identity is verified. Every scope-taking operation checks its operation permission and requested scope. | This is operational separation for tenants that trust the Host operator, not process isolation. |
| Built-in grants | Static credentials and mapped OIDC identities carry role grants with exact organization and optional project/environment selectors. Wildcard organization is reserved for `host_administrator`. | A grant does not constrain Host-wide process resources or malicious workflow code. |
| Custom `AuthorizationPort` | When configured, the common Control path submits the verified principal, permission, operation, and scope to this port. | The custom port replaces built-in grants and must fail closed. |
| Optional Host Admin | A dedicated credential is verified for the `flektor.host-admin.v1` audience, then `AdminAuthorizerPort` checks the requested admin permission and selector. | Host Admin remains a separately configured plane. |

The operation-level rules in the embedded Host are:

| Operations | Authentication and authorization | When no custom `AuthorizationPort` is configured |
| --- | --- | --- |
| Host information and status | Require a verified identity and the `host.status.read` permission for the requested scope. | A matching built-in role grant is required. |
| Execution reads, visibility, replay, and readiness | Require a verified identity and `workflow.read` for the requested scope. | A matching built-in role grant is required. |
| Execution starts, registration, node tests, event publication, and restart-as-new | Require a verified identity and `workflow.start` for the requested scope. | A matching built-in role grant is required. |
| Execution controls, signals, updates, promises, pending gates, capture, and archive restore | Require a verified identity and `workflow.control` for the requested scope. | A matching built-in role grant is required. |
| Batch operation preview/read/apply/pause/resume/cancel | Require `execution.bulk` for the requested scope; startup recovery rechecks the principal. Termination also requires `execution.terminate`. | A matching built-in role grant is required. |
| Schedule reads, writes, state changes, triggers, and backfills | Require `schedule.control`; backfills also require `schedule.backfill`, scoped to the requested organization, project, and environment. | A matching built-in role grant is required. |
| Migration plan, apply, and receipt lookup | Require `execution.migrate.plan`, `execution.migrate.apply`, or `execution.migrate.read` for the requested scope. | A matching built-in role grant is required. |
| Archive query, read, and restore | Verify the identity and authorize `workflow.read` or `workflow.control` before calling the archive provider. | A matching built-in role grant is required. |
| Optional Host Admin | Uses its dedicated credential, identity verifier, and `AdminAuthorizerPort` permission/selector policy. | Host Admin is unavailable unless its own verifier and authorizer are configured. |

The source map for the common Control path is
`hosting/src/embedded_host/{scope_credentials.rs,visibility.rs,control/,batch_recovery.rs,schedules.rs,message_control/}`.

The `AdminRole` catalog also supplies the built-in scope-grant permissions for Control. Host Admin
still uses its separately configured verifier and authorizer. Runtime limits, retention, accepted
credentials, and worker concurrency remain shared. Operator activation and egress use one Host
registry and policy default with organization-specific restrictions layered over them.

The generated `AdminRole` catalog defines these fixed permission sets. Applications can map users
to these roles or provide their own `AdminAuthorizerPort` policy.

| Role | Permissions and scope |
| --- | --- |
| `workflow_user` | Workflow start, read, and control permissions in its workflow scope; no Host administration permission. |
| `tenant_operator` | Host status and usage, read its tenant's operator allow-set and egress policy, tenant admission control, workflow tag movement, version disable, and deployment read/rollout within its tenant. It cannot control the Host selector, configure quotas, or offboard an organization. |
| `migration_operator` | Read-only execution migration planning through `execution.migrate.plan`. The Host authorizer still enforces the requested scope. |
| `host_administrator` | The generated administrative permission set for Host-wide controls, deployment read/rollout, and all tenant scopes. Migration planning is assigned separately to `migration_operator`. |

The optional native Host Admin policy reads the role mapping generated from
`contracts/1.0.0/operations.json`. A custom `AdminAuthorizerPort` remains authoritative when the
application does not want the fixed mapping. Administrative audit events identify either a tenant
scope or the `global` Host scope; query filtering does not turn the shared Host into an isolation
boundary.

`SetAcceptedTokens` manages the Host's administrative or engine bearer, not per-tenant credentials.
The `host.operators.allow` and `host.egress.policy.apply` operations require Host administrator
permissions; tenant operators can only read their own settings. Plugin installation and the active
registry remain Host-managed, while the allow-set filters which registered kinds each organization
may use. Static and OIDC callers receive only the permissions in their matching grants.
A wildcard `host_administrator` grant applies to all organization scopes for the administrative
permissions in that role; workflow permissions can be granted separately with `workflow_user`.

`AdminSelector::Tenant { tenant_id }` treats `tenant_id` as `ProductScope.organization_id` for
admission pause and resume. The Host persists that operation as
`AdmissionSelector::Organization { organization_id }`; it blocks new starts across all projects and
environments in the organization, while leaving other organizations available. Existing
`AdmissionSelector::Tenant(ProductScope)` pauses retain their exact-scope behavior. Neither form
changes executions already admitted. The organization selector adds a serialized variant, so an
older runtime cannot interpret a snapshot containing that variant; before rolling back to an older
runtime, resume the organization pause. The source and scope isolation tests are
`hosting/src/admin.rs::tenant_admission_commands_target_the_organization_scope` and
`engine/runtime/src/policy/admission_gate/tests.rs::an_organization_pause_covers_its_scopes_without_blocking_another_tenant`
and `engine/runtime/src/policy/admission_gate/tests.rs::a_durable_organization_pause_restores_scope_isolation_after_restart`.

Host caches and selected policies are process-scoped. In particular,
`WorkflowCompiler::global`, `ValidatedDocumentCache::global`, redaction-plan cache capacity,
and CAS retry policy are shared by Hosts in one process. Separate Host objects therefore do not
isolate those settings. Use one process per tenant when process-wide cache and policy effects must
be isolated. Source and test evidence: `engine/runtime/src/kernel/engine.rs`,
`engine/core/src/application/plan/compiler/cache.rs`,
`engine/core/src/application/validate/validated_document/cache.rs`, and
`sdk/rust/tests/process_scope.rs` (`two_hosts_in_one_process_show_the_process_scoped_cross_effect`).

The administrative operation catalog labels each operation as local, remote, or both, and declares
stability independently of language. It includes tenant reads for operator allow-sets and egress
policies, plus Host-admin writes for those settings. The complete list is in
[`operations.json`](../../contracts/1.0.0/operations.json): status, worker listing, admission pause
and resume, drain, receipt lookup, workflow tag movement, version enable/disable/listing, tag history,
config apply/rollback, accepted-token update, session revocation, tenant egress and operator policy
reads/writes, and quota configuration.

| Operation | Nature | Stability |
| --- | --- | --- |
| `host.status` | remote | stable |
| `host.workers.list` | remote | experimental |
| `host.admission.pause` | local, remote | stable |
| `host.admission.resume` | local, remote | stable |
| `host.drain` | local, remote | stable |
| `host.admin_receipt.read` | remote | stable |
| `host.workflow.tag.move` | remote | stable |
| `host.workflow.version.disable` | remote | experimental |
| `host.deployment.read` | remote | stable |
| `host.deployment.rollout.set_policy` | remote | stable |
| `host.workflow.version.enable` | remote | experimental |
| `host.workflow.versions.read` | remote | stable |
| `host.workflow.tag_history.read` | remote | stable |
| `host.config.apply` | local, remote | experimental |
| `host.config.rollback` | local, remote | experimental |
| `host.credential.token.set_accepted` | local, remote | experimental |
| `host.credential.session.revoke` | remote | experimental |
| `host.egress.policy.apply` | local, remote | experimental |
| `host.egress.policy.read` | local, remote | experimental |
| `host.operators.allow_set.read` | local, remote | experimental |
| `host.operators.allow` | local, remote | experimental |
| `host.ingress.quarantine.reprocess` | remote | experimental |
| `host.deployment.build.set_state` | remote | experimental |
| `host.schedule.backfill` | remote | experimental |
| `host.schedule.trigger` | remote | experimental |
| `host.execution.migration.apply` | remote | experimental |
| `host.execution.migration.receipt.read` | remote | experimental |
| `host.quota.set` | local, remote | experimental |
| `host.usage.read` | remote | experimental |
| `host.organization.offboard.preview` | remote | experimental |
| `host.organization.offboard.apply` | remote | experimental |
| `host.organization.offboard.receipt.read` | remote | experimental |
| `host.execution.pins.repin` | remote | experimental |
| `host.execution.migration.plan` | remote | experimental |

The `flektor-engine-host` binary uses separate engine, control, and administrative bearers.
`FLEKTOR_ENGINE_AUTH_TOKEN` and `FLEKTOR_CONTROL_AUTH_TOKEN` are required;
`FLEKTOR_ADMIN_AUTH_TOKEN` enables the separate `HostAdminService` on `127.0.0.1:50052` by default,
and `FLEKTOR_ADMIN_BIND` selects another listener address and requires that token.

`HostAdminService/SetAcceptedTokens` rotates either the `ADMIN` or `ENGINE` accepted-token window
through `credential_scope`; the two windows have independent revisions and deadlines. Each accepts
the current and next token through `next_token_not_after` (at most 24 hours), then only the next
token. Every request must name `credential_scope`. `GetAdminStatus`
reports both windows' revision, overlap state, and deadline without returning token values. The
operation requires `credential.rotate` and required audit. The wire fields are additive in
`contracts/1.0.0/proto/flektor_admin_v1.proto`; implementation and tests are in
`engine/host-api/src/ports/identity/accepted_tokens.rs`, `hosting/src/admin.rs`,
`hosting/src/transport_impl/engine_service/admin.rs`, and `apps/loopback/src/bin/flektor-engine-host.rs`.

Operator activation is Host-wide, but `host.operators.allow` filters the shared registry per
organization. Workflow registration checks the allow-set before shared validation-cache lookup, and
execution checks it on every delivery, including pin-validation cache hits. Tenant operators can
read their own set; the Host administrator changes it with an expected revision and required audit.
The Host's configured `tenant_default_organization` (default `local`) inherits the Host registry;
other organizations start with an empty deny-all set. An allow-set can match an operator kind and,
optionally, its package ID. Removing a kind prevents future registrations and pauses a running
execution at its next delivery without changing its durable operator pins.

`RevokeSession` writes a bounded local revocation entry with a 24-hour expiry and invalidates the
matching broker session. Existing executions recover under their lease and fence. A shared
`HostAdminStorePort` persists the revocation and revision; without that authority, restart loses the
local revocation. `ApplyEgressPolicy` accepts Host or tenant scope. Each invocation resolves the
organization from trusted execution metadata and keeps one immutable policy snapshot for its
lifetime; updates affect the next attempt. The default organization inherits the Host policy, while
other organizations without an override deny egress. Set `denyByDefault` to deny origins omitted
from `allowedOrigins`; with it false and an empty list, origins remain unrestricted subject to
private-address checks. A policy expansion must pass origin, private-network, and DNS-pinning
validation before publication. The Host status response reports the effective egress and operator
allow-set revisions for a selected organization without returning policy origins or credentials.
`flektorctl host egress get --organization acme` and
`flektorctl host operators list --organization acme` read the tenant policies; `flektorctl host
egress apply --organization acme` and `flektorctl host operators allow` update them. Writes require
auditing; policy reads are best-effort audited. Organization policy revisions and snapshots are
stored through `StateStorePort` when composed, and are volatile when no StateStore is present. The
control contract is in `engine/host-api/src/ports/egress.rs` and
`engine/host-api/src/ports/tenant_operator_authorization.rs`; persistence and Host admin wiring live in
`engine/runtime/src/adapters/tenant_egress_policy.rs`,
`engine/runtime/src/adapters/tenant_operator_authorization.rs`, and `hosting/src/admin.rs`.

The repository-only `flektor-console` proxy, which is outside the Flektor 0.1.0 product release,
requires a non-empty bearer for every forwarded ControlService
Connect-JSON or HostAdminService gRPC call. It forwards each credential only to its configured Host
endpoint, caps request/response bodies, disables HTTP redirect following, and uses no-store
responses. The page keeps separate Control and Admin bearers in memory and renders only selected
projected fields; Host authorization and redaction remain authoritative. A non-loopback listener is
rejected unless TLS termination and authentication are declared as external; deployment must ensure
the proxy actually enforces both on every route. These settings are operator assertions, not an
in-process TLS or identity implementation. Remote Admin endpoints require HTTPS. Schedule writes
use exact scoped command receipt lookup and display principal/revision metadata when the Host returns
it. Deployment state and rollout changes require explicit confirmation and recover durable Admin
receipts after uncertain results. Evidence: `apps/console/src/` and `apps/console/web/e2e/`; see the
[Console operating guide](../operations/console.md).

<a id="fuentes"></a>
## Sources

The loopback ABI documents ownership, nullability, UTF-8, explicit freeing, panic containment, and
idempotent `stop`; it does not reuse the `shared-core` ABI. The local bridge remains private, binds
only to `127.0.0.1`, and authenticates its socket with the bearer token it returns.

`infrastructure/secrets/{env,file,vault}/src/`, `infrastructure/identity/oidc/src/`,
`engine/host-api/src/ports/{identity,authorization,egress,secrets,artifact}.rs`,
`hosting/src/support/host_support/capability_bridge.rs`, `connectors/{http/provider,s3/provider}/`,
`plugins/{host,manager}/`, `engine/runtime/src/policy/redaction.rs`, and
`ARCHITECTURE.md`.
