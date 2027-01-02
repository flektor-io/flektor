<a id="configuración-y-despliegue-desde-rust"></a>
# Configuration and deployment from Rust

<a id="resumen"></a>
## Summary

Configuration lives in `EngineRuntimeConfig`, `HostConfig`, `RuntimePorts`, and runtime profile/config
contracts. The host chooses values, secrets, infrastructure, listeners, and ports.

The first-release deployment catalog supports PostgreSQL as its only durable database, plus OIDC, OTLP/stdout telemetry, and
environment- or file-backed secrets. Redis coordination is available through the
[`coordination` section](#redis-coordination). Kafka, objects-S3, Vault, and business audit are
internal options, not announced or selected by first-release profiles. The signed 1.0 plugin index
contains no Wasm components or component runner; that implementation is retained for an additive
1.x release.

The private PostgreSQL worker deployment registry has constructor limits rather than environment
keys: 16 active builds per deployment and 10,000 observable workers per Host by default, with lower
values accepted through `PostgresDeploymentRegistry::with_limits`. Build manifests are bounded to
1,024 supported workflows and 64 capabilities. The SDK-managed Host does not expose these limits
as `HostOptions`; deployments using a custom registry composition must set them in that adapter.

The version-1 `ComponentProject` contract has a versioned `hostProfile` and typed `adapters` list.
Each adapter selects one local package or an authenticated HTTPS endpoint and binds unique
authority families from the port-profile inventory. The Rust parser rejects duplicate owners and
incomplete `durable-production` coverage before accepting the project. These
declarations are part of the canonical project digest, and the shared schema requires an explicit
profile whenever adapters are declared. The component resolver includes local adapter packages in
target-specific locks only when the signed index classifies them as `adapter` and its signed
`adapterDescriptor.authorities` cover every project binding. The lock preserves that descriptor;
artifact security capabilities remain distinct from Host authority families. CLI preparation fetches the registry declared by each
local adapter package, including adapter-only projects, and includes their artifact bytes; local
adapter bytes are prepared without launching them as workflow plugins. The parser rejects reusing
one package ID as both a workflow and adapter package. The Rust managed Host can connect
project-declared remote endpoints after resolving each `authRef`; service discovery checks health,
identity, authority families, contract/schema versions, owned ports, and advertised capabilities
before Host readiness. The project profile selection is converted to the static Rust Host profile
type. Local service processes and managed adapter services are not supported.

The published Rust and TypeScript SDK entry points and runnable examples are indexed in the
[SDK workspace guide](../../sdk/README.md).

<a id="configuración-verificada"></a>
## Verified configuration

`RuntimeConfigProvider` supplies snapshots with a revision, schema `1`, and SHA-256 fingerprint;
`RuntimeConfigManager` validates and applies them and can reload them. The provider remains a private
Host composition input; remote operators use the authenticated Host Admin `ApplyConfig` and
`RollbackConfig` operations. Configuration precedence is `Default < HostOptions < provider < runtime
profile < node policy`, and effective values retain their source. Profiles and secret selectors are
Core ports/contracts. The private host provides builder/config/persistence/observability bundles.

Use one Host per tenant when egress, limits, retention, credentials, worker concurrency, or plugin
activation must be isolated. Tenant-level runtime profiles and admission selectors are scope-aware,
but Host-wide controls and process-scoped caches are shared. In particular, the workflow compiler,
validated-document cache, redaction-plan cache capacity, and CAS retry policy are process-wide; two
Host instances in one process can affect those settings for one another. Run separate processes
when that effect is unacceptable. See the [tenant control model](23-security.md#host-and-tenant-control-model)
and [product limitations](28-limitations-and-absent-capabilities.md).

For deployments that use one Host per tenant, the reference layout is one Host process and one
tenant-specific PostgreSQL schema per organization, with those schemas on a shared PostgreSQL
instance. Migrate each schema before its Host becomes ready. Each Host owns a connection pool and
worker cohort; PostgreSQL pool capacity defaults to 32 connections per Host and must be included in
the database connection budget. Measure the deployed workload before setting resource budgets.

Relevant features: `math` in domain; `testing` in runtime/facade; SQL drivers; and opt-in
`kubernetes`, `ssh`, `s3`, and `vault`. There is no universal configuration file or Core database/
provider selection through environment variables. The SDK reads supported process environment at
its composition entry points and passes typed values into library owners. An explicit
`HostOptions.storage.worker.concurrency` takes precedence over `FLEKTOR_WORKER_CONCURRENCY`;
`FLEKTOR_PLUGIN_CGROUP_ROOT` affects only Linux sidecar enforcement.

The SDK composition root supplies engine identity and lease settings when a Host composes an engine
membership port. `FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT` defaults to 20 and accepts 1–80.
The margin reserves part of the authority-issued lease before its local monotonic deadline, so a
Host stops admitting work before it can no longer prove membership current. Invalid values reject
runtime composition. These values are not part of `HostOptions`, the runtime-config registry, or a
wire contract; SDK embedders can provide distinct `EngineIdentityOptions` to each runtime builder.

The environment inputs used by shared Rust library owners are listed with their composition owner
and consumer below. Environment names and their existing defaults remain supported.

| Variable | Composition owner | Consumer |
|---|---|---|
| `FLEKTOR_WORKER_CONCURRENCY` | `sdk/rust/src/client/builder.rs` (`FlektorBuilder`) | Managed Host worker concurrency; explicit HostOptions wins. |
| `FLEKTOR_SECRETS_DIR` | `FlektorBuilder`, `configured_durability_adapters`, and `HostStorage` operations in `sdk/rust/src/` | Root directory for `file:NAME` secret references. |
| `FLEKTOR_ENGINE_HOST_BIN` | `sdk/rust/src/client/builder.rs` (`FlektorBuilder`) | Executable path for process-isolated Hosts; otherwise the adjacent engine-host binary is located. |
| `FLEKTOR_ENGINE_CLUSTER_ID` | `sdk/rust/src/runtime/builder.rs` (`RuntimeBuilder`) | Cluster identifier in engine membership registration; defaults to `flektor`. |
| `FLEKTOR_ENGINE_POD_UID` | `RuntimeBuilder` | Optional pod identifier in engine membership registration. |
| `FLEKTOR_ENGINE_CONTRACT_DIGEST` | `RuntimeBuilder` | Contract digest in engine membership registration; defaults to the compiled engine digest. |
| `FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT` | `RuntimeBuilder` | Engine membership lease safety margin; read only when membership is configured. |
| `FLEKTOR_CONFORMANCE_POSTGRES_URL` | `apps/loopback/src/conformance.rs` conformance profile | Optional PostgreSQL connection for SQL conformance capabilities. |
| `FLEKTORCTL_LOCAL_HOST_BIN` | `apps/cli/src/local.rs` | Optional local CLI host executable path. |

`FLEKTOR_ENGINE_MEMBERSHIP_SAFETY_MARGIN_PERCENT` is owned by
`engine/runtime/src/engine/membership.rs` after composition; its bounds and lease behavior are
validated there. The SDK runtime no longer reads environment directly from the engine wiring layer.

The Cache business-I/O provider is available only with the opt-in Rust SDK feature `cache-redis`.
Each binding requires a `rediss://` endpoint secret handle and a password secret handle, with
optional username and root-CA handles. `topology` defaults to `standalone` and may be `cluster`;
cluster mode uses `urlHandle` as its first seed and accepts up to seven additional secret handles in
`seedUrlHandles`. Plain Redis URLs and URL-embedded credentials are rejected. Host egress
authorization pins every cluster node address; its allow-list must include each announced hostname
and port, and the configured CA must validate the names used by `rediss://` nodes. Defaults are a
1-hour TTL, 30-day TTL ceiling, 1 MiB stored-value ceiling, 32 in-flight commands, 3-second connect
timeout, and 2-second command timeout; the maxima are 64 MiB, 256 commands, and 30 seconds per
timeout. These are provider settings, not `HostOptions` or `EngineRuntimeConfig` values. See the
[Cache provider configuration](18-01-cache.md#redis-provider).

Managed Hosts are stateless by default. PostgreSQL is the only durable backend, selected through
`HostOptions.durability` and the opt-in Rust SDK `postgres` feature. `flektorctl dev` and
`flektor-server` without a [profile](#server-profile) keep their stateless defaults. The durable Host opens an existing PostgreSQL schema
and fails before readiness when migrations are pending or incompatible. Run the explicit migration
operation before starting a durable Host:

```sh
flektorctl storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL
flektorctl storage status postgres --connection-ref env:FLEKTOR_DATABASE_URL
```

Both commands accept `--base standard` (the default) or `--base minimal`, and `--module NAME`, which can
be repeated. Use the same selection in `HostOptions.durability`. See
[Schema modules](../../hosting/postgres.md#schema-modules).

The environment reference uses the configured secret resolver; `file:NAME` resolves under the
directory passed with `--secrets-dir`. The URL remains secret data and is redacted from storage
errors.

`flektor-server` takes its bearer token from `--token-file`, `--token`, or `FLEKTOR_TOKEN`, in that order,
and does not print it. Without a token it generates one and prints it once. `--organization` or
`FLEKTOR_ORGANIZATION` selects the organization that the token can use; the default is `local`. The HTTP
listener answers `/livez` and `/readyz` without a token. The server drains and stops on Ctrl-C and, on
Unix, on SIGTERM. `--workflow-api` adds the incubating
[public workflow API](19-protocols-and-communication.md#public-workflow-api) to both listeners. [ADR 0004](../architecture/adr-0004-server-product.md) explains its scope.

`HostStorage::migrate` and `HostStorage::status` expose the same operations to Rust consumers.
The managed PostgreSQL Host composes `PostgresMembership` against the execution database for
per-Host lease fencing. Multi-Host availability depends on the PostgreSQL topology, backup and
restore procedure, and the services configured for the deployment. Local hosts use loopback
listeners and headless gRPC/HTTP control endpoints.
The Rust-only `PortBridgeRouter` can route that Host-facing bridge across multiple authenticated
service transports, with one owner per declared port and readiness validation per service. The
managed Host can source those transports from project-declared remote adapter endpoints, while
`HostOptions` can still describe one consumer-operated bridge endpoint. It does not launch local
database packages or compose in-process and remote adapters together.
The explicit `conformance` feature adds the full
reference composition: first-party HTTP, SQL, cache, validation, decision-table, DataFrame
host-capability, Python/WASM, and Data Plane providers, plus the plugin host/manager and an in-memory
reference `HumanTaskPort` for testing task creation/completion/resumption. It also includes an
in-memory `CircuitBreakerStore` for isolation policies; neither port's state survives a Host
restart. `RuntimeConfig::conformance` is used only in internal conformance composition and is not
enabled by default. `FLEKTOR_WORKER_CONCURRENCY` configures worker concurrency;
`FLEKTOR_EGRESS_ORIGINS` restricts HTTP/GraphQL origins; `FLEKTOR_TOKEN` sets the engine bearer.
The `flektor-conformance-runtime-host` binary permits non-loopback Compose binds only with an
explicit bearer and accepts `FLEKTOR_CONFORMANCE_EGRESS_ORIGINS`. Its scope remains
single-process/single-node: it does not change SDK defaults or configure PostgreSQL, HA,
active-active, or multi-writer behavior. `RemotePorts` remains an explicit choice.

Rust `HostOptions` uses typed `HostDurabilityOptions`, `ListenerOptions`, worker, cache, CAS retry, server/session,
`SecurityOptions`, and observability span options. `security` remains empty, and observability
rejects fields other than `spans.enabled` and `spans.sampleRateBasisPoints`. The bridge schema
retains its `hostConfig` envelope because the loopback Host consumes it on the wire; it declares
`startupTimeoutMs` and `x-flektor-schema-version`. Schema metadata for runtime keys comes from
`engine/runtime/src/runtime_config_registry.rs` through
`scripts/internal/generate_host_options_schema.py`.

`HostOptions.durability` has `stateless` (default) and `postgres { connection, schema?, base?, modules?, promiseEscrowKey? }` options.
An unknown base or module name is a configuration error. `promiseEscrowKey` is a `SecretRef`; it is
required with the `promises` module and rejected without it. See
[Schema modules](../../hosting/postgres.md#schema-modules) for the modules that add an SDK feature.
The removed `sqlite` backend is rejected as an unsupported configuration value. PortBridge
configuration is exclusive with in-process durability. PostgreSQL accepts a `SecretRef`; startup
does not apply pending migrations. Rust resolves `env:NAME` through the opt-in `secret-env` feature.
With `secret-file`, `file:NAME` reads from `FLEKTOR_SECRETS_DIR` through the file-backed secret
provider; managed loopback runtime builds enable both resolvers. Rust callers can supply their own
`SecretHandleResolver`. The CLI's `file:NAME` form reads from the caller-selected `--secrets-dir`
root. Secret contents are not included in diagnostics.

Capacity options use the same registry defaults and ranges as runtime configuration. The Rust
`HostOptions` fields are `worker`, `caches`, `cas_retry`, and `observability.spans`; the wire schema
uses `worker`, `caches`, `casRetry`, and `observability.spans`. Runtime snapshot paths retain their
existing names for compatibility: cache capacities stay at the root, CAS values stay under
`casRetryPolicy`, and spans stay under `telemetry.spans`. The environment alias
`FLEKTOR_WORKER_CONCURRENCY` applies only when `worker.concurrency` is absent, with `HostOptions`
taking precedence and the chosen origin visible in effective configuration. A managed Host whose
operator, environment, or provider did not set concurrency uses
`clamp(available_parallelism × 4, 4, 256)` and reports origin `default-derived`; an explicit
`worker.concurrency` still takes precedence. A bare `EngineRuntimeConfig` keeps concurrency `1`.

The process-local workflow registry defaults to 4,096 versions and 256 MiB of canonical definition
JSON. Configure `limits.registeredWorkflowVersions` from 1 to 1,000,000 and
`limits.registeredDefinitionBytes` from 1 MiB to 16 GiB in `HostOptions`; both settings apply at
startup. Static definitions count toward both limits and prevent the Host from starting when their
combined size exceeds a limit. `limits.registryEviction` defaults to `none`; set it to `lru` to evict
the least recently started dynamic version that has no execution in flight. Static versions and
active versions are never evicted. When no eligible version can make room, registration fails with
`FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL`. The durable registry keeps its persisted records and bounds
only its process cache, so a cache miss reloads the durable definition.

Dynamic versions can be removed with `unregisterWorkflow` in the Rust Host or
`app.workflows.unregister(workflowId, version)` in TypeScript. It returns `false` when the version
is not cached, and rejects static or in-use versions; on a durable Host, unregistering removes only
the process entry. Applications serving stateless Hosts can provide a `DefinitionLoader` with
`RuntimeBuilder::with_definition_loader`, or `definitionLoader` to `Flektor.create` or
`Flektor.connect`. The loader receives the requested ID, exact version, and scope, and must return
the document with its expected definition digest. Concurrent starts for one key share a load;
loading uses the start timeout (30 seconds by default), validates and compiles the document, and
rejects a digest mismatch before execution. The application remains the loader's source. On a
durable Host, successful loads are registered through the durable workflow registry; on a stateless
Host they remain process-local.

`worker.concurrency` bounds the activations that are running on the executor. An activation
suspended on a capability that declares `awaitsExternal` releases its slot, so the worker can run
another activation meanwhile. `worker.maxInFlightActivations` (`HostOptions.worker`, Rust
`max_in_flight_activations`) bounds every admitted activation, running or suspended. When it is
unset the effective value is `min(worker.concurrency × 8, 16384)`; a configured value must be in [1, 16384]
and not below `worker.concurrency`, otherwise validation fails with a configuration error for
`worker.maxInFlightActivations`. Both keys are dynamic and change immediately on reload; an unset
bound follows a reloaded `worker.concurrency`.

`worker.maxJobWaitMs` configures the managed volatile queue's execution-fair aging bound. It defaults
to 1,000 ms and accepts [1, 60,000]; it is startup-only and applies to ready jobs. A delayed job
begins aging at its due time. Durable queue adapters retain their own scheduling policy.

The runtime snapshot accepts dynamic `dependencies.<capability>.maxInFlight` and
`dependencies.<capability>.acquireTimeoutMs` settings. The capability key is the canonical provider
capability name, bounded to 64 ASCII identifier characters. An omitted limit uses the provider's
declared capacity; an omitted acquire timeout uses 1000 ms. The Host accepts limits up to 256 and
timeouts up to 60 seconds, and rejects a configured limit above the registered provider capacity.
Saturation returns retryable `DEPENDENCY_SATURATED`, so the workflow's retry policy remains in
control. Host configuration status groups paths by immediate, after-drain, and restart change class.

```json
{
  "dependencies": {
    "FLEKTOR.SQL:QUERY": { "maxInFlight": 6, "acquireTimeoutMs": 200 }
  }
}
```

`HostOptions.resultReservationMs` (schema `contracts/1.0.0/schemas/host-options.schema.json`)
bounds how long a terminal-result reservation waits for its execution to start: 5000 ms when
omitted, accepted range 1000–60000 ms; expiry cannot be disabled. Out-of-range values fail as
`CoreError::InvalidCommand` (envelope code `INVALID_INPUT`) in the Rust SDK and the loopback Host,
and with the native validation error in the TypeScript SDK. One type, `ResultReservationWindow`
(`hosting/src/embedded_host/result_reservations.rs`), validates the value in both
normalizers (`sdk/rust/src/client/mod.rs` and `apps/loopback/src/config.rs`). The shared valid/invalid
corpus is `contracts/1.0.0/fixtures/host-options-result-reservation.json`.

PostgreSQL live visibility is opt-in. The Host runtime registry accepts the startup-only keys
`visibility.enabled` (default `false`), `visibility.lagThresholdMs` (30,000; 1–3,600,000),
`visibility.rebuildRatePerSecond` (100; 1–10,000), `visibility.maxAttributes` (16; 1–16),
`visibility.maxAttributeBytes` (256; 1–256), and `visibility.maxCardinality` (1,000; 1–1,000).
The keys are present in `EngineRuntimeConfig`, the Rust runtime registry and generated
`contracts/1.0.0/schemas/runtime-config.schema.json`; the TypeScript runtime-config validator
enforces the same ranges. `PostgresVisibilityIndexer::resource_from_config` creates a cancellable
Host lifecycle resource only when the global flag is enabled. Each database scope must also be
enabled explicitly. Query page size defaults to 50 and is bounded at 200, attribute-filter terms
at 32, count at 10,000, and cursors expire after 15 minutes. The startup-only keys
`visibility.queryRatePerMinute` (60 by default, 1–10,000), `visibility.queryMaxPageSize` (200 by
default, 1–200), and `visibility.queryMaxTerms` (32 by default, 1–32) bound query work. These are
runtime/storage settings, not public `HostOptions` keys. The embedded ControlService authorizes
`WorkflowRead` for the requested scope and applies a token-bucket quota to the verified principal;
`QUERY_RATE_LIMITED` is retryable..

`limits.maxTimerMs` is the Host-wide maximum for workflow timers. It defaults to 24 hours on a
stateless Host and 365 days on a durable Host; an explicit value may only lower that ceiling.
`promises.maxTtlMs` uses the same bound so a PostgreSQL promise can support any allowed callback
wait. Its registry hard maximum and the PostgreSQL provider hard maximum are both 365 days. An
SDK Host installs the provider when it selects the `promises` module. A Host that is composed with
`HostBuilder` installs it with `HostBuilder::postgres_promises` and passes the normalized
`EngineRuntimeConfig.promises` limits.

When managed `HostOptions` omit `limits.retainedPayloadBytes`, the Host derives it as 25% of its
effective memory limit, with a 256 MiB minimum. Linux uses cgroup v2 `memory.max`; other platforms,
or Linux without a finite cgroup-v2 limit, use physical memory. Effective configuration reports the
origin as `default-derived`. An explicit value is used unchanged, and a standalone Host has no
retained-payload default.

The authenticated promise callback endpoints accept startup-only
`promises.maxCallbackPayloadBytes` (default 1 MiB, maximum 16 MiB),
`promises.maxCallbackRequestsPerMinute` (default 100 per Host bearer), and
`promises.maxCallbackDeadlineMs` (default and maximum 300,000 ms). The Host charges both settlement
and state-read RPCs to the authenticated bearer window and returns `PROMISE_RATE_LIMITED` when the
window is exhausted.

`hostConfig.capacity` is an optional declarative startup profile supported by the Rust and TypeScript
SDKs. It accepts
`expectedStartsPerSecond`, `meanServiceMs`, `stdServiceMs`, `serviceKind`, optional
`memoryBudgetMiB`, `bytesPerInflight`, and `startDelayP999Ms`, plus `enforcement` (`warn` by
default, or `fail`). The mean service time is used with Little's Law, `L = λ × E[S]`, and the
Poisson margin `L_p99.9 = L + 3.09 × √L`. The checker compares result-session capacity, blocking
worker concurrency, a declared reservation delay, and memory when both memory inputs exist. It
does not alter configuration or measure actual load.

The TypeScript SDK provides `Flektor.create(hostOptions)` as a managed lifecycle. Its package contains
the private Core library (native bridge, see [33](33-native-core-bridge.md)) and a manifest with
version, contract, ABI, source revision, target, length, and SHA-256. The selector accepts only the
exact target in
[`sdk/metadata/inventory/native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json); it checks metadata before
loading the library into the process and does not search `target/`, a checkout, a global path, or a
manually selected library. The shared packager is `scripts/release/package_native_hosts.py`; release builds
fail if a declared asset is missing. The Host uses `127.0.0.1:0`, a bearer token, and volatile in-memory storage unless PostgreSQL is configured. TypeScript uses the authenticated Connect bridge for local Host communication.
Local adapters without an implemented operation fail with a typed error and do not silently enable
durable storage. Loopback egress denies private networks by default; `allowPrivateNetworks` is available
only for development fixtures when `egressOrigins` is also explicitly configured.

The TypeScript Host registers its local Connect PortBridge from the neutral client package, so the
generic SDK can start and close a Host without NestJS installed. NestJS remains an optional
integration and delegates to the same registrar. The checked tarball consumer exercises both ESM
and CommonJS without NestJS peers. Evidence is in `sdk/typescript/scripts/check-sdk-bundle-graph.ts`,
`check-sdk-tarball.ts`, and the SDK Host tests.

`flektorctl plugin` operates on packages installed in a local root and does not expose remote
administration. Its `init`, `test`, `validate`, and `package` commands work on a connector project; see
[Package a connector](../guides/package-a-connector.md). `plugin run` verifies the executable against the digest in the package manifest,
then reuses the loopback sidecar host in development mode for a smoke run; production isolation
remains the responsibility of the Linux host. Installation consent is stored under the plugin root
and scoped to the registry, platform, actor, package major, and normalized permissions hash.

The release workflow builds the catalogued provider sidecars on their declared target runners,
packages provider-owned metadata with MIT and third-party notices, and generates verified
CycloneDX SBOMs. The root-certified signed release inventory includes the SBOMs, archive digests,
and validation-run identity. The normal workflow deploys its signed index to GitHub Pages. The
official CLI resolver checks the latest GitHub Release asset first and retains Pages as a fallback.
Maintainers can also build, sign, upload, and verify the complete connector release locally with
GitHub CLI; that route publishes the index beside the immutable versioned package assets and does
not run or require GitHub Actions. The embedded production trust roots contain the signer
certificate; private signing material stays with the release owner. See the [registry operations
guide](../security/plugin-registry-operations.md) and the [manual connector release
guide](../releasing/manual-plugin-publication.md).

`flektorctl dev --watch <dir>` keeps the same local host for the session. The watcher asynchronously
polls JSON and YAML workflows, debounces each path for 250 ms, and validates offline; invalid documents are
not registered. `--data-dir` applies only to local contexts, not a runtime database. The session
ends with Ctrl-C and cleans up the host.

Production workflow releases use the authenticated Host Admin endpoint. A start without an explicit
version or tag selects the latest registered version; `WorkflowRef.latest` names that choice in the
SDKs. Production releases should use a mutable tag so promotion and rollback are explicit.
`flektorctl workflow tag`
promotes a validated version and can roll back by moving the tag to its previous version;
`workflow disable`, `workflow enable`, and `workflow versions` manage or inspect the registry.
Mutations require `registry.tag.move` or `registry.version.disable`, an expected registry revision,
and a unique command ID. The Rust and TypeScript SDKs expose the supported typed admin operations.
Tags are mutable selectors for future starts; each accepted execution pins its resolved
version and digest. The development watcher is not a production deployment path. With the in-memory
registry, tags and disabled state are lost at restart; PostgreSQL persists workflow registrations, tags,
and disabled state through its workflow-registry migration.

The TypeScript SDK exposes the same version lifecycle through `app.admin`, including
`disableWorkflowVersion`, `enableWorkflowVersion`, and paged `workflowVersions`. Its
`app.workflows.registerMany(definitions, { concurrency })` helper registers each definition with a
bounded number of in-flight requests and returns an indexed result for every item. Identical
registrations are reported as already registered; conflicts and other failures retain their stable
error codes.

### Messaging claim-check storage

Messaging provider bindings may opt destinations into S3-compatible claim-check storage. Configure
each destination under `claimChecks` with a size threshold, a bucket and key prefix, a region, and
`accessKeyIdHandle` and `secretAccessKeyHandle` references. The provider resolves these references
through the Host `SecretHandleResolver`; secret values are never stored in workflow state. Remote
object-store endpoints require HTTPS and Host egress authorization. HTTP endpoints are restricted to
loopback development services. Set the bucket lifecycle retention to cover the maximum queue
delivery, retry, and dead-letter period; the provider leaves uploaded objects to that lifecycle policy.
See the [Messaging guide](18-18-messaging.md#claim-check-for-large-messages) for the complete
binding shape, limits, wire format, and SQS extended-client option.

## Host adapter sections

The Host options of both SDKs, the engine host, and the `flektor-server` profile accept the same
optional sections. Each one selects a shipped provider by its `backend`.

| Section | Backend | Capability |
| --- | --- | --- |
| `secrets` | `vault` | `adapter-vault` |
| `coordination` | `redis` | `adapter-redis` |
| `jobQueue` | `kafka` | `adapter-kafka` |
| `eventSources` (a list) | `kafka` | `adapter-kafka` |
| `objectStorage` | `s3` | `adapter-s3` |
| `httpIngress` | none | `adapter-http-ingress` |
| `businessAudit` | `postgres` | `adapter-audit` |
| `visibility` | none, part of PostgreSQL durability | none |
| `identity` | none | `adapter-oidc` |

Every section has a shipped provider. A Rust build includes it through a feature of `flektor-sdk`:
`vault` for `secrets`, `redis` for `coordination`, `kafka` for `jobQueue` and `eventSources`, `s3`
for `objectStorage`, `server` for `httpIngress`, `audit` for `businessAudit`, and `identity-oidc` for
[`identity`](#caller-identity). `visibility` is served by every Host with PostgreSQL storage that
lists the `visibility` module. A Host that cannot serve a section does not start: the native Host
returns `CapabilityUnavailable` with the name of the capability, and the TypeScript SDK fails before
it starts the runtime. Every section except `secrets` and `identity` requires
`durability.backend = postgres`.

The Host resolves its secret references with one resolver. `env:NAME` and bare names read the
environment, `file:name` reads `FLEKTOR_SECRETS_DIR`, and `vault:` requires the `secrets` section.
Storage, OTLP headers, and connector profiles receive that resolver. File secrets that the options
name as a `secret_ref` are read before startup and refreshed every 30 seconds. A secret resolver
that a Rust application provides replaces the Host resolver and cannot be combined with `secrets`.

### Kafka job queue and event sources

Kafka links librdkafka, OpenSSL, and SASL, so it is opt-in: enable the `kafka` feature of
`flektor-sdk`, of the engine host (`flektor-app-loopback`), or of `flektor-server`. The published
TypeScript runtime packages and server image do not include it yet.

```ts
jobQueue: {
  backend: 'kafka',
  bootstrapServers: 'b-1.msk:9096,b-2.msk:9096',
  topic: 'flektor.payments.jobs',
  groupId: 'flektor-payments',
  topology: { partitions: 12, replicationFactor: 3, retentionMs: 604800000 },
  security: {
    protocol: 'saslTls',
    mechanism: 'SCRAM-SHA-512',
    username: { type: 'secret_ref', ref: 'env:KAFKA_USERNAME' },
    password: { type: 'secret_ref', ref: 'env:KAFKA_PASSWORD' },
  },
},
eventSources: [{
  backend: 'kafka',
  name: 'orders',
  topic: 'orders.events',
  groupId: 'flektor-orders',
  bootstrapServers: 'b-1.msk:9094',
  security: { protocol: 'tls' },
  scope: { organization: 'acme', project: 'orders', environment: 'production' },
}]
```

- Without `security` the connection is plaintext, which is accepted only for loopback brokers.
  `durable-production` requires `saslTls`. MSK IAM authentication is not supported.
- The job queue creates its topic. Without that permission the topic must already exist with the
  configured partitions, replicas, and retention.
- An event source needs the `quarantine` storage module and a topic other than the jobs topic. It
  delivers to the source binding `bindingId`, which defaults to `name`, of `scope`. It consumes
  nothing until that binding is registered and active. With `topology` the Host creates or verifies
  the topic; without it the topic must exist.
- Delivery is at least once. PostgreSQL remains the transition and claim authority. Offsets advance
  only after a durable ingress or quarantine receipt.
- Readiness turns not ready when a consumer cannot join its group or an event source keeps failing.
- To change the queue backend of a database with pending jobs: drain, stop every Host, change the
  setting, and start. All Hosts of one database use the same backend and topic. Roll back the same
  way. No test yet proves that a switch without draining keeps the pending jobs.

### Vault and OpenBao

The `secrets` section needs the `vault` feature in a Rust Host. The `service` native profile and
`flektor-server` include it.

### Object storage

`objectStorage` keeps blobs, artifacts, and catalog payloads in S3-compatible storage. It requires
`durability.modules` to include `artifacts`.

```ts
const app = await Flektor.create({
  scope,
  durability: {
    backend: 'postgres',
    connection: secretRef('env:DATABASE_URL'),
    modules: ['artifacts'],
  },
  objectStorage: {
    backend: 's3',
    endpoint: 'https://s3.us-east-1.amazonaws.com',
    region: 'us-east-1',
    bucket: 'flektor-payments',
    addressing: 'virtualHosted',
    serverSideEncryption: 'aws:kms',
    kmsKeyId: 'alias/flektor',
  },
});
```

| Field | Meaning |
| --- | --- |
| `accessKey`, `secretKey`, `sessionToken` | Secret references. `sessionToken` belongs to a temporary access key |
| `stsEndpoint` | Token service of the workload identity. Default: the regional AWS STS endpoint |
| `prefix` | Prefix of every object key. Default: `flektor/v1` |
| `addressing` | `path` (default) or `virtualHosted` |
| `serverSideEncryption`, `kmsKeyId` | `AES256` or `aws:kms`. A key identifier requires `aws:kms` |
| `components` | `blobs`, `artifacts`, and `catalogs`. Default: all |
| `timeoutMs`, `maxRetries`, `partSizeBytes`, `maxBlobBytes` | The limits of [S3 object storage](../../hosting/s3.md) |

Without `accessKey` and `secretKey` the Host uses the identity of its workload: the web identity
token of IAM roles for service accounts (`AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`), or the
credential agent of EKS Pod Identity and ECS (`AWS_CONTAINER_CREDENTIALS_FULL_URI`). Temporary
credentials are renewed five minutes before they expire.

The Host does not start when the bucket cannot be listed, or when the database holds references of a
component that the options no longer select. The identity needs `s3:ListBucket` on the bucket, and
object, multipart upload, and, with SSE-KMS, key permissions.

`app.artifacts` in TypeScript and `session.artifacts()` in Rust write, read, pin, and release
artifacts of the application scope. A write session lives in the Host that started it. Artifact
formats are `parquet`, `arrow_ipc`, and `snapshot_json`.

Snapshot storage is not connected: no Host operation writes snapshots yet.

#### Execution archive

A Host composes the execution archive when the database has the `retention` and `artifacts` modules,
the `objectStorage` section holds the artifacts, and the `businessAudit` section is set. Exports also
need `retention.archive.enabled` and `serverSideEncryption`. A Host that enables the archive without
all of these parts does not start.

`app.archive` in TypeScript and `session.archive()` in Rust act on the application scope. An export
names one finished execution; nothing is exported on a schedule.

| Operation | Permission |
| --- | --- |
| Export, query, get, read the policy | `workflow.read` |
| Restore, purge, list what blocks a purge | `workflow.control` |
| Set or release a hold, write the policy | `retention.hold` |

The configured authorization port of the Host decides these permissions. Without one, the scope
grants of the credential decide, and the grants of `tenant_operator` and `host_administrator` give
`retention.hold`. Each operation writes a business audit record of the archive.

### Redis coordination

The `coordination` section keeps data that several Hosts share in Redis 7.0 or later. PostgreSQL
stays the authority for executions, the journal, flow-control release obligations, and
circuit-breaker decisions. In TypeScript it needs the `service` runtime profile. In Rust it needs
the `redis` feature of `flektor-sdk`.

```ts
const app = await Flektor.create({
  scope,
  runtime: { profile: 'service' },
  durability: { backend: 'postgres', connection: { type: 'secret_ref', ref: 'env:DATABASE_URL' } },
  coordination: {
    backend: 'redis',
    endpoint: 'rediss://redis-payments:6379/0',
    username: 'flektor',
    password: { type: 'secret_ref', ref: 'env:REDIS_PASSWORD' },
    namespace: 'payments',
  },
});
```

`namespace` is required and separates the keys of deployments that share a server. `components`
selects `flowControl`, `cache`, `circuitBreaker`, and `workflowCircuitBreaker`, and defaults to all
of them. `poolSize` (1 to 256, default 16), `connectTimeoutMs` (up to 60000, default 3000), and
`commandTimeoutMs` (up to 30000, default 2000) bound the client.

`redis://` is accepted only for a loopback endpoint. An explicit `durable-production`
`hostProfile` also requires `rediss://` and a password reference. TLS uses public root
certificates, so a server with a private certificate authority cannot be used. Authentication is by
password, not IAM.

- **Standalone only.** Redis Cluster is not supported.
- **Failover.** Replication is asynchronous, so a failover can lose recent admissions, cache
  entries, or breaker counters. A lost admission can let a policy exceed its limit until the lease
  expires, a lost cache entry runs the node again, and a lost counter delays a breaker from opening.
- **Outage.** Admission fails closed with a retryable error, a cache outage follows the node cache
  policy, and no other store takes over.
- **Changing the flow-control store.** Stop admitting work, drain the executions that hold quota,
  stop every Host of the database, and start them all with the same setting. A Host of a schema with
  the `cluster` module refuses to start while a live member uses a different store. Rollback follows
  the same steps.

#### Rust Host option constructors

Rust callers can assemble the Redis section without constructing non-exhaustive enum variants or
struct literals:

```rust
use flektor_contracts::ports::SecretRef;
use flektor_sdk::host::{HostAdapterSections, HostCoordinationOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sections = HostAdapterSections::default().with_coordination(
        HostCoordinationOptions::redis("rediss://redis-payments:6379/0", "payments")?
            .with_username("flektor")
            .with_password(SecretRef::new("env:REDIS_PASSWORD")),
    );
    let _ = sections;
    Ok(())
}
```

`HostOptions::builder().build()` rejects an ACL username without a password synchronously, before a
connector attempts to connect. The same boundary validates Kafka transport policy, HTTP ingress
routes, visibility scopes, business-audit schemas, Vault settings, and S3 options. It does not
resolve secrets or authenticate to the selected services.

### Caller identity

A Host that an SDK starts, and that serves callers over the network, verifies the tokens of an OIDC
provider with the `identity` section. It takes the `issuer`, `jwksUrl`, and optional `caFile` of the
[server profile](#server-profile), and `callers` with their scope grants:

```ts
const app = await Flektor.create({
  scope,
  listener: { httpBind: '0.0.0.0:8443', grpcBind: '0.0.0.0:8444', allowNonLoopback: true },
  identity: {
    issuer: 'https://issuer.example',
    jwksUrl: 'https://issuer.example/jwks.json',
    callers: [
      {
        subject: 'orders-service',
        grants: [{ organization: 'acme', role: 'workflow_user' }],
      },
    ],
  },
});
```

Rust enables the `identity-oidc` feature of `flektor-sdk` and sets the same section in
`HostOptions`. A token needs the audience `flektor.control.v1`. The Host reads the keys before it
listens and does not start without them. A caller that `callers` or
`security.credentials[].identity` does not name is refused. The token of the Host itself keeps
working for the application and its workers, and is not added to requests of other callers. The
section cannot be combined with a verifier that a Rust application provides. In TypeScript the section
selects the `service` runtime profile. The listeners serve plaintext, so terminate TLS in front of them.

## Managed TypeScript runtime profiles

The default `runtime` profile provides Graph and Code, component hosting, PostgreSQL, and the local
secret adapters. The opt-in `service` profile also compiles the HTTP, Redis Cache, Data Validation,
and Decision Table providers in-process, enables decimal expressions, includes OTLP, and serves
Redis coordination. Providers
use the existing connector profile and egress options. Choose a profile with `runtime.profile` in
the component project or `bootstrap.profile` at managed creation. If both are supplied, they must
match. Prepare an offline cache with `flektor runtime prepare --profile service`. Redis uses a
`rediss://` egress origin and environment-backed `@secret.NAME` connector references; plaintext
Redis endpoints are rejected. An asset-only local adapter participates in Host health and shutdown
without selecting durable storage. Linux `service` bridge and process artifacts use jemalloc;
other service targets use the system allocator. The bridge identity and process readiness report the
compiled allocator, and the native Host inventory records the target policy. The Linux build disables
initial-exec TLS so the bridge can be loaded after the embedding process has started.

In the `service` build, `observability.otlp` accepts a collector `endpoint`, optional `headers`
reference map, `serviceName`, `resourceAttributes`, `exportTimeoutMs`, and `signals`. Use HTTPS for
remote collectors. HTTP is accepted for loopback. Header values use existing secret references
with `{"type":"secret_ref","ref":"COLLECTOR_TOKEN"}`. The exporter runs per Host and shuts down
with it. Enable `observability.spans.enabled` to emit runtime traces. The `runtime` build rejects
OTLP options.

## Runtime configuration registry

`RuntimeConfigRegistry` (`engine/runtime/src/runtime_config_registry.rs`, internal) is the single
catalog of `EngineRuntimeConfig` keys. Each entry declares its JSON path, required `ChangeClass`,
`Mutability` (`dynamic` or `startupOnly`), `KeyKind` with its inclusive `ConfigRange` for integers
(there is no unbounded value), its default source, and whether the key is process-scoped. The cache capacities
for workflow compilation, validated documents, redaction plans, and the CAS retry policy are
process-scoped because their owners are singletons shared by every Host in the process. Applying
one through any Host changes the shared compiler, validation, redaction, or CAS setting for all
Hosts in that process; `GetHostStatus` lists these paths. The runtime test
`runtime_config_reload_changes_process_scoped_settings_for_every_host` exercises two workers in
one process and restores the original shared policy.
`EngineRuntimeConfig::validate` checks every registered
range before the structural rules of each section; an out-of-range value fails with
`RuntimeConfigError::OutOfRange`, which names the field and the bounds but never the rejected value.
The `MAX_RUNTIME_*` constants are the registry maxima and the startup-only paths are derived from
it; there are no parallel lists.

`RuntimeConfigManager::apply` validates the whole snapshot before applying anything, so one invalid
value rejects the snapshot and increments `rejectedReloads`. A valid snapshot that changes a
startup-only key is **not** rejected: dynamic keys take the requested values, startup-only keys keep
their active values, and `RuntimeConfigStatus.pending_restart` lists the deferred paths together
with `desired_revision`. Eight applied revisions are retained in memory for rollback. Host Admin
receipts expose applied, pending-restart, or rejected outcomes; rejection state contains only a
stable code and key paths. Failed worker reapplication increments `apply_failed_reloads` and leaves
the applied revision unchanged. The active fingerprint covers the effective values, and the state is
updated under one write lock. Each registry key also records a `ConfigOrigin` in that same write.
Values can originate from `default`, `option`, `hostOptions`, `file`, `environment`, `provider`, or
`reload`; the file source is reserved and is not loaded by current Host binaries.
`FLEKTOR_WORKER_CONCURRENCY` is a compatibility alias with lower precedence than an explicit
`HostOptions` value. An explicit value equal to the default retains its source. A startup-only key
that is not applied keeps its origin; the requested value is reported as `pending_restart` with
`desired_value`. `RuntimeConfigManager::effective_config` is
read-only. `ControlService.GetEffectiveConfig` returns that view for exposable keys (`exposable` is
true for every current key) plus numeric or boolean host capacity options such as
`resultReservationMs`. It never includes `token`, `egressOrigins`, or credentials. The TypeScript `RuntimeConfigManager`
(`sdk/typescript/packages/contracts/src/runtime-config.ts`) follows the same rule and exposes
`pendingRestart` and `desiredRevision` in its status. The `ChangeClass` column records when a
deployment change can safely take effect; `Mutability` separately records whether a config reload
applies it. The registry requires an explicit class for every key. Only a verified live application
is marked dynamic; all other keys are reported in `pending_restart`.

The manager retains only successfully applied effective revisions, up to eight, and rollback goes
through the same validation and worker application path. A changed snapshot that contains only
startup-only values updates `desired_revision` and `pending_restart` without increasing the applied
reload count. The `limits` and `retention` values remain deferred until a rolling deployment; their
acceptance in a snapshot does not make them hot settings. Partial snapshot deserialization uses the
same defaults as `EngineRuntimeConfig`, including the enforced default for an omitted `limits`
section. Provider rejection and worker apply failure expose only a stable code and key paths, never
the rejected values or raw error text.

For a TypeScript managed Host, set both workflow caches in `HostOptions.caches` at startup. Size
them for the distinct workflow versions the process regularly compiles and validates; each defaults
to 64 and accepts 1–4,096. If the working set exceeds a cache, least-recently-used entries are
evicted and rebuilt on demand, which costs CPU but does not make registration or starts fail. These
settings are process-wide across Hosts. They can also be changed together through
`app.admin.applyConfig` using the same key names in the snapshot's `values` object:

```ts
const app = await Flektor.create({
  scope,
  caches: {
    workflowCompilerCapacity: 256,
    validatedDocumentCapacity: 256,
  },
});

await app.admin?.applyConfig(
  { commandId: 'workflow-caches-v2', reason: 'match the active workflow set' },
  {
    schemaVersion: 1,
    revision: 'workflow-caches-v2',
    values: {
      workflowCompilerCapacity: 256,
      validatedDocumentCapacity: 256,
    },
  },
);
```

Runtime profiles are supplied by an external `RuntimeProfilePort`. A new `LatestAtAdmission` version
is selected only for later starts; durable executions keep the resolved version in
`ExecutionPins.runtime_profile`. A pinned version that becomes unavailable returns a pausable
profile error. The repository defines the contract and validation but does not include a profile
service.

Worker defaults have one source: `WorkerOptions::from_config` reads concurrency, claim lease, owner,
delivery retry delay, shutdown grace, idle receive wait, receive batch size, event dispatch limit,
and outbox sweep interval from `EngineRuntimeConfig.worker`. The runtime builder applies
`maxJobWaitMs` to the composed job queue. A Host without explicit configuration
uses `EngineRuntimeConfig::host_default`, equal to the default except for the owner
`flektor-runtime` (`HOST_DEFAULT_OWNER_ID`); a runtime without a Host keeps `worker`.

`worker.shutdownGraceMs` bounds the worker's graceful drain period. The `flektor-engine-host`
binary handles `SIGTERM` and `SIGINT` by starting Host drain with this value. A forced abort still
runs worker cleanup and claim release before process exit; the binary exits non-zero when drain
forces an abort. A process signal drains the current instance only and does not coordinate traffic
switching or start a replacement instance.

`flektor-engine-host` requires separate `FLEKTOR_ENGINE_AUTH_TOKEN` and
`FLEKTOR_CONTROL_AUTH_TOKEN` values at startup. Each token must contain at least 64 bytes, and the
values must differ. `FLEKTOR_ADMIN_AUTH_TOKEN` enables the separate admin gRPC listener on
`127.0.0.1:50052` unless `FLEKTOR_ADMIN_BIND` selects another address. Setting `FLEKTOR_ADMIN_BIND`
requires an admin token. All accepted-token windows are process-local and reset on restart.

The table is verified against the registry by
`feature_documentation_lists_every_registry_key`; the runtime and HostOptions schemas are generated
and checked against the same registry. Rust tests compare metadata, ranges, and defaults with the
registry and its owning types.

Repository tooling keeps a classified inventory of Rust numeric constants, selected inline
capacity and duration literals, and all 141 runtime registry keys in
[`configuration-inventory.json`](../../scripts/internal/configuration-inventory.json). The
Python-standard-library gate at
[`check_configuration_inventory.py`](../../scripts/internal/check_configuration_inventory.py)
runs in the stable and scripts suites. It checks source values, review status, runtime key metadata,
reload application test references, and digest or wire evidence. Its initial 646 source rows came
from the A40 heuristic baseline; the current inventory tracks 1,342 source rows, 244 of which
remain marked for manual review. This tooling does not change runtime configuration behavior.

| Key | Mutability | Process scoped | Change class | Kind and range | Default | Class / type / level | Formula | Invariants | Adaptive |
|---|---|---|---|---|---|---|---|
| `queue.capacity` | startupOnly | false | after_drain | integer [1025, 4194305] | 16384 | A / T1 / startup | — | — | — |
| `executions` | startupOnly | false | after_drain | section | type default | D / T1 / startup | — | — | — |
| `executions.maxInFlight` | startupOnly | false | after_drain | integer [1, 1000000] | type default | B / T1 / startup | — | — | — |
| `worker.concurrency` | dynamic | false | immediate | integer [1, 4096] | 1 | A / T2 / reloadable | little_law_poisson_margin | — | — |
| `worker.maxInFlightActivations` | dynamic | false | immediate | integer [1, 16384] | type default | A / T1 / reloadable | — | worker.maxInFlightActivations >= worker.concurrency | — |
| `worker.ownerId` | startupOnly | false | restart | text, min length 1 | `worker` | A / T7 / startup | — | — | — |
| `worker.claimLeaseMs` | startupOnly | false | after_drain | integer [1000, 3600000] | 30000 | B / T3 / startup | claim_lease_rtt_margin | — | — |
| `worker.deliveryRetryDelayMs` | startupOnly | false | after_drain | integer [1, 60000] | 200 | B / T3 / startup | — | — | — |
| `worker.shutdownGraceMs` | startupOnly | false | after_drain | integer [1, 300000] | 5000 | A / T3 / startup | — | — | — |
| `worker.idleReceiveWaitMs` | startupOnly | false | after_drain | integer [1, 1000] | 10 | B / T3 / startup | idle_wait_latency_budget | — | — |
| `worker.receiveBatchSize` | startupOnly | false | after_drain | integer [1, 256] | 1 | A / T5 / startup | batch_amortization_latency_bound | — | — |
| `worker.maxJobWaitMs` | startupOnly | false | after_drain | integer [1, 60000] | 1000 | B / T3 / startup | — | — | — |
| `workflowCallPollIntervalMs` | startupOnly | false | rolling | integer [1, 60000] | 250 | A / T3 / startup | — | — | — |
| `worker.eventDispatchLimit` | startupOnly | false | after_drain | integer [1, 1024] | 64 | A / T5 / startup | — | — | — |
| `worker.outboxSweepIntervalMs` | startupOnly | false | after_drain | integer [10, 60000] | 500 | B / T3 / startup | — | — | — |
| `worker.labels` | startupOnly | false | restart | collection | type default | A / T7 / startup | — | — | — |
| `worker.capabilities` | startupOnly | false | restart | collection | type default | A / T7 / startup | — | — | — |
| `worker.capacityClass` | startupOnly | false | restart | text, min length 1 | `default` | A / T7 / startup | — | — | — |
| `worker.protocolRange` | startupOnly | false | restart | section | type default | A / T7 / startup | — | — | — |
| `worker.scopes` | startupOnly | false | restart | collection | type default | A / T7 / startup | — | — | — |
| `placement` | startupOnly | false | rolling | section | type default | A / T2 / startup | — | — | — |
| `placement.enforcement` | startupOnly | false | rolling | text, min length 1 | type default | A / T2 / startup | — | — | — |
| `placement.staleAfterMs` | startupOnly | false | rolling | integer [1, 86400000] | type default | A / T2 / startup | — | — | — |
| `placement.maxWorkerSlots` | startupOnly | false | rolling | integer [1, 4096] | type default | A / T2 / startup | — | — | — |
| `schedules.maxBackfillRangeMs` | startupOnly | false | after_drain | integer [1, 2678400000] | 2678400000 | D / T3 / startup | — | — | — |
| `schedules.maxBackfillOccurrences` | startupOnly | false | after_drain | integer [1, 100] | 100 | D / T1 / startup | — | — | — |
| `schedules.maxConcurrentBackfillsPerScope` | startupOnly | false | after_drain | integer [1, 32] | 1 | A / T1 / startup | — | — | — |
| `limits.maxTimerMs` | startupOnly | false | after_drain | integer [1, 31536000000] | 86400000 | D / T3 / startup | — | — | — |
| `limits.retainedPayloadBytes` | startupOnly | false | new_starts | integer [1, 9007199254740991] | type default | A / T1 / startup | — | — | — |
| `promises.maxTtlMs` | startupOnly | false | after_drain | integer [1, 31536000000] | 86400000 | D / T3 / startup | — | — | — |
| `promises.maxPendingPerExecution` | startupOnly | false | after_drain | integer [1, 1000] | 1000 | A / T1 / startup | — | — | — |
| `promises.maxPendingPerScope` | startupOnly | false | after_drain | integer [1, 100000] | 100000 | A / T1 / startup | — | — | — |
| `promises.maxCallbackPayloadBytes` | startupOnly | false | after_drain | integer [1, 16777216] | 1048576 | D / T1 / startup | — | — | — |
| `promises.maxCallbackRequestsPerMinute` | startupOnly | false | after_drain | integer [1, 100000] | 100 | A / T1 / startup | — | — | — |
| `promises.maxCallbackDeadlineMs` | startupOnly | false | after_drain | integer [1, 300000] | 300000 | D / T3 / startup | — | — | — |
| `visibility.enabled` | startupOnly | false | restart | boolean | false | B / T1 / startup | — | — | — |
| `visibility.lagThresholdMs` | startupOnly | false | restart | integer [1, 3600000] | 30000 | B / T3 / startup | — | — | — |
| `visibility.rebuildRatePerSecond` | startupOnly | false | restart | integer [1, 10000] | 100 | A / T2 / startup | — | — | — |
| `visibility.maxAttributes` | startupOnly | false | restart | integer [1, 16] | 16 | D / T1 / startup | — | — | — |
| `visibility.maxAttributeBytes` | startupOnly | false | restart | integer [1, 256] | 256 | D / T1 / startup | — | — | — |
| `visibility.maxCardinality` | startupOnly | false | restart | integer [1, 1000] | 1000 | D / T1 / startup | — | — | — |
| `visibility.queryRatePerMinute` | startupOnly | false | restart | integer [1, 10000] | 60 | B / T1 / startup | — | — | — |
| `visibility.queryMaxPageSize` | startupOnly | false | restart | integer [1, 200] | 200 | D / T1 / startup | — | — | — |
| `visibility.queryMaxTerms` | startupOnly | false | restart | integer [1, 32] | 32 | D / T1 / startup | — | — | — |
| `recovery.maxBatchExecutions` | startupOnly | false | restart | integer [1, 1000000] | 10000 | D / T1 / startup | — | — | — |
| `recovery.previewTtlSeconds` | startupOnly | false | restart | integer [1, 3600] | 900 | B / T1 / startup | — | — | — |
| `recovery.maxPreviewsPerScope` | startupOnly | false | restart | integer [1, 100] | 10 | D / T1 / startup | — | — | — |
| `recovery.maxInFlight` | startupOnly | false | restart | integer [1, 1024] | 50 | D / T1 / startup | — | — | — |
| `recovery.ratePerSecond` | startupOnly | false | restart | integer [1, 10000] | 20 | D / T2 / startup | — | — | — |
| `recovery.consecutiveFailureThreshold` | startupOnly | false | restart | integer [1, 10000] | 20 | B / T7 / startup | — | — | — |
| `dependencies` | dynamic | false | immediate | section | type default | D / T1 / reloadable | — | — | — |
| `blobOffload` | startupOnly | false | rolling | section | type default | A / T1 / startup | — | — | — |
| `workflowCompilerCapacity` | dynamic | true | immediate | integer [1, 4096] | 64 | A / T4 / reloadable | distinct_workflow_cache_floor | — | — |
| `validatedDocumentCapacity` | dynamic | true | immediate | integer [1, 4096] | 64 | A / T4 / reloadable | distinct_workflow_cache_floor | — | — |
| `redactionPlanCapacity` | dynamic | true | immediate | integer [1, 4096] | 256 | A / T4 / reloadable | — | — | — |
| `casRetryPolicy.maxAttempts` | dynamic | true | immediate | integer [1, 64] | 8 | A / T3 / reloadable | conflict_failure_budget | — | — |
| `casRetryPolicy.baseDelayMs` | dynamic | true | immediate | integer [1, 60000] | 1 | A / T3 / reloadable | — | casRetry.baseDelayMs <= casRetry.maxDelayMs | — |
| `casRetryPolicy.maxDelayMs` | dynamic | true | immediate | integer [1, 60000] | 250 | A / T3 / reloadable | — | casRetry.baseDelayMs <= casRetry.maxDelayMs | — |
| `allowNodeTerminate` | startupOnly | false | new_starts | boolean | false | A / T7 / startup | — | — | — |
| `audit.begin` | startupOnly | false | immediate | boolean | true | A / T6 / startup | — | — | — |
| `audit.timeoutMs` | startupOnly | false | immediate | integer [10, 60000] | 1000 | A / T6 / startup | — | — | — |
| `audit.maxAttempts` | startupOnly | false | immediate | integer [1, 10] | 3 | A / T6 / startup | — | — | — |
| `audit.maxInFlight` | startupOnly | false | immediate | integer [1, 4096] | 64 | A / T1 / startup | — | — | — |
| `limits` | startupOnly | false | rolling | section | type default | A / T1 / startup | — | — | — |
| `retention.result` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.journal` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.snapshots` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.idempotency` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.metadata` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.sharedState` | startupOnly | false | rolling | section | type default | A / T7 / startup | — | — | — |
| `retention.sharedStatePermanent` | startupOnly | false | rolling | boolean | false | A / T7 / startup | — | — | — |
| `retention.connectorIdempotencyS` | startupOnly | false | rolling | integer [3600, 7776000] | 604800 | A / T7 / startup | — | — | — |
| `retention.publicationTerminalS` | startupOnly | false | rolling | integer [3600, 2592000] | 259200 | A / T7 / startup | — | — | — |
| `retention.archive.enabled` | startupOnly | false | restart | boolean | false | A / T1 / startup | — | — | — |
| `retention.archive.archiveAfterS` | startupOnly | false | restart | integer [0, 31536000] | 0 | A / T7 / startup | — | — | — |
| `retention.archive.chunkBytes` | startupOnly | false | restart | integer [1, 67108864] | 8388608 | A / T1 / startup | — | — | — |
| `retention.archive.maxBytes` | startupOnly | false | restart | integer [1, 1073741824] | 1073741824 | A / T1 / startup | — | — | — |
| `retention.archive.maxConcurrent` | startupOnly | false | restart | integer [1, 256] | 16 | A / T1 / startup | — | — | — |
| `retention.archive.maxConcurrentPerScope` | startupOnly | false | restart | integer [1, 64] | 4 | A / T1 / startup | — | — | — |
| `retention.archive.exportsPerScopePerMinute` | startupOnly | false | restart | integer [1, 10000] | 60 | A / T1 / startup | — | — | — |
| `decisionTrace` | startupOnly | false | rolling | section | type default | A / T6 / startup | — | — | — |
| `decisionBudget` | startupOnly | false | new_starts | section | type default | A / T3 / startup | — | — | — |
| `telemetry.spans.enabled` | dynamic | false | immediate | boolean | false | A / T6 / reloadable | — | — | — |
| `telemetry.spans.sampleRateBasisPoints` | dynamic | false | immediate | integer [0, 10000] | 10000 | A / T6 / reloadable | telemetry_overhead_budget | — | — |
| `observability.metrics.intervalMs` | startupOnly | false | restart | integer [1, 86400000] | 15000 | A / T6 / startup | — | — | — |
| `observability.metrics.maxSeries` | startupOnly | false | restart | integer [1, 10000] | 10000 | A / T6 / startup | — | — | — |
| `observability.metrics.bucketProfiles` | startupOnly | false | restart | collection | type default | A / T6 / startup | — | — | — |
| `observability.metrics.views` | startupOnly | false | restart | collection | type default | A / T6 / startup | — | — | — |
| `observability.metrics.workflow.enabled` | dynamic | false | immediate | boolean | true | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxMetricsPerWorkflow` | dynamic | false | immediate | integer [1, 1000000] | 32 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxDimensionsPerMetric` | dynamic | false | immediate | integer [1, 1000000] | 4 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxValuesPerDimension` | dynamic | false | immediate | integer [1, 1000000] | 50 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxNodeLabelsPerWorkflow` | dynamic | false | immediate | integer [1, 1000000] | 32 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxBucketBoundaries` | dynamic | false | immediate | integer [1, 1000000] | 32 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.maxSeriesPerWorkflow` | dynamic | false | immediate | integer [1, 1000000] | 5000 | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.openValues` | dynamic | false | immediate | text, min length 1 | type default | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.onExceed` | dynamic | false | immediate | text, min length 1 | type default | A / T6 / reloadable | — | — | — |
| `observability.metrics.workflow.customPrefix` | startupOnly | false | restart | text, min length 1 | type default | A / T6 / startup | — | — | — |
| `observability.maxWorkflowLabels` | startupOnly | false | immediate | integer [1, 4096] | 256 | A / T6 / startup | — | — | — |
| `observability.sinkTimeoutMs` | startupOnly | false | immediate | integer [10, 60000] | 5000 | A / T6 / startup | — | — | — |
| `observability.minimumLogLevel` | startupOnly | false | immediate | optional text, min length 1 | type default | A / T6 / startup | — | — | — |
| `observability.summaryEventsEnabled` | startupOnly | false | immediate | boolean | false | A / T6 / startup | — | — | — |
| `server.maxConcurrentStreams` | startupOnly | false | immediate | integer [1, 4096] | 64 | A / T2 / startup | — | — | — |
| `server.concurrencyPerConnection` | startupOnly | false | immediate | integer [1, 4096] | 128 | A / T2 / startup | — | — | — |
| `server.http2MaxConcurrentStreams` | startupOnly | false | immediate | integer [1, 4096] | 64 | A / T2 / startup | — | — | — |
| `server.maxStreamChunkBytes` | startupOnly | false | rolling | integer [1024, 1048576] | 1048576 | A / T1 / startup | — | — | — |
| `server.http2KeepaliveS` | startupOnly | false | rolling | integer [1, 3600] | 30 | B / T3 / startup | — | — | — |
| `server.http2KeepaliveTimeoutS` | startupOnly | false | rolling | integer [1, 3600] | 10 | B / T3 / startup | — | — | — |
| `server.tcpKeepaliveS` | startupOnly | false | rolling | integer [1, 3600] | 60 | B / T3 / startup | — | — | — |
| `server.headerReadTimeoutMs` | startupOnly | false | rolling | integer [1, 300000] | 10000 | B / T3 / startup | — | — | — |
| `server.bodyReadTimeoutMs` | startupOnly | false | rolling | integer [1, 300000] | 30000 | B / T3 / startup | — | — | — |
| `server.maxEngineConnections` | startupOnly | false | rolling | integer [1, 65536] | 1024 | A / T1 / startup | — | — | — |
| `server.maxWorkerConnections` | startupOnly | false | rolling | integer [1, 65536] | 1024 | A / T1 / startup | — | — | — |
| `server.maxControlConnections` | startupOnly | false | rolling | integer [1, 65536] | 1024 | A / T1 / startup | — | — | — |
| `server.maxAdminConnections` | startupOnly | false | rolling | integer [1, 65536] | 1024 | A / T1 / startup | — | — | — |
| `server.maxBatchRequests` | startupOnly | false | immediate | integer [1, 10000] | 1024 | A / T5 / startup | — | — | — |
| `server.maxRequestBytes` | startupOnly | false | immediate | integer [65536, 67108864] | 16777216 | A / T1 / startup | — | — | — |
| `server.maxControlPageSize` | startupOnly | false | immediate | integer [1, 1024] | 256 | A / T5 / startup | — | — | — |
| `server.maxInflightMessagesPerWorkflow` | startupOnly | false | immediate | integer [1, 4096] | 64 | A / T2 / startup | — | — | — |
| `server.maxInflightMessagesPerScope` | startupOnly | false | immediate | integer [1, 65536] | 1024 | A / T2 / startup | — | — | — |
| `sessions.maxResultSessions` | startupOnly | false | immediate | integer [16, 1000000] | 4096 | A / T1 / startup | memory_budget_per_session | — | — |
| `sessions.maxControlReceipts` | startupOnly | false | immediate | integer [16, 1000000] | 4096 | A / T1 / startup | — | — | — |
| `sessions.maxNodeTestSessions` | startupOnly | false | immediate | integer [16, 1000000] | 4096 | A / T1 / startup | — | — | — |
| `sessions.watchPollIntervalMs` | startupOnly | false | immediate | integer [10, 5000] | 250 | A / T3 / startup | — | — | — |
| `sessions.terminalMonitor.maxFailures` | startupOnly | false | after_drain | integer [1, 100] | 5 | A / T3 / startup | — | — | — |
| `sessions.terminalMonitor.retryInitialMs` | startupOnly | false | after_drain | integer [1, 10000] | 50 | A / T3 / startup | — | sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs | — |
| `sessions.terminalMonitor.retryMaxMs` | startupOnly | false | after_drain | integer [1, 60000] | 1000 | A / T3 / startup | — | sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs | — |
| `connectors.flektor-docker.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 300000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-docker.maxOutputBytes` | dynamic | false | immediate | integer [1024, 67108864] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-shell.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 300000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-shell.maxOutputBytes` | dynamic | false | immediate | integer [1024, 67108864] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-kubernetes.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 300000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-kubernetes.maxLogBytes` | dynamic | false | immediate | integer [1024, 8388608] | 8388608 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-ssh.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 300000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-s3.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 300000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-s3.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 536870912 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-http.maxTimeoutMs` | dynamic | false | immediate | integer [1, 120000] | 120000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-http.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 536870912 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-sql.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 30000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-sql.maxRows` | dynamic | false | immediate | integer [1, 1000000] | 100000 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-sql.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-sql.maxConnections` | dynamic | false | immediate | integer [1, 1000] | 10 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-cache.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 30000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-cache.maxRows` | dynamic | false | immediate | integer [1, 1000000] | 100000 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-cache.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-cache.maxConnections` | dynamic | false | immediate | integer [1, 1000] | 10 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-dataframe.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 30000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-dataframe.maxRows` | dynamic | false | immediate | integer [1, 1000000] | 100000 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-dataframe.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-dataframe.maxConnections` | dynamic | false | immediate | integer [1, 1000] | 10 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-dataframe.maxThreads` | startupOnly | false | restart | integer [1, 256] | 256 | D / T1 / startup | — | — | — |
| `connectors.flektor-data-plane.maxTimeoutMs` | dynamic | false | immediate | integer [1, 300000] | 30000 | D / T3 / reloadable | — | — | — |
| `connectors.flektor-data-plane.maxRows` | dynamic | false | immediate | integer [1, 1000000] | 100000 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-data-plane.maxBytes` | dynamic | false | immediate | integer [1024, 536870912] | 67108864 | D / T1 / reloadable | — | — | — |
| `connectors.flektor-data-plane.maxConnections` | dynamic | false | immediate | integer [1, 1000] | 10 | D / T1 / reloadable | — | — | — |

The table renders each registry key as the registry declares it. A few keys have defaults or
relationships that the registry cannot express:

- `queue.capacity` must exceed `worker.concurrency × 1024`, the maximum number of jobs one
  transition can enqueue per worker. Configuration validation rejects a smaller value.
- `limits.maxTimerMs` defaults to 86400000 on the stateless path. A durable Host raises it to
  31536000000.
- `limits.retainedPayloadBytes` is unset by default. A managed Host sets it to
  `max(256 MiB, 25% of effective memory)`.
- `promises.maxTtlMs` is set by the Host to the effective `limits.maxTimerMs`.

The `connectors.<id>.*` keys are ceilings that only move downward. `ConnectorLimitPolicy`
(`sdk/rust/src/host/connector_limits.rs`) reads the live `RuntimeConfigManager` (created by
`RuntimeBuilder` before the connector profile binds, seeded from `HostOptions`) and compares the `timeoutMs`, `maxOutputBytes`,
`maxLogBytes`, `maxBytes` and `maxTokens` fields of an invocation with the configured ceiling and
rejects an excess with `FLEKTOR.OPERATOR.INVALID_INVOCATION` naming the key and the connector,
before the provider is called. Data-provider policy also checks nested SQL `result.max_rows` and
`result.max_bytes`, DataFrame `limits.maxRows` and `limits.maxBytes`, and Data Plane `maxChanges`.
It compares only values explicitly present in a capability request; each capability backend remains
responsible for service resources that are not represented in that request. Operator descriptors,
their JSON Schema `maximum` values and their digests are unchanged. `retention.connectorIdempotencyS` never shortens a window that a descriptor
declares explicitly (`RetentionPolicy::idempotency_window`); `ConnectorLimitPolicy::idempotency_retention_seconds`
and `publication_terminal_retention` are the read points for ledger and terminal-publication writers, which this
repository does not yet contain. `EmbeddedControlHost` reads `server.maxControlPageSize` from the same manager on
every list request and `ControlInfo`.

`connectors.flektor-dataframe.maxThreads` is read at startup because Polars owns a process-wide
thread pool. When the Host ceiling is below 256, each DataFrame plan must declare
`limits.maxThreads` at or below it; the provider also requires that value to equal the pool width
initialized by `POLARS_MAX_THREADS` (or the process parallelism default). The key constrains
admission and does not resize an already-created Polars pool.

### Workflow metric budgets

`observability.metrics.workflow` controls workflow-defined metrics. Defaults enable them with
32 metrics, 4 dimensions per metric, 50 values per dimension, 32 node aliases, 32 bucket
boundaries, and 5,000 worst-case series per workflow. `openValues` defaults to `allowed` and
`onExceed` to `reject`. Set `onExceed` to `disable` to admit a definition with offending
metrics disabled. The process-wide `maxSeries` cap still applies.

The enabled switch, all six numeric budgets, `openValues`, and `onExceed` are reloadable.
The `customPrefix` defaults to `flektor_wf_` and requires a restart. A lower budget applies
to subsequent completions of running executions and can disable metrics without failing the
execution. The Host logs value-free diagnostics for disabled metrics.

### Adding a runtime configuration key

1. Add a `RuntimeConfigKey` entry to the registry with its path, mutability, kind and range, and
   default source. Bounded integers need a finite maximum; read integer keys through
   `EngineRuntimeConfig::integer_at`.
2. Add the field to its structure with `#[serde(default)]` (or a `serde(default =...)` callback
   that returns the owning constant) so existing snapshots keep parsing.
3. Declare the property in `runtime-config.schema.json` with `minimum`/`maximum` and
   `x-flektor-mutability`, mirror it in the TypeScript `runtimeConfigSchema` and validator, and run
   `./scripts/sync_generated.sh --write`.
4. Keep the effective default equal to the value of the owning component; a different default is a
   compatibility change (see [24](24-versioning-compatibility-and-contracts.md)).
5. Extend the per-key tests: default, `min`, `max`, `min - 1`, `max + 1`, hot reload for dynamic
   keys, `pending_restart` for startup-only keys, and atomic rejection.
6. Add the row to the table above.

## Server profile

`flektor-server --config <file>` serves clients on other computers. It is source-only and not a released
product; [ADR 0004](../architecture/adr-0004-server-product.md) has its rules.

```json
{
  "schemaVersion": 1,
  "listener": {"grpcBind": "0.0.0.0:50051", "httpBind": "0.0.0.0:3000"},
  "durability": {
    "backend": "postgres",
    "connection": {"type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL"}
  },
  "identity": {
    "issuer": "https://issuer.example",
    "jwksUrl": "https://issuer.example/jwks.json"
  },
  "callers": [
    {"subject": "orders", "grants": [{"organization": "acme", "role": "workflow_user"}]}
  ],
  "admin": {"bind": "127.0.0.1:50052", "tokenFile": "/run/secrets/admin-token"},
  "workflowApi": true
}
```

| Field | Meaning |
| --- | --- |
| `listener` | Both addresses are required. The listeners do not terminate TLS |
| `durability` | Required. `{"backend": "stateless"}` keeps everything in memory |
| `secrets`, `coordination`, and the other sections | Optional [Host adapter sections](#host-adapter-sections) |
| `identity` | Issuer and HTTPS key URL. `caFile` replaces the public certificate authorities for that URL |
| `callers` | At least one. A grant can also name a `project` and an `environment` |
| `admin` | Optional. Loopback address and a file with a token of at least 64 bytes |
| `egressOrigins` | Optional origins that HTTP operations can reach |
| `workflowApi` | Adds the [public workflow API](19-protocols-and-communication.md#public-workflow-api). Default: false |

An unknown field, a duplicate subject, or a missing required field stops the server, and no error shows a
value of the file.

- **Tokens.** A caller token is a JWT for the audience `flektor.control.v1`, signed with a key of the
  provider. A subject without a grant is refused.
- **PostgreSQL.** The connection always verifies the certificate and host name; `sslmode=disable` in the URL
  has no effect. For a private authority, add `sslrootcert=<path>` to the URL. Run the migrations first.
- **Administration.** Each event is one JSON line on standard error, under `adminAudit`.
- **Several servers.** Servers with the same database share executions, and another server continues the work
  of one that stopped. A result can be taken only from the server that accepted the start; from another one,
  read the status.
- **Not supported.** Remote workers, plugins, and secrets in HTTP operations.

`apps/cli/tests/server_profile.rs` starts the real binary against PostgreSQL and a local key server.

## Non-loopback listeners and TLS

The engine and capability gRPC listeners do not terminate TLS. Every non-loopback engine listener
must have an authenticator and an external TLS terminator; non-loopback capability listeners also
require a bearer token and protected transport. A TLS reverse proxy or service-mesh ingress remains
recommended, with the upstream hop on an isolated or encrypted segment. The Host independently
limits accepted connections to 1,024 per listener by default, before TLS or request allocation; a
proxy is not required to provide this capacity ceiling. Established worker streams remain open when
the listener is saturated. See the [security threat model and rotation procedure](23-security.md#transport-threat-model).

Host and capability tokens are fixed when their service starts. `RuntimeConfig` reloads do not
rotate credentials or revoke an existing token. Generate independent high-entropy tokens of at
least 64 random bytes, restart or replace the relevant service with its new token, update clients
and proxy forwarding, verify authentication, and then drain the old instance. A single instance
does not accept both tokens during rotation; see the [full procedure](23-security.md#bearer-token-rotation).

### HTTP CloudEvents source ingress

The opt-in `flektor-host` HTTP ingress adapter receives startup configuration through
`HttpIngressConfig` and `HttpIngressRoute`; no listener is mounted by default. The adapter validates
these bounded settings before binding:

| Setting | Default | Accepted range or maximum | Owner |
| --- | ---: | ---: | --- |
| Body bytes | 1 MiB | 1 byte–10 MiB | `IngressLimits::max_body_bytes` |
| Request deadline | 10 s | 1 ms–60 s | `IngressLimits::request_deadline` |
| Requests per second per binding | 100 | 1–100,000 | `IngressLimits::requests_per_second` |
| Binding concurrency | 32 | 1–4,096 | `IngressLimits::max_concurrency` |
| Global concurrency | 256 | 1–4,096 | `HttpIngressConfig::global_concurrency` |
| Listener connections | 1,024 | 1–65,536 | `HttpIngressConfig::max_connections`; accepted before TLS or request allocation |
| Routes | required | 1–256 | `HttpIngressConfig::routes` |
| Remote peer allowlist | empty | 0–256 unique IP addresses per route | `HttpIngressRoute::allowed_remote_ips` |
| Bearer secret handle | Host supplied | 1–256 bytes; resolved token 32–512 ASCII bytes | `BearerProfile` |

A published event wakes the open executions of its organization, project and environment; executions
in a terminal state are never woken. An embedded caller that leaves the event scope unset addresses
every organization that shares the project and environment names.

Event IDs and source positions identify an event within one organization, project and environment, so
two organizations can publish the same ID. Events without an organization have their own identities.

Event ingress receipt retention uses `EventDeliveryPolicy::buffer_ttl_ms`, set through
`HostBuilder::event_delivery`; it is not an adapter-specific runtime key. See the
[HTTP ingress reference](20-host-workers-and-remote-execution.md#http-cloudevents-source-ingress)
for admission, authentication, and receipt behavior. The adapter contract and limit validation live
in `hosting/src/ingress_http.rs`.

The engine, control, admin, and worker listeners use `listeners.<kind>.maxConnections` in Host
options, each defaulting to 1,024 and accepting values from 1 to 65,536. Worker connections share
the engine listener and its effective cap is the lower of the engine and worker settings. Current
connection gauges and `GetHostStatus` report counts under the bounded listener-kind names; rejected
connections use `flektor_listener_connections_rejected_total{listener}`.

### HTTP probe endpoints

The listener option `probeEndpoints` controls the unauthenticated Connect-JSON `/livez` and
`/readyz` routes. When omitted, the Rust Host normalizer enables probes for loopback listeners and
disables them for non-loopback listeners. Setting the option to `true` for a non-loopback listener
is rejected unless the Host configuration also authorizes non-loopback exposure; such a listener
continues to require its bearer authenticator. The host-options schema declares the boolean at
`contracts/1.0.0/schemas/host-options.schema.json`. Evidence: `sdk/rust/src/host/config.rs` and its
`probe_endpoints_default_by_listener_and_reject_unauthorized_exposure` test, plus the server
default test in `sdk/rust/src/host/internal.rs`.

An embedded TypeScript service should expose application-level `/livez` and `/readyz` routes because
managed Host listeners bind to loopback inside the process or child. Report readiness only after
`Flektor.create()` and workflow registration succeed, and make readiness fail as soon as shutdown
starts. The [reference container service](../../examples/deployment/typescript-service/README.md)
also documents offline runtime staging, probes, and graceful termination. A staged archive selected by
`FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` is verified and extracted on an offline cache miss; keep the staged
directory read-only and `FLEKTOR_CACHE_DIR` writable.

## Platform differences

Pull requests run on Linux; macOS and Windows are validated by the `platforms-pr` job (reduced, path
filtered) and the `platforms-nightly` workflow (see [`scripts/README.md`](../../scripts/README.md)).
The differences that matter when deploying or developing off Linux:

- **Loopback sockets.** The embedded Host and the native bridge bind `127.0.0.1` on every platform
  and report an `http://127.0.0.1:<port>` endpoint
  (`loopback_listener_binds_127_0_0_1_on_every_platform`).
- **File secrets.** `FileSecretProvider` opens secrets without following links (`O_NOFOLLOW` on
  Unix, `FILE_FLAG_OPEN_REPARSE_POINT` plus a reparse-point check on Windows) and refuses symbolic
  links and directories; POSIX permission checks (`0o077`) apply only on Unix. It reads at most
  64 KiB by default (configurable up to 1 MiB) of raw file bytes from the opened handle, including
  trailing line breaks, and reads one extra byte to detect an oversized or concurrently growing
  file. Platforms without a no-follow
  primitive fail closed. Host secret-value and total-secret limits can be lower.
- **CLI paths.** `flektorctl` resolves `--config`, then `FLEKTOR_CONFIG`, then
  `.flektor/config.yaml` under `HOME`, when it is unset (Windows), `USERPROFILE`; paths are built
  with the platform separator.
- **Plugin packages.** Package paths must be relative, use `/`, and avoid drive prefixes, `:`,
  trailing dots or spaces, and Windows device names (`CON`, `NUL`, `COM1`...), so one package
  unpacks identically on every platform.
- **Sidecars.** Production omission of `executionPolicy` selects native `isolated`, supported only
  with Linux cgroups v2 and Landlock. `trusted-native` requires a target-matched signed package
  receipt and consent, then runs with Host-user privileges on Linux, macOS, or Windows. Development
  mode is separate and cannot weaken explicit isolation; Wasm retains runner limits and capability
  checks.

<a id="desarrollo-y-producción"></a>
## Development and production

Requirements: Rust 1.95+, toolchain 1.100.1, rustfmt/Clippy, a Wasm target, and Python 3. Isolated
production native sidecars require Linux cgroups v2/Landlock; trusted native sidecars require a
verified target-matched receipt and are not sandboxed. Development mode is explicit and does not
claim isolation. Sources: [`README.md`](../../README.md),
[`plugins/host/README.md`](../../plugins/host/README.md),
`engine/runtime/src/{config,runtime_config,runtime_config_registry}.rs` y `hosting/src/host/`.

## Session inventory validation
