# RFC 0001: Adapter exposure model

- **Status:** Draft
- **Target:** 0.2.0

## Summary

Every infrastructure adapter becomes a typed section of the Host options. The Rust SDK, the
TypeScript SDK, and the `flektor-server` profile use the same sections, and one composition function
turns them into ports. Applications do not write an adapter or a Rust Host to use a shipped provider.

## Current state

- `HostDurabilityOptions` in `sdk/rust/src/host/config.rs` accepts `stateless` or `postgres`.
  `configured_durability_adapters` in `sdk/rust/src/host/durability.rs` composes it.
- `apps/loopback` (the engine host of both SDKs) and `apps/cli` (`flektor-server`) do not depend on
  the Redis, Kafka, Vault, or audit crates, and do not enable `archive-s3` or `ingress-http`.
- Redis, Kafka, and Vault live in private crates with their own tests.

## Goals

- One configuration model, fail closed: a section that the binary cannot serve stops the startup
  with a stable error that names the capability.
- No secret values in options. Only references.
- Behavior without a new section is unchanged.
- A Host that selects an adapter reports it in readiness and capability negotiation.

## Non-goals

- New providers, such as other brokers or databases.
- Changing workflow semantics, digests, or persisted execution formats.
- Workflow connectors. `flektor-s3` and `flektor-messaging` stay independent from these Host
  adapters.

## Configuration

New optional sections of the Host options. Each has a `backend` discriminator and rejects unknown
fields, like `durability`.

| Section | Backends | RFC |
| --- | --- | --- |
| `secrets` | `vault` | 0002 |
| `coordination` | `redis` | 0003 |
| `jobQueue` | `kafka` | 0004 |
| `eventSources` | `kafka` | 0004 |
| `objectStorage` | `s3` | 0005 |
| `httpIngress` | listener and routes | 0006 |
| `businessAudit` | `postgres` | 0007 |

`queue` and `caches` already exist and tune the engine. The names above do not reuse them.

TypeScript:

```ts
const app = await Flektor.create({
  scope,
  durability: { backend: 'postgres', connection: secretRef('env:DATABASE_URL') },
  coordination: { backend: 'redis', endpoint: 'rediss://redis:6379/0', namespace: 'payments' },
});
```

Rust sets the same fields of `HostOptions`. `secretRef(value)` in this document stands for
`{ type: 'secret_ref', ref: value }`.

## Secret references

Today `env:NAME` and `file:name` resolve through `DefaultHostSecretResolver`, and connector profiles
use `EnvSecretHandles`. Two traits exist: the synchronous `SecretHandleResolver` that Redis, Kafka,
S3, and ingress consume, and the asynchronous `SecretProvider` that Vault implements.

Introduce one Host-owned `CompositeSecretResolver`:

- Routes by scheme: `env:`, `file:`, `vault:`.
- Implements both traits. For the synchronous trait, asynchronous backends are resolved before the
  adapter connects, and refreshed by a managed resource.
- Is the only resolver given to PostgreSQL, adapters, connector profiles, and OTLP headers.
- Never logs a reference target or a value.

## Composition

`configured_durability_adapters` grows into `configured_host_adapters(options, resolver)`, in
`flektor-sdk`, behind one Cargo feature per provider (`redis`, `kafka`, `vault`, `s3`,
`http-ingress`, `audit`). Order:

1. Secret resolver.
2. PostgreSQL storage and migrations check.
3. Coordination, queue, object storage, audit.
4. Ingress listeners and event sources, last, after readiness of everything they write to.

Shutdown uses the reverse order. Every adapter registers a `ResourceLifecycle` resource.

Every adapter section requires `durability.backend = postgres`, except `secrets`.

## Native profiles and size

The npm runtime packages have a hard ceiling of 20 MiB per tarball in
`scripts/config/size-budgets.json`.

1. Before implementation, measure the `service` artifact with each feature on all six targets.
2. Redis, Vault, S3, ingress, and audit join `service` if the ceiling holds.
3. Kafka brings `librdkafka`, OpenSSL, and SASL. If it breaks the ceiling or a target build, it ships
   in a separate `service-kafka` profile, and the release scope gets the new variants.

Selecting a section picks the profile, as `connectors` already does for `service`.

## `flektor-server`

`ServerProfile` in `apps/cli/src/server_profile.rs` rejects unknown fields and passes only
`durability` and `egressOrigins` to the Host options. Add the same sections to it, with the same
names, so that a server and an embedded Host are configured alike. Chart values follow.

## Contracts and compatibility

- Extend `contracts/1.0.0/schemas/host-options.schema.json` additively, update the Host options
  inventory, and regenerate TypeScript types. Never edit generated files.
- An older native host rejects the new fields. The TypeScript SDK must check the artifact capability
  list before it sends them and report which package to update.
- Update `contracts/1.0.0/sdk-capability-matrix.json`, the deployment catalog, its test
  `first_release_integration_catalog_excludes_unannounced_adapters`, the public API baselines, and
  feature guide 21.

## Security

- Remote endpoints require TLS with certificate and hostname verification. Plaintext is accepted
  only for loopback, and only outside the `durable-production` profile.
- Private-network destinations follow the existing egress opt-in only for workflow traffic.
  Endpoints in Host sections are operator configuration and are not reachable by workflow input.

## Testing and acceptance

For every adapter: option validation tests, a service test with a real backend
(`FLEKTOR_TEST_SERVICES=1`), a TypeScript end-to-end test through the packaged native host, a
restart test, a backend-outage test, and a redaction test. A skipped service test does not count.

Each adapter is done when a consumer configures it from both SDKs and `flektor-server` with no
custom code, the guide has a working example, and the capability matrix records it.

## Open questions

- Names of the sections.
- Whether `flektor-server` parity is part of 0.2.0. This proposal says yes.
- Support ring of each new capability in the 0.2.0 release.
