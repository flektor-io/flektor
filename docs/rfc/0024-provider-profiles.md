# RFC 0024 — Provider availability and real service contracts

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0013](0013-host-composition.md), [RFC 0018](0018-remote-adapters.md)

## Evidence and ownership

The service profile now includes Redis, S3, Vault, OIDC, HTTP ingress and business audit. Both Kafka
sections require adapter-kafka. The native feature deliberately leaves librdkafka, OpenSSL and SASL
outside universal. A generic upgrade message cannot make this package capable. Host provider
implementations now live under hosting. The old infrastructure tree alone is an incomplete
inventory.

- [apps/loopback/Cargo.toml](../../apps/loopback/Cargo.toml)
- [sdk/metadata/inventory/native-host-support.json](../../sdk/metadata/inventory/native-host-support.json)
- [sdk/typescript/packages/sdk/src/native-host-package.ts](../../sdk/typescript/packages/sdk/src/native-host-package.ts)
- [sdk/typescript/packages/sdk/src/adapter-sections.ts](../../sdk/typescript/packages/sdk/src/adapter-sections.ts)
- [hosting/src/queue_kafka](../../hosting/src/queue_kafka)
- [hosting/src/coordination_redis](../../hosting/src/coordination_redis)
- [hosting/tests](../../hosting/tests)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Keep heavy broker dependencies opt-in. Default installation must remain usable on targets without a broker build. Cache immutable package identity per loaded artifact only.

[infrastructure](0.2.0/inventories/infrastructure.md) · [adapter composition](0.2.0/contracts/adapter-composition.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

[Registry coordination](0030-connectors-from-package-registries.md) — Profile availability does not prove provider installation. Verify payload identity and packaged Host capability independently.

## Required behavior

Generate one profile table from build metadata and validate it against runtime discovery. Return a
safe missing capability, field path, selected profile, target and supported alternative before
initialization. Support Kafka through an explicitly Kafka-enabled Rust Host with a documented TS
remote consumer. Add an opt-in managed Kafka distribution for targets that pass packaging,
dependency, licensing and service checks. Keep the default lightweight runtime unchanged and report
unavailable on remaining targets. Never claim a remote connection reconfigures the server.

Treat jobQueue, eventSources and the messaging connector as separate capabilities. Test broker loss,
partition reassignment, ACK after durable commit, oversized ingress and replay from quarantine.
Verify Redis coordination across two Hosts with mismatched backends rejected. Cover Vault token
expiry and renewal, OIDC key rotation with scoped grants, authenticated ingress deduplication, audit
append and cursor paging. Use disposable local dependencies, test identities and bounded timeouts.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```ts
const report = await Flektor.preflight(options)
if (report.missing.includes("adapter-kafka")) {
  return Flektor.connect(kafkaHostConnection)
}
return Flektor.create(options)
```

## Implementation changes

### PR 24A

[Implementation and regression case](0.2.0/pull-requests/24A.md)

After 13C,18C. Branch suggestion — `feat/020-provider-profiles-a`.

Generate and check the feature-to-target table, improve the TS diagnostic and run a Rust Kafka Host
with a remote TS registration and correlated event.

### PR 24B

[Implementation and regression case](0.2.0/pull-requests/24B.md)

After 24A. Branch suggestion — `feat/020-provider-profiles-b`.

Build the optional managed profile separately. Test target selection, manifest identity, absent
native dependencies, shutdown and both queue and source modes with a real broker.

### PR 24C

[Implementation and regression case](0.2.0/pull-requests/24C.md)

After 24B. Branch suggestion — `feat/020-provider-profiles-c`.

Exercise real Redis, Vault, OIDC, HTTP ingress and audit with both consumers. Keep per-provider
reports with actual service assertions and a negative configuration case.

## Acceptance and rollback

Require a supported route per language for every advertised provider. Verify no downgrade to memory
on dependency loss. For unsupported targets test fail-fast plus the remote route. Roll back by
selecting the existing Host after draining consumers and preserving offsets.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-host --all-features --test kafka_queue
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
