# Flektor Host

This source tree owns the published `flektor-host` package. Its lifecycle, protocol, egress,
secret adapters, and host-support integration features are independently selectable and sit outside
the public plugin contract.

## Owns

Host lifecycle composition, shared provider support, bounded egress, deployment profiles, and
host-facing capability bridges.

## Depends on

Contracts, Core, Runtime, neutral plugin contracts, selected connector packages, and the plugin
manager for verified metadata catalog composition and uninstall pin checks.

## Does not own

Workflow invariants, connector operator contracts, or the public SDK surface.

## Modules

- `support/admin_audit` owns Host admin audit production. Business audit contracts are owned by
  Contracts and the in-memory runtime adapter is owned by Runtime.
- `data_plane` owns CDC and ETL coordination: change positions and windows, leases, checkpoints,
  journals, batch identity, load ledgers, quality gates, deterministic simulations, and the
  versioned capability bridge consumed by the declarative data-plane connector.
- `ports` defines host-facing SQL query/extract/load contracts and their bounded request and receipt
  types.
- `capability_bridge` registers first-party and external capability providers, checks authorization
  and per-capability schema digests, rejects duplicate registrations, retries only with the exact
  invocation idempotency key, interrupts in-flight calls on cancellation, and waits for provider
  readiness with a bounded startup deadline.
- `deployment` publishes the supported host profiles, fail-closed Linux sidecar production, and
  separated engine/bridge/plugin/provider/secret credentials.
- `external_execution` provides validated invocation identities, Host-managed capacity leases, and
  redacted `EXTERNAL_*` errors for external-I/O connector providers. The Host owns admission and
  release; each connector owns its provider-specific launch, reconciliation, and cancellation. The
  `external-execution` Cargo feature does not enable embedded Host composition.
- The `host-support` Cargo feature enables data-plane coordination, provider egress, and admin audit
  support without enabling embedded Host lifecycle composition. Its service and state types come
  from Contracts, Core, and Runtime.
- `ingress_http` is an opt-in reexport of the private `flektor-ingress-http` package. It binds only
  when `HttpIngressAdapter::bind` is called and routes authenticated CloudEvents through durable
  source ingress receipts. See [the adapter README](../docs/features/34-http-ingress.md).
- First-party providers and Host share the bounded `PinnedClientPool` from `flektor-contracts`'s
  optional `http-egress` feature. Clients are keyed by hostname, port, and the authorized address
  set; DNS names without pins fail closed. Metadata is bounded to 16 hosts and 32 addresses per
  host; the client pool holds up to 64 entries for 60 seconds.

The package does not own workflow document semantics, provider-specific HTTP/S3 request behavior,
public plugin contracts, or engine wire services. Those belong to Core, connector, plugin API,
provider, and protocol modules respectively. The private `flektor-hosting-testkit` package owns
provider fault fixtures; the SDK keeps its public `flektor_sdk::testing::providers` reexport while
provider packages depend directly on the testkit package.

## Invariants

The hidden metadata-only verified-package builder path composes selected descriptors and pins.
The SDK startup path supplies fully staged verified factories to this
Host before construction. Host-owned plugin sidecars are supervised as lifecycle resources, and
`HostPluginStatusProvider` supplies a bounded, secret-free status snapshot.

Each Host listener has an accept-time connection budget (1,024 by default), and the current count is
included in Host status. Listener budgets reject new connections without closing established worker
streams. The Host also observes durable outbox count and oldest age: prolonged backlog warns and
pauses only new starts, while running executions and accepted obligations continue. See
[CAP-00](../docs/RFC/RFC-CAP-00-resource-limits-and-backlog-policy.md) and the
[resource policy](../docs/features/28-limitations-and-absent-capabilities.md#resource-and-backlog-policy).

Remote backend adapters are supplied through the existing Host PortBridge input. The Rust adapter
owner exposes `PortBridgeRouter` to route a bounded set of authenticated service transports by
their declared port bindings; requests stay whole and atomic groups cannot span services. Host
readiness checks each service's provider, contract, schema, capability, limit, and dependency
declarations. The owning service remains responsible for its transaction behavior. Host shutdown
closes client transports within its deadline but does not terminate remote services. Local backend process launch and
mixed in-process/remote profile composition are not provided by the Host yet.

CDC and ETL coordination must preserve monotonic positions, fencing tokens, batch identity,
idempotent commits, checkpoint recovery, retention-gap behavior, and dead-letter accounting.
Durable CDC control stages its candidate snapshot and journal before the state-store CAS, then
publishes the transition only after persistence succeeds; lease epochs fail on integer exhaustion
instead of saturating and accidentally reusing a fencing value.
Service sessions must preserve pinned protocol and deployment identity, command fingerprints,
contiguous journal indexes, notification ordering, bounded payloads/journals, and legal phase
transitions.

Request types validate their own host contract. For example, SQL queries require positive bounded
row, byte, and timeout limits, and load receipts use canonical lowercase `sha256:` schema
fingerprints. Do not duplicate these checks in a caller.

`data_plane::capability` converts neutral JSON capability inputs into typed host requests and
preserves invocation identity, metadata, secret handles, and resource references. A product host
implements `DataPlaneCapabilityBackend` by wiring these requests to `EtlCoordinator`,
`CdcStateCoordinator`, `DurableConsumer`, its durable ledger, artifact store, and SQL/CDC ports.
The bridge never resolves or returns secret values.

Module-specific `JournalError` and `ServiceError` values remain typed. Data-plane failures that
cross into core use structured `CoreError` classifications.

## Concurrency and performance

The crate uses Tokio and asynchronous ports. Preserve cancellation, timeout behavior, and
idempotency when moving work between sessions. Do not hold a synchronous lock across `.await` or
replace bounded flow control with an unbounded queue.

Journals, CDC windows, ETL batches, payload framing, and artifact movement are scale-sensitive.
Prefer references or streaming artifacts to repeated serialization and large in-memory copies.

## Extending and testing

Add a host capability to `ports` only when it is shared operational support. Put durable
coordination in `data_plane` or `service_invoker`, keep provider adapter lifecycle in
`capability_bridge`, and keep concrete external-I/O provider access in
`connectors/<connector>/provider/`.

Focused tests live beside each module; cross-component data-plane tests are in
`src/data_plane/tests.rs`.

Provider tests verify the Host reservation contract and provider-specific lifecycle using bounded
fixtures. The fault harness can start loopback/remote fixtures and manage a child process with
explicit termination and reaping; it is test support, not a production sandbox.

Focused pool tests can run from the SDK package, for example:

```sh
cargo test -p flektor-sdk --features protocol,http,s3 --lib pinned --locked
```

## Related documentation

- [Repository architecture](../ARCHITECTURE.md)
- [Core engine](../engine/README.md)
- [Transport crate](../transport/README.md)
- [Scripts](../scripts/README.md)
