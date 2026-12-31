# Composition and preflight

[Guide](../README.md) · [Rust checks](../../../../sdk/rust/src/host/sections.rs) · [TS selector](../../../../sdk/typescript/packages/sdk/src/adapter-sections.ts)

The first two selection columns refer to a managed Host. Remote always means the server owner
configures the backend. Connecting only supplies scope, endpoint and credentials. A stateless
storage policy and a packaged stateless binary are distinct. Identity and secrets may still
require a service binary even when state is volatile.

| Section | Stateless storage | PostgreSQL storage | Rust feature / managed capability | Remote assertion |
| --- | --- | --- | --- | --- |
| durability | omit or stateless | connection required | postgres / service | check effective store |
| secrets | allowed | allowed | vault / adapter-vault | expired ref fails safely |
| identity | allowed | allowed | identity-oidc / adapter-oidc | deny wrong issuer or audience |
| coordination | reject | scoped namespace, TLS off loopback | redis / adapter-redis | two Hosts share policy |
| jobQueue | reject | paired consumer and durable intent | kafka / adapter-kafka | redelivery preserves intent |
| eventSources | empty only | unique sources, events and quarantine when used | kafka / adapter-kafka | resume committed cursor |
| objectStorage | reject | select artifacts for manifests | s3 / adapter-s3 | pinned read survives restart |
| httpIngress | reject | scoped routes, events for durable ingestion | server + postgres / adapter-http-ingress | wrong signature rejected |
| businessAudit | reject | audit module for PostgreSQL sink | audit / adapter-audit | verify scoped query |
| visibility | reject | module plus key and scopes | postgres / no separate flag | query watermark and cursor |
| custom auxiliary | allowed if supported | explicit owner and fallback | runtime / bridge by operation | verify installed port |
| custom authority | volatile fixtures only | one owner per authority family | runtime / validated bundle | prove remote durability |

The nine section keys exclude durability and custom bundles. Empty sources do not select Kafka.
The universal profile cannot satisfy adapter-kafka. Require the verified optional build or direct
the user to a Kafka-enabled Host. Distinguish the messaging connector from job transport.

## Proposed validation order

1. Decode known keys with strict unknown-key diagnostics. Reject duplicate adapter names, invalid
   TLS settings, missing connection, passwordless Redis username and unknown operations. Accept
   secret references only where specified. Do not dereference during structural preflight.
2. Resolve base and module closure. Check escrow, visibility key and scope requirements. Compare
   the declared profile against the [port inventory](../inventories/ports.md). Refuse two owners
   for the same authority, a queue without its consumer or a missing durable commit primitive.
3. Compare selected capabilities with the actual binary manifest and negotiated server profile.
   Return ordered findings with path, code, required capability and supported alternative.
   Never print URLs, bearer values or secret paths. Stop before acquiring resources on any error.
4. At start, resolve secrets and verify actual provider health. Acquire storage, scoped services,
   sinks and dispatchers before intake. Publish readiness last. Stop intake, cancel streams,
   drain bounded work and release successful acquisitions in reverse order on failure or close.

## Custom provider contract

Use the public SDK port names and their descriptors. A remote descriptor contains endpoint,
optional token, timeoutMs and failurePolicy. Validate transport and deadlines before connecting.
Use an identity map for shared resources. The SDK owns objects it creates. Borrow caller objects
unless ownership was explicitly transferred. Close once even if several ports share the object.

| Fault | failHost | rejectAdmission | useDefault |
| --- | --- | --- | --- |
| Required durable authority absent | unready | refuse durable activation | reject selection |
| Replaceable auxiliary unavailable before open | unready | reject affected new work | substitute once if equivalent |
| Ambiguous write or stream already opened | surface original failure | surface original failure | no substitution |
| Best-effort sink explicitly selected | count dropped events under the sink contract | same | same |

Run each section alone and with its prerequisites, every pair sharing a store, then all sections
on a capable Host. Remove one prerequisite per negative run. Compare effective configuration
and ordered teardown traces from Rust, TS in-process, TS child process and remote observers.
