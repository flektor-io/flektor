<a id="entidades-eventos-y-authoring-rust"></a>
# Entities, events, and Rust authoring

<a id="alcance"></a>
## Scope

This capability is implemented in Rust. `EntityDefinition` is an artifact independent of
`WorkflowDocument`; it declares `Command` or `Query` handlers, computes a canonical digest, and is
registered by scope, version, and selector. `Command` implies exclusive access, while `Query` uses
shared read-only access.

Verified source paths:

- `engine/host-api/src/domain/entity.rs`: definitions, handlers, digests, registration, and resolution.
- `engine/host-api/src/ports/entity.rs`: registration, invocation, and language-neutral handlers.
- `engine/host-api/src/entity/command.rs`: inbox, commands, leases, completion, and outbox.
- `engine/runtime/src/entity/invoke.rs`: invocation, renewal, fencing, retries, panic containment,
  and command runner.
- `engine/runtime/src/entity/in_memory.rs`: local testkit adapter.
- `hosting/src/host/product/mod.rs`: registration, invocation, queries, and command draining.
- `sdk/rust/src/authoring/mod.rs`: public builders for entities, targets, and source bindings.

The in-memory inbox indexes non-terminal commands per entity for claim, capacity, and statistics
queries. It retains terminal commands and receipts for deduplication. Pending outbox events also
have in-memory event-to-entity and non-empty-entity indexes, which are updated with the entity
state under a fixed lock order.

<a id="ciclo-de-un-comando"></a>
## Command lifecycle

```text
EntityTarget
    ↓
EntityInboxPort::enqueue
    ↓
lock + fencing + claim(command_id)
    ↓
EntityHandlerPort::invoke
    ↓
EntityInboxPort::complete
    ├── state revision
    ├── terminal receipt
    └── command outbox
```

A retry preserves `command_id`, returns it to pending, and does not reapply a terminal mutation. A
command may declare `expiresAt`; when it expires, it is marked failed with `DEADLINE_EXPIRED` and
cannot execute or complete a mutation. Lease expiry allows another worker to claim the command.
Queries do not acquire an exclusive lock, write state, or produce outbox events.

<a id="ingress-neutral"></a>
## Neutral ingress

The event flow is `RuntimeEventSource → IngressEnvelope → SourceBinding`. The first source is
`ReferenceEventSource`, which is local and provider-neutral. `SourceBindingTarget::EntityCommand`
evaluates the key against the envelope, derives a stable command ID from the delivery ID, and sends
the payload to the exclusive handler. Kafka, HTTP, Slack, Stripe, and other providers remain
outside the core.

<a id="api-publica-rust-y-typescript"></a>
<a id="api-pública-rust-y-typescript"></a>
## Public Rust and TypeScript APIs

`flektor-sdk` exposes typed builders and the runtime types needed to register a Rust handler.
`EntityHandlerPort` keeps the handler separate from the engine. The TypeScript SDK exposes only port
types, manifests, and transport; semantic validation, planning, locks, and deduplication are in Rust.

<a id="ejemplos"></a>
## Examples

Native Rust authoring examples (retry/delay, Inventory, saga, waits/source bindings, and
batching/rate limiting) live in `apps/playground/src/scenarios/native_authoring.rs`. The playground
exercises them as `scn-1207-native-entity-event-authoring` and
`scn-1107-entity-command-idempotency`, using only the public `flektor-sdk` surface. Contract and
runtime tests live beside their owning crates.

<a id="estado"></a>
## Status

Available as a workspace-integrated capability, with in-memory and remote PortBridge adapters.
Production persistence and concrete providers remain the responsibility of the Host's ports and
adapters.

<a id="authoring-code"></a>
## Code authoring

The Code model and helpers are separate from the Graph entity/event catalog. They are documented
separately, along with their optional feature, registration contract, context, macro, and
relationship to `WorkflowRef`, in [31: Code extension](31-code-extension.md).
