# RFC SDK-15 · Stage independent clients and remote workers

**Proposed · P3 · SDK maintainers and worker protocol owners**

## Context and problem

Rust owns Flektor execution semantics. Today [the SDK overview](../../sdk/README.md)
describes Rust and TypeScript consumers. A remote client requests work from a Host.
A worker accepts leased activations and returns results. [Worker activation](../features/20-host-workers-and-remote-execution.md)
binds work to an incarnation, session, attempt, lease token and fence. Worker support
therefore requires more than a generated request library.

## Starting point and prerequisites

**First task** — Build an independent client conformance fixture.

- Use the reviewed public wire contract and conformance fixtures from [SDK-14](RFC-SDK-14-public-control-api.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Use the approved public lifecycle contract for a small Python client pilot. Validate
   language priority against demand before committing to distribution. Implement typed
   scope, negotiation, start, result, timeout and close. Generate wire types from approved
   inputs. Handwrite only the idiomatic lifecycle and error mapping.
2. Build a language-neutral fixture runner using the shared order workflow. Record
   negotiated capabilities and exact JSON, error code and retry semantics. Explicitly
   preserve 64-bit values, timestamps, absent fields, bytes and cancellation behavior.
3. Add a Go client only after the pilot defines an affordable support matrix. Compare
   async cancellation, offline installation and stable API naming. Keep Java and .NET
   as demand-driven follow-ups.
4. Prototype workers separately over [WorkerActivation](../../contracts/1.0.0/proto/flektor_engine_v1.proto).
   Define bounded credits, reconnect manifests, heartbeat, token renewal, stale completion
   rejection, cancellation and drain. Keep the interpreter in Rust.

## Acceptance criteria

Run clients without native Host packages against authenticated test Hosts in both modes.
Compare success, permission failure, retry conflict, unsupported capability, invalid
payload, dropped response and shutdown. For workers simulate reconnection, stale fences,
duplicate completion and bounded queues. Label client and worker support independently.

## Scope and rollback

Keep prototypes private until a package owner, release policy and compatibility suite
exist. Defer native embedding and custom FFIs. An unsuccessful pilot must leave the
public protocol and existing SDKs unchanged.

## Verification and handoff

Use clean packaged consumers and the affected SDK test suites. For Rust changes run
`bash ./scripts/check.sh fast <package>` and focused tests. Run API, contracts and
generated suites as applicable. Verify TypeScript declarations and actual runtime use.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
