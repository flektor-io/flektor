# RFC SDK-15 · Stage independent clients and remote workers

**Partially implemented · P3 · SDK maintainers and worker protocol owners**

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

## Implementation record

Recorded on 2026-12-23. This covers the first task only. No package, public contract, or SDK changed.

### What exists

- [`scenarios.json`](../../scripts/conformance/clients/scenarios.json) states the call and the expected
  result of 11 scenarios. It uses the shared order workflow and names no language.
- [`remote_client.py`](../../scripts/conformance/clients/remote_client.py) runs them with the Python
  standard library over the Connect JSON gateway. It has a scope, negotiation, start, result, timeout,
  and error mapping.

### Results

The pilot ran against a release build of `flektor-server` in memory mode, in a Linux container without
a network and without a Flektor SDK or native package. All 11 scenarios passed.

| Criterion | Scenario | Observed |
| --- | --- | --- |
| Success | `order` | Exact output |
| Exact JSON | `exact-64-bit-integer`, `unicode-and-null` | 9007199254740993, `null`, and text are preserved |
| Capability and version mismatch | `incompatible-contract`, `unsupported-operation` | `CONTRACT_INCOMPATIBLE`, `not_found` |
| Permission failure | `wrong-token`, `other-organization` | `unauthenticated`, `AUTHORIZATION_DENIED` |
| Retry conflict | `retry-conflict` | `IDEMPOTENCY_CONFLICT` |
| Dropped response | `dropped-response` | The repeated start returns one execution |
| Invalid payload | `invalid-payload` | `invalid_argument` |
| Shutdown | Server stopped, then the command repeated | `TRANSPORT_UNAVAILABLE`, exit code 1 |

`dropped-response` closes the connection without reading the answer. It does not prove that the server
had already accepted the first start.

### Findings for the SDK-14 contract

- A start with `collectResult` needs an execution ID chosen by the client, and it waits up to 15 seconds
  until a `TakeExecutionResult` call for that ID is open. A client that starts first and then asks for the
  result blocks. The public contract must state this order or remove the need for it.
- Error codes come from two places: the `flektor-error-bin` header when it is present, and the Connect
  code in the body otherwise. The first is a stable Flektor code; the second is a transport code.

### Pending

- **Durable mode.** `flektor-server` has only a memory profile until the decision in
  [ADR 0004](../architecture/adr-0004-server-product.md) is accepted, so the second mode was not run.
- **Generated wire types.** SDK-14 now has the reviewed contract, and an independent Python client passes
  its shared scenarios. This pilot still uses the private service and writes its requests by hand.
- **Timestamps and bytes.** No scenario covers them yet. The scenarios of SDK-14 cover a cancelled wait.
- **Go client and workers.** They were not started. The RFC places them after the support decision.
- **Automation.** No CI job starts a server for this command.
