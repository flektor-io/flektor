# Binding decisions for Flektor 0.2.0

[Plan](../implementation-0.2.0.md) · [Work orders](pull-requests/README.md) · [Verification](test-matrices/acceptance.md)

This is the decision record for all 64 changes. It fixes the implementation target, without
claiming the target is already shipped. Use the pinned main revision in the plan. Record later changes separately. Existing contracts govern
backward compatibility. For additions use this record and the referenced specifications before
illustrative snippets. Keep the existing serialized form unless a work order explicitly owns
an additive change. If an implementation cannot preserve a stable surface, ship the compatible
companion API and retain the old entry point. Never suppress compatibility gates.

## Release and ownership

12A freezes the additive minor release baseline. Keep contract version 1.0.0,
package target 0.2.0, existing defaults, supported targets, permissions and owner control of publication. RFC 0030 expands the package inventory.
Preserve operator identities, canonical bytes and previous workflow semantics. For additions
regenerate derived artifacts from source. Never edit generated files. Record all newly computed
digests before negotiating peers. Use the previous **published** writer for the final gate.
A provisional run can unblock development but cannot substitute for that gate.
12B owns a single case manifest. Each change supplies its own implementation evidence.
29A packages once per target and 29B checks those exact artifacts. Release, merge, tags and
publication remain owner actions. A missing gate blocks the release rather than changing scope.

## Typed execution

27A adds the methods in the [Rust](contracts/rust-api.md) and [TS](contracts/typescript-api.md)
specifications. Never add a required scope field to ExecutionResult. Remove the proposed free
decode method. TypedWorkflow captures the actual scoped worker, immutable registration, workflow
ID, version and digest. Never resolve a tag again on run. Verify that the registration belongs
to this session before creating a handle. A returned TypedHandle owns the raw handle and the
binding created by start. No public constructor, cast from a result or cross-session cache.
Use the bound worker for every request. Validate returned workflow ID and version, execution
and run against the authoritative handle. Treat mismatch as ENGINE_INVALID_RESPONSE before
decoding. An unscoped result cannot establish provenance. A TS caller may inspect raw metadata
but changing it cannot change the private binding. Use immutable internal snapshots.

Use the existing raw start and result machinery, including deadlines, delivery reservation and
single-consumption behavior. Raw and typed result() share that reservation. Closing releases
local interest. It never issues Control. A conversion error does not authorize another start.
run is start plus result plus guaranteed local release. A typed start accepts the same options
as the corresponding raw start. A rejected input causes zero starts. Do not attach session
state or trusted IDs to user-controlled payloads.

| Raw observation | Wrapper outcome | Output codec calls |
| --- | --- | --- |
| succeeded or completed with output | succeeded, preserve original status on raw path | 1 |
| success with explicit null | decode null, including Rust Option and TS nullable schemas | 1 |
| success with absent output | ENGINE_INVALID_RESPONSE with phase output | 0 |
| success with incompatible output | ENGINE_INVALID_RESPONSE with safe path, no automatic replay | 1 |
| failed, cancelled, terminated, compensated, short_circuited | preserve non-success and cause | 0 |
| running, pausing, paused, compensating, unknown in a final result | ENGINE_INVALID_RESPONSE, preserve original diagnostic status | 0 |

The [status owner](../../../sdk/rust/src/client/execution_status.generated.rs) defines completed
as legacy success. Normalize only on the wrapper. Preserve presence before loss of information
in Option or undefined. Use the original response member or payload-presence bit in the private
decoder. If transport lacks presence, report missing. Never fabricate null. Rust require_success
returns the structured failure when present. For a non-success without a cause use the existing
SDK execution failure envelope with the original terminal status as safe detail. In TS use
the outcome discriminant. Both input encoders reject non-JSON, non-finite values and integers
outside the safe JS range before lossy conversion. Accept exact large values only as explicit
schema strings. For Rust add a checked serde serializer visitor before serde_json can convert
non-finite values to null. No implicit stringification. Do not change the raw JSON entry points.

## Session, transport and effects

- 14A adds TypeScript `StartOptions.definitionLoadTimeoutMs?: number`, validated as an integer from
  1 through 30,000 ms; omission means 30,000 ms. Each waiter starts its own timer when attached.
  `timeoutMs` remains the workflow timeout override and is never reused as the load-wait deadline.
  Each shared generation has a fixed 30,000 ms ceiling from creation. A waiter timeout rejects only
  that waiter with retryable `FLEKTOR.HOST.WORKFLOW_LOAD_FAILED`; its `signal` rejects it with
  `CANCELLED`. Last departure, session close or the generation ceiling retires and aborts the shared
  generation. Remove only the identical entry. Ignore late loader results from a retired generation,
  and let a replacement generation start before the old application promise settles. Closing any
  `withScope` view closes the shared logical session once, settles accepted waiters, and rejects new
  starts with `RUNTIME_CLOSED`. Resolve abort/completion races by the first settled waiter state.
  Allow one post-registration retry. 14B preserves the two historical consumed codes. Set the Rust
  classifier only on an actual consumed reservation, never by broad code.
- 15A accepts fieldless names already supported by the owner and exactly one valid JSON action.
  Preserve extension validation. 15B takes the caller command ID or generates it once per
  logical call, records the selected revision and reason, then uses the same encoder and receipt
  path. 15C and 20B use distinct command namespaces. Never resend writes automatically after
  outcome_unknown. Return the original receipt or the safe recovery key to the caller.
- 16A delegates to scoped worker artifacts. 16B uses 1 MiB whole-read chunks with an 8 MiB
  range ceiling, checked offsets and exact decoded lengths. Fail on the first mismatch.
  16C streams on demand with one outstanding chunk and one cleanup owner.
- 17A accepts a single spelling of structural keys. Reject two aliases even when equal. Treat
  user input keys as opaque. 17B provides synchronous callbacks only in the strict helper.
  Item and accumulator bindings use lexical frames with innermost binding winning. Restore
  the previous frame on return or error. Keep secret access unavailable. 17C compares ordered
  calls under a fixed clock. No persisted document rewriting or widened kernel capabilities.
- 18A waits for iterator acquisition before opened. 18B uses the [policy table](contracts/adapter-composition.md).
  18C borrows caller instances by default. Explicit ownership transfer uses an SDK resource
  registration, unique by instance. Use one Host shutdown deadline for all teardown. Signal
  cancellation first, attempt remaining closes after failure and retain the primary error.
- 19A–C require [atomic durable adapters](contracts/durability.md). 20A–C use the scoped
  migration fixture and copied databases. 21A–B enforce the existing due condition at equality
  for an awaiting task. Never override an already committed terminal decision. Use the
  [execution oracle](contracts/execution-guarantees.md) on both orderings.
- 22D–F and 22I–K use [explicit startup activation](contracts/postgres.md#activation-and-client-signatures).
  23A adds facade adapters to existing RPCs and 23B asserts grants separately from availability.
  26A keeps legacy runtime behavior and adds an exact [category projection](contracts/error-model.md).
  26B forbids raw bodies in diagnostics. 27B compiles consumers under clean paths.
  28A–B use the existing fixed budgets. A repeatable median increase above 10 percent in all
  three pairs blocks acceptance until corrected or shown to be a mismatched measurement and
  remeasured. Never run a soak campaign for these PRs.

## Connector distribution boundary

[RFC 0030](../0030-connectors-from-package-registries.md) adopts the registry proposal with
owner signature **and** verified registry provenance for official binaries. Use the four
built-in names without installation. Enable the other eleven only through explicit verified
selection. Preserve legacy and private plugins. Keep broker support, messaging operations
and package source independent. 24B builds the optional Kafka profile only on proven targets.
Missing support returns a capability error with the explicit remote option. 30A can start
after 12B. 30I blocks 29A. No registry credentials are needed to implement or rehearse locally.
