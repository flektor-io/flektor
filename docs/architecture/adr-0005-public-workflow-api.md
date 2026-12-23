# ADR 0005: One small versioned contract for remote workflow calls

**Status:** Proposed in December 2026. It needs contract review before any schema or generated code
exists. RFC [SDK-14](../RFC/RFC-SDK-14-public-control-api.md) asked for this decision.

## Decision

Add one versioned `WorkflowService` under `contracts/`, next to `EngineService`. The first version has
four operations: negotiate, start, get status, and take result. gRPC and an HTTP/JSON mapping call the
same Host handlers, and an OpenAPI document is generated from that mapping.

`ControlService` stays private. The SDKs keep using it, and no released operation is removed. A client
that is not one of the SDKs has no supported wire contract until this service is reviewed and released.

## Lifecycle operations today

All of them have a Host handler and a permission in the
[authorization inventory](../security/control-authorization.md).

| Operation | Current RPC | Class |
| --- | --- | --- |
| Negotiation | `EngineService/Negotiate` for engines; `ControlService/GetInfo` for control | Needs a public contract; first version |
| Start | `StartExecution` | Needs a public contract; first version |
| Status | `GetExecution`, `GetPendingExecutionStatus` | Needs a public contract; first version |
| Result | `TakeExecutionResult` | Needs a public contract; first version |
| Run | None. The SDKs subscribe to the result, then start | Client composition, not an operation |
| Registration and validation | `RegisterGraphWorkflow`, `ValidateGraphWorkflow` | Later; supported through the SDKs |
| Cancellation | `SubmitControl` | Later; it must not expose the other control commands |
| Signal, query, update | `SendSignal`, `QueryExecution`, `SubmitUpdate` | Later; supported through the SDKs |
| Watch | `WatchExecution` | Later; stream resume rules need their own review |
| Batches, migration, repin, archive, capture, host status | Their own RPCs | Administrative; not part of this contract |

## Start

- The scope has an organization, a project, and an environment. The Host checks `workflow.start` for it.
- An idempotency key is required. The Host derives the execution from the workflow, the project, and the
  key. The same key and the same request return the original execution. The same key with another request
  fails with `IDEMPOTENCY_CONFLICT`.
- After a lost response, the client sends the same start again with the same key.
- `ControlService` also accepts an execution ID without a key. In that form a repeated start returns the
  existing execution and does not compare the input. The public contract does not offer it.
- The response should say if the execution is new or already existed. `StartExecutionResponse` does not
  carry this today.

## Result

`TakeExecutionResult` delivers once and the subscription lives in the memory of one Host. The public
operation keeps the word "take" and must not look like a repeatable read. It returns these cases
separately:

| Case | Behavior today | Needed |
| --- | --- | --- |
| Pending | The call waits while the execution runs | A bounded wait that returns a pending state |
| Never started | `NotFound` when the reservation window ends | Its own code |
| Reservation expired | `NotFound` | Its own code |
| Already taken, or purged | `NotFound` | Its own code, or one documented code for both |
| Second subscriber | `Conflict` | Keep |
| Another Host owns the execution | The wait does not end while it runs | Route to the owner, or fail with a clear code |

With PostgreSQL, a client that loses a result can still read the status. In memory, the result is lost
with the process. The [production guide](../guides/production.md#choose-an-execution-profile)
describes both profiles.

## Rules for the contract

- Errors use the existing structured envelope and codes in both transports.
- Payload limits, deadlines, and cancellation are those of the Host. Cancelling a call never cancels an
  execution.
- Field numbers, names, and digests follow
  [feature 24](../features/24-versioning-compatibility-and-contracts.md).

## Before it can be released

1. Contract review of this record.
2. Handlers that tell the result cases apart, and a decision for more than one Host.
3. Positive and negative fixtures, then code generation.
4. The same fixtures through Rust, TypeScript, and an independent wire client.
5. The server profile of [ADR 0004](adr-0004-server-product.md), so that a remote client has a Host.
