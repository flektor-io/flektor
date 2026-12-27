# ADR 0005: One small versioned contract for remote workflow calls

**Status:** Accepted by the owner on 2026-12-23. The first version is implemented and incubating. RFC
[SDK-14](../RFC/RFC-SDK-14-public-control-api.md) asked for this decision.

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
- The workflow version is required. The execution is also derived from the version, so a selector such as
  "latest" could start a second execution when the client sends the same start again.
- `created` says if the execution is new or already existed.

## Result

`TakeExecutionResult` delivers once and the subscription lives in the memory of one Host. The public
operation keeps the word "take" and must not look like a repeatable read. The private RPC keeps its
behavior; `TakeWorkflowResult` returns these cases separately:

| Case | `TakeExecutionResult` | `TakeWorkflowResult` |
| --- | --- | --- |
| Pending | The call waits while the execution runs | A wait of at most 30 seconds, then `pending` |
| Never started | `NotFound` when the reservation window ends | `EXECUTION_NOT_FOUND` |
| Retention ended, or the execution was purged | `NotFound` | `EXECUTION_RESULT_EXPIRED` |
| Already taken | `NotFound` | `EXECUTION_RESULT_CONSUMED` |
| Second subscriber | `Conflict` | `EXECUTION_CONFLICT` |
| Another Host accepted the start | The wait does not end while it runs | `EXECUTION_RESULT_NOT_OWNED`; no routing |

The Host keeps a small state for each start that it accepted through the public API, without the result.
It is lost when the Host restarts, and then the answer is `EXECUTION_RESULT_NOT_OWNED`. The number of
results that can still be delivered has a limit, checked before the execution is created. Old states of
delivered and expired results are forgotten first; after that, the answer for them is also
`EXECUTION_RESULT_NOT_OWNED`.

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

Done: handlers for every result case, shared fixtures, generated bindings, an OpenAPI document, and the
same scenarios through Rust, TypeScript, and an independent Python client.

The server profile of [ADR 0004](adr-0004-server-product.md) serves it outside loopback, and a test starts,
repeats, and reads an execution on two durable servers. Pending: the shared scenarios against a durable Host.
When the API is released, its protobuf file enters the
compatibility baseline and its support ring changes from incubating.
