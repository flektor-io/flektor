# RFC SDK-14 · Specify a public cross-language workflow API

**Implemented; release pending · P1 · Contracts, Host transport and SDK owners**

## Context and problem

Flektor applications register workflows, start executions and obtain results. The
[versioned EngineService](../../contracts/1.0.0/proto/flektor_engine_v1.proto) includes
invocation, negotiation, streams and worker activation. StartExecution and
TakeExecutionResult appear in [ControlService](../../transport/proto/flektor_control_v1.proto),
which [transport ownership](../../transport/README.md) classifies as private. Generating
bindings from every internal service would couple external clients to unsupported behavior.

## Starting point and prerequisites

**First task** — Classify the lifecycle operations against current protocols.

- Use the decision on engine versus management responsibilities from [PLATFORM-01](RFC-PLATFORM-01-engine-platform-boundary.md).
- Use the tested mode and recovery matrix from [DEPLOY-04](RFC-DEPLOY-04-execution-matrix.md).
- Use the target-specific release and availability matrix from [RELEASE-01](RFC-RELEASE-01-version-availability.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Map registration, validation, start, run, status, result, cancellation, signal and
   watch to existing Host handlers. For each classify supported now, needs a public
   contract, unsupported in this mode, or administrative. Keep privileged operations
   separate. Limit the first candidate to negotiation, start, status and result.
2. Write a decision record for one canonical versioned contract and a thin HTTP/JSON
   mapping alongside gRPC. Propose OpenAPI generation from that mapping. Preserve field
   numbers, operation permissions, scoped IDs, structured error codes, payload bounds,
   deadlines and cancellation. Define absent, expired, already consumed and pending
   results separately. Never silently convert destructive take into repeatable read.
3. Specify identical-key retries, conflicting fingerprints and unknown outcomes after
   disconnect. Define how a volatile result reaches its owning process. Route both
   transports through the same owner. Keep private methods private by default.
4. After contract review, add positive and negative fixtures before code generation.
   Version changes follow [feature 24](../features/24-versioning-compatibility-and-contracts.md).

## Acceptance criteria

Run the same fixtures through Rust, TypeScript and an independent wire client. Verify
negotiation failure, cross-scope rejection, duplicate starts, malformed data, lost
responses, expired reservations, unsupported modes and stream cancellation. Compare
error envelopes and side effects. Require a documented compatibility and rollout matrix.

## Scope and rollback

Ship the reviewed specification separately from enabling listeners. Keep existing SDKs
functional. Defer SSE, generic administration and any endpoint whose ownership or retry
semantics remain unresolved. Never remove a released operation by toggling a prototype.

## Verification and handoff

Use clean packaged consumers and the affected SDK test suites. For Rust changes run
`bash ./scripts/check.sh fast <package>` and focused tests. Run API, contracts and
generated suites as applicable. Verify TypeScript declarations and actual runtime use.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record (December 2026)

Initial state: every lifecycle operation has a Host handler, but only in the private ControlService. The
prerequisites are done: PLATFORM-01 and RELEASE-01 have their records, and DEPLOY-04 has its matrix.

[ADR 0005](../architecture/adr-0005-public-workflow-api.md) covers items 1 to 3 of the proposed work. It
classifies the operations, limits the first version to negotiation, start, status, and result, and states
the retry rules. The review of the code found three facts that the contract must address:

- `NotFound` covers a start that never happened, an expired reservation, and a result that was taken.
- A start with an execution ID and without a key returns the existing execution without comparing the
  input. With a key, another input fails with `IDEMPOTENCY_CONFLICT`.
- The start response does not say whether the execution is new.

Blocker: item 4 and the acceptance criteria need the contract review that this RFC asks for. No schema,
fixture, listener, or generated code was added, and no code changed. No test was run for this record.

### Contract review, 2026-12-23

The owner accepted ADR 0005 with its four operations. In the first version, a result request for an execution
that another Host owns fails with its own code; the Host does not route it. Handlers, fixtures, and generated
code were not started at that point.

### Implementation, 2026-12-23

- **Contract.** `flektor.api.v1.WorkflowService` in
  [flektor_workflow_api_v1.proto](../../contracts/1.0.0/proto/flektor_workflow_api_v1.proto), and an
  [OpenAPI document](../../contracts/1.0.0/openapi/flektor_workflow_api_v1.json) generated from it. Three new
  error codes: `EXECUTION_RESULT_CONSUMED`, `EXECUTION_RESULT_EXPIRED`, and `EXECUTION_RESULT_NOT_OWNED`.
- **Host.** Both transports call the same handlers in `hosting/src/embedded_host/control/workflow_api.rs`.
  `ControlService`, the SDKs, and their behavior do not change.
- **Listener.** Off by default. Only `flektor-server --workflow-api` serves it.
- **Reference.** [Feature 19](../features/19-protocols-and-communication.md#public-workflow-api).

| Criterion | Evidence | Result |
| --- | --- | --- |
| Rust client | `apps/cli/tests/workflow_api.rs` | 13 scenarios over gRPC and 14 over HTTP/JSON passed |
| TypeScript client | `workflow-api-conformance.ts` with generated bindings | 13 scenarios passed |
| Independent wire client | `workflow_api.py`, Python standard library | 14 scenarios passed |
| Same error envelopes | The Rust test compares both transports without message and execution ID | Equal |
| Negotiation, scope, duplicates, malformed data, lost response, expiry, unsupported mode, cancelled wait | Scenarios of the fixture | Passed in the three clients |
| A result of another Host, the limit of open results, credentials | Host tests in `workflow_api.rs` | Passed |

The scenario `unknown-json-field` exists only in JSON, so the typed clients skip it. This API has no stream;
the cancellation scenario cancels a result wait, and the next request still receives the result.

Compatibility and rollout:

| Client | Host without the option, or older | Host with the API | Later Host with version 2 |
| --- | --- | --- | --- |
| Flektor SDKs | No change; they use the private control service | No change | No change |
| Client of version 1 | `CAPABILITY_UNAVAILABLE` over HTTP, `UNIMPLEMENTED` over gRPC | Works | `Negotiate` succeeds only if the Host still serves version 1 |

To roll out, start one Host with the option, run the scenarios, and then add clients. To roll back, start the
Host without the option; executions continue, and results that nobody took stay readable only as status.

Not verified: a durable Host, two Hosts with one database, and a listener outside loopback. The scenario for
another Host uses a start through the private service on the same Host, which gives the same state. The
clients ran from the repository, not from clean packages, because no released package contains this API.
