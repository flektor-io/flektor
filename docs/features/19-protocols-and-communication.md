<a id="protocolos-y-comunicación"></a>
# Protocols and communication

<a id="resumen"></a>
## Summary

`flektor-transport` is private: it compiles versioned protobuf contracts and the private protocols
in `transport/proto`, translates between wire and Core, and serves gRPC and Connect. The
`flektor-engine-host` process is composed in `apps/loopback/src/bin`; in-process Host composition lives
in `hosting`. None of these layers owns workflow semantics.

<a id="contratos-y-flujo"></a>
## Contracts and flow

The `engine_service`, `engine_worker`, `execution_client`, `control`, and `port_bridge` modules
cover service, activations, remote client, control, and ports. The HTTP resolver with egress lives
in `hosting/src/remote_definition.rs`; the server process is composed in `apps/loopback/src/bin`.
Protocols preserve package/service names, field numbers/semantics, versions, digests, limits,
credits, ordering, trace/identity, and cancellation. Generated protobuf in `OUT_DIR` is not edited.

`EngineService/Negotiate` announces `deterministic-feature-decisions-v1` with the digest and the
semantic-decision catalog's key/type list. The initial catalog is empty, and its digest is generated
from `contracts/1.0.0/feature-decisions.json`. `ControlService/StartExecution` requires the full
canonical JSON snapshot in new field 11; existing 1.0 fields are not renumbered.

Large blob transfers negotiate `blob.reference.v1` before moving bytes. When no shared reference is
available, `blob.transfer.stream.v1` uses bidirectional `TransferBlob`, while
`blob.transfer.unary.v1` supports Connect over HTTP/1.1. `blob.transfer.resume.v1` resumes from the
last contiguous ACK; sessions are identified by verified principal, transfer ID, direction, and
idempotency key, and identical duplicate chunks are idempotent. Public limits live in
`BlobOffloadConfig.transfer`: 256 KiB chunks, 4 MiB in flight, 16 MiB maximum transfer, 64 MiB
partial data, 64 sessions, a five-minute timeout, one-hour TTL, and three resumptions. Each limit
has normative validation. The receiver must publish a `BlobRef` only after verifying size, hash,
content type, and schema. Compression remains disabled.

Non-loopback requires `EngineAuthenticator`; identity/bearer travel as metadata and become
`VerifiedIdentity` only after verification. Port bridge and engine authentication are separate
boundaries. The adapter's `flektor.service.v1` uses a codec/frame with byte, journal, future-depth,
and fan-out limits.

`HostAdminService` uses its own bearer and listener in `flektor-engine-host`. Its additive
`SetAcceptedTokens.credential_scope` enum selects the independent `ADMIN` or `ENGINE` token window;
an omitted or unspecified value remains `ADMIN` for older clients. `GetAdminStatus` returns each
window's revision and overlap deadline without credential values. The current and next tokens
overlap for at most 24 hours. Source contract: `contracts/1.0.0/proto/flektor_admin_v1.proto`;
transport mapping and filter-before-verifier are in `hosting/src/transport_impl/engine_service/admin.rs`.

Capability providers use `CapabilityGrpcService::for_listener` when binding a listener: non-loopback
addresses require a token with at least 64 bytes, while loopback may omit it. The unauthenticated
`new` constructor is documented for loopback-only use. Worker command payloads are
not written to stderr, including when `FLEKTOR_GRAPH_NODE_DEBUG` is set; the engine protocol keeps
its existing wire contract. Evidence: `hosting/src/transport_impl/capability_service.rs`,
`hosting/src/transport_impl/engine_service.rs`, and `sdk/rust/tests/protocol/grpc.rs`.

Principal fields sent by a client are unverified claims: without an authenticator, the service
removes them before dispatching an operation. Streams validate sequence continuity, payload limits,
and checksums before advancing the cursor. The capability bridge preserves the same context
idempotency key during retries and cancels the provider future when the invocation is cancelled.
This logic lives in `hosting/src/transport_impl/engine_service.rs`,
`engine_worker.rs`, `port_bridge.rs`, and `hosting/src/support/host_support/capability_bridge.rs`.

`ControlService/WatchExecution` delivers cursor-based events through the Connect stream and the
HTTP gateway `GET /control/v1/watch/{execution_id}/{run_id}`. The HTTP route accepts `namespace`,
`environment`, `node_ids`, and `event_kinds`; `Last-Event-ID` resumes reading after the confirmed
cursor. The Host serializes `snapshot`, `timeline`, `command`, and `terminal` events as Server-Sent
Events and converts semantic stream errors into `error` events. Closing the HTTP response cancels
the consumer subscription.

## Public workflow API

`flektor.api.v1.WorkflowService` lets a client that is not a Flektor SDK start a registered workflow,
read its status, and take its result. It is incubating: a 1.x release can still change it, and it is not
in the frozen compatibility baseline. `ControlService` stays private.

`flektor-server` serves it only with `--workflow-api`, or with `workflowApi` in its
[profile](21-configuration-and-deployment.md#server-profile), over gRPC and over HTTP/JSON at
`POST /flektor.api.v1.WorkflowService/<Method>`. Without the option, both transports answer that the
service is not implemented.

| Method | Behavior |
| --- | --- |
| `Negotiate` | Fails with `CONTRACT_INCOMPATIBLE` or `CAPABILITY_UNAVAILABLE`; otherwise returns the limits of the Host |
| `StartWorkflow` | Needs a workflow version and an idempotency key. `created` is false when an earlier start made the execution |
| `GetWorkflowStatus` | Can be repeated and never consumes the result |
| `TakeWorkflowResult` | Waits up to `waitMs`, at most 30 seconds, and delivers a result once |

After a lost start response, send the same request with the same key. A result request separates these cases:

| Case | Answer | gRPC and HTTP status |
| --- | --- | --- |
| The execution has not finished | `pending` is true; nothing is consumed | `OK`, 200 |
| The result was already taken | `EXECUTION_RESULT_CONSUMED` | `ABORTED`, 409 |
| Nobody took it within `resultRetentionMs` | `EXECUTION_RESULT_EXPIRED` | `NOT_FOUND`, 404 |
| Another Host accepted the start, or this Host restarted | `EXECUTION_RESULT_NOT_OWNED` | `UNAVAILABLE`, 503 |
| Another request is waiting for it | `EXECUTION_CONFLICT` | `ABORTED`, 409 |
| The execution is not in the scope | `EXECUTION_NOT_FOUND` | `NOT_FOUND`, 404 |

If the connection breaks while the Host sends a result, that result counts as taken; read the status
instead. The Host tracks at most `sessions.maxResultSessions` results that it can still deliver. At the
limit it refuses a start with `RESOURCE_EXHAUSTED` before it creates the execution.

Every failure has the structured envelope in `flektor-error-bin`. The code, category, and phase are the
same in both transports; the message can differ and is not part of the contract. Sources:
`contracts/1.0.0/proto/flektor_workflow_api_v1.proto`, its generated OpenAPI document
`contracts/1.0.0/openapi/flektor_workflow_api_v1.json`, and
`hosting/src/embedded_host/control/workflow_api.rs`. The scenarios in
`contracts/1.0.0/fixtures/workflow-api-conformance.json` run through Rust, TypeScript, and Python clients.

## Historical archive control

The additive ControlService RPCs `QueryArchive`, `GetArchivedExecution`, and `RestoreArchive` are
separate from live `QueryExecutions` and snapshot introspection. Their REST routes are
`POST /control/v1/archive/query`, `POST /control/v1/archive/execution/get`, and
`POST /control/v1/archive/restore`; Connect JSON maps the same RPC names. Each request names an
organization, project, and environment scope. The Host requires a verified control identity, then
the archive authorization port checks `WorkflowRead` for query/detail and `WorkflowControl` for
restore. The response reports `source=archive`, archive age, and a restore receipt with its command
ID and duplicate status. Historical event payloads are redacted and returned only after manifest,
object digest, scope, and engine-semantics checks. Page size is capped at 100 and one detail read is
capped at 16 MiB. Purge and hold remain explicit exporter operations; this RPC family does not
publish destructive controls. Owners and focused transport tests are in
`transport/proto/flektor_control_v1.proto`, `hosting/src/transport_impl/engine_service/control.rs`,
`hosting/src/transport_impl/engine_service/control/rest.rs`, `hosting/src/transport_impl/connect_json/control_handlers.rs`,
and `hosting/src/archive_control.rs`.

## Protobuf and JSON scalar rules

Protobuf package names and field numbers are frozen wire contracts. Connect JSON encodes `int64`
and `uint64` values as decimal strings. A `google.protobuf.Struct` stores JSON numbers as IEEE 754
double, so represent exact integers only in the ECMAScript safe-integer range; send larger exact
integers as decimal strings. In a Struct object, an omitted key differs from a key whose value is
`null`; each operation defines what those values mean. See the [contract bundle policy](../../contracts/1.0.0/README.md#protobuf-compatibility-policy).

The Connect JSON gateway validates each request against the generated protobuf descriptors. It
accepts canonical lowerCamelCase field names, standard Base64 for `bytes`, enum names, and 64-bit
integers as decimal strings or safe JSON integers. It rejects unknown fields, alternate casing,
implicit or incomplete scopes, malformed scalar values, and out-of-range numbers with
`invalid_argument`. In `HostServer` and the CLI local host, the gateway calls the gRPC services of
its process directly, so pending result requests do not use streams of the gRPC listener. The
standalone `flektor-sdk-gateway` reuses one authenticated gRPC channel, and the stream limit of the
remote engine applies to all of its requests, including pending results. The Rust SDK retries a
refused connection up to six times over about 315 ms; it does not retry a request that may have
reached the Host. Host identity,
authorization, and scope policy remain in the Host service. Sources and focused tests are
`hosting/src/transport_impl/connect_json/proto_json.rs`, `hosting/src/transport_impl/connect_json.rs`, and
`hosting/src/transport_impl/connect_json/control_handlers.rs`.

`ControlService/ListTimeline` reads bounded event pages. Its page token binds the cursor to the
execution, scope, and filters; `nextPageToken` advances through scanned event sequences without
duplicates, and `availableFrom` reports the retained-history boundary. The configured control-page
limit applies to each response. The Host and volatile-store tests cover filters and multi-page
traversal, while the PostgreSQL conformance test reads a journal longer than one page. Sources are
`hosting/src/embedded_host/control/mod.rs`, `hosting/src/host/product/replay.rs`, and the owning
store implementations.

## Rust SDK response limits

The Rust SDK uses one private `BoundedBody` reader for unary results, execution snapshots, control
responses, and error responses when opening an event stream. It counts decoded bytes delivered by
`reqwest`, checks `Content-Length` early when present, and enforces the configured limit while
reading chunks. Successful responses default to 8 MiB; non-success responses default to 64 KiB and
carry a redacted `[truncated]` diagnostic when the body exceeds that budget. A truncated body is
never parsed as a semantic error envelope. The public `ResponseLimits` type and `HostOptions`
fields validate successful-response limits from 1–64 MiB and error-body limits from 4–256 KiB.

The Rust SSE client applies the existing 1 MiB budget to each frame. A stream may exceed 1 MiB in
total when its individual frames fit. Sources and tests: `sdk/rust/src/client/response_limits.rs`,
`sdk/rust/src/client/mod.rs`, and `apps/loopback/src/config.rs`.

## Rust PortBridge JSON client

`JsonPortBridgeClient` bounds `Invoke`, blob transfer and `OpenStream` requests by the context
deadline and fails without a call when it has already passed; stream polls and commands are not
bounded by it. A download fails when the remote reports bytes already sent for a new session or
rejects the completion. Remote session and completion messages are not copied into errors. Evidence:
`hosting/src/transport_impl/engine_service/port_bridge/equivalence_tests.rs`.

## TypeScript PortBridge server

The Connect PortBridge registrar is owned by `sdk/typescript/packages/client/src/port-bridge-server.ts`
and exposes invoke, health, capabilities, stream, and blob-transfer RPCs through a structural handler
interface. Requests pass through the handler authorization boundary; configured bearer verification
and identity metadata remain in effect. Stream cancellation, credit handling, and wire limits stay
on the existing protocol path. Blob transfers use `BlobTransferStore` from
`sdk/typescript/packages/client/src/blob-transfer.ts`, with a 16 MiB transfer ceiling, 64 KiB to
1 MiB chunk bounds, and a 256 KiB default. The runtime reexports shared wire types and bridge limits
from contracts. NestJS adapts to this service and keeps its compatibility registrar export; the
generic SDK Host imports the registrar from client and does not reach NestJS. Evidence: the client
and NestJS PortBridge tests, `sdk/typescript/scripts/check-sdk-bundle-graph.ts`, and the peerless ESM package
consumer in `sdk/typescript/scripts/check-sdk-tarball.ts`.

## Server transport limits

`ServerTransportLimits` defines the server defaults. The Tonic engine, control, and optional Code
services cap decoded and encoded messages at `min(max_message_bytes, LimitSet.transport_bytes)`;
the default is 16 MiB. Each gRPC connection admits at most 128 concurrent requests, HTTP/2 allows
64 concurrent streams, HTTP/2 keepalive runs every 30 seconds with a 10-second acknowledgement
timeout, and TCP keepalive is 60 seconds. A blocked socket write or flush closes the connection
after 30 seconds without progress; each successful write resets that deadline. The deadline is
attached to socket I/O, so an idle worker stream remains open. `serve_with_options`, the SDK
`HostServer`, the local SDK Host, and `flektor-engine-host` apply these settings. Tonic reports a
message that exceeds its configured codec limit as `OUT_OF_RANGE`.

Connect JSON keeps a 16 MiB body limit and applies a total 30-second body-read timeout. Its HTTP/1
header-read timeout is 10 seconds; HTTP/2 uses the 64-stream and 30/10-second keepalive settings.
`ConnectJsonOptions::into_router_with_transport_limits` configures body reads, and
`ConnectJsonServer` applies listener-level settings and the same 30-second stalled-write deadline.
The SDK `HostServer`, local SDK Host, and `flektor-sdk-gateway` use that server. Graceful Connect
shutdown drains for at most five seconds by default, then aborts remaining connections and reports
the timeout. The body timeout is limited to request-body reading; neither it nor the response-write
deadline imposes a total deadline on a unary handler or long-lived worker stream.

<a id="limitaciones-y-fuentes"></a>
## Limitations and sources

The protocol is a private operational contract, not an external client SDK within this scope.
Sources: `transport/{README.md,src,proto/}`, `contracts/1.0.0/proto/`, `hosting/src/`, and
`engine/core/src/engine_api/service/protocol.rs`.
