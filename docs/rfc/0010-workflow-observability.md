# RFC 0010: Workflow observability

- **Status:** Implemented
- **Target:** 0.1.3
- **Depends on:** None

## Summary

Make it possible to follow a workflow in real time and to find out what a single node did. Cover log
records, runtime events, and the inputs and outputs of each node.

## Current state

Read from the source on 2026-12-30.

- `RuntimePorts::emit_log` delivers records to `LogSink`, but only tests call it. Built-in
  operators write no records, so a Host that configures a sink receives nothing from the engine.
- TypeScript host operators had no logger. The change that adds this RFC gives them
  `context.logger`. The NestJS package already had one.
- The `core::code` context accepts a log sink through `with_log_sink`, and only its tests call it.
- `RuntimeEventSink` receives one event per execution or node transition. The engine sends
  `eventType`, `execution`, `nodeId`, `invocationId`, `occurredAt`, `eventId`,
  `eventSchemaVersion`, `traceId`, `spanId`, and `attributes`.
- The TypeScript `RuntimeEvent` type declares `type`, `payload`, and `timestamp`. It does not match
  what the engine sends.
- `node_finished` attributes carry status, attempts, attempt history, and times. They carry no
  input, output, or operator decision.
- `ExecutionTrace` already captures inputs and outputs under the workflow `trace` policy, with
  redaction and a 256 KiB budget. It is read on demand.

## Proposal

### 1. Logs from host operators

`context.logger` offers `debug`, `info`, `warn`, and `error`. A record carries the operator kind as
`origin` and `executionId`, `invocationId`, `nodeId`, and `attempt` as `attributes`. A failing sink
never fails the operation. This part ships with this RFC.

Remaining work: apply the Host minimum log level, and apply workflow redaction to `fields`.

### 2. Logs from built-in operators

The engine writes records through `emit_log`, which already applies the minimum level and replay
suppression.

| Operator | Record |
| --- | --- |
| `core.match` | Selected case |
| `core.for_each`, `core.while` | Item count or iteration |
| `core.set_state` | Key written, never the value |
| `core.wait_event`, `core.delay`, `core.wait` | What the node waits for and why it woke |
| `core.publish_event` | Event name |
| `core.workflow_call` | Child execution |
| `core.try`, `core.raise`, `core.fail` | Error code |

Records for decisions use `debug`. Records carry identifiers and counts, not payloads.

### 3. A `core.log` operator

A node writes a record from the workflow definition, with a level, a message, and fields that accept
expressions. It has no effect on the result, is suppressed on replay, and redacts fields like any
other node input.

### 4. Inputs and outputs in runtime events

`node_finished` adds `input` and `output` to `attributes` when the node `trace` policy captures
them. There is no new setting: `trace.capture`, `trace.input`, and `trace.output` decide.

- Without a policy that captures, the event does not change.
- Redaction and node masks run before the value leaves the engine.
- A value over the size budget is omitted, never truncated, and
  `inputCaptureStatus` or `outputCaptureStatus` says why.

Redaction covers only what the workflow declares as sensitive. An undeclared secret or personal
value reaches the sink in clear text. The documentation must say so next to the option.

Events pass through the durable outbox when there is one, so captured values are also persisted
there and add storage.

### 5. A typed runtime event

The TypeScript `RuntimeEvent` type describes the shape that the engine sends, with `eventType` as a
union of the event kinds. This changes a published type, so it ships in a minor release with a note
in the upgrade section. A test builds an event in Rust and checks it against the TypeScript type.

## Delivery order

1. Part 1 (with this RFC).
2. Part 5, because it fixes a wrong contract.
3. Part 4.
4. Parts 2 and 3.

## Out of scope

- A store or query API for log records. The sink owns retention and search.
- Business audit, which is [RFC 0007](0007-business-audit.md).
- Logs from code steps through `with_log_sink`.

## Acceptance criteria

- A record from a host operator, a built-in operator, and `core.log` reaches a TypeScript
  `logSink`, on a stateless and a PostgreSQL Host.
- Replay writes no duplicate records unless the record allows it.
- With capture enabled, `runtimeEventSink` receives redacted inputs and outputs. A test proves that
  a declared secret never appears.
- Without capture, the event is byte-for-byte what it was.
- The TypeScript type matches the event that the engine sends.

## Open questions

- Are captured values available when `node_finished` is emitted, or must the engine keep them until
  then? Measure the cost before choosing.
- Do captured values need a smaller budget per event than the 256 KiB of a whole trace?
