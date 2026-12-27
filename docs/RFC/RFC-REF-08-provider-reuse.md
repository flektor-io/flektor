# RFC REF-08 · Identify reusable provider behavior with deadline fixtures

**Implemented · P3 · M · Connector providers**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

Provider authors repeatedly translate an invocation deadline into a budget for external
I/O. Similar arithmetic hides different clocks, configuration sources and error mappings.
A shared abstraction could extend a timeout or turn a classified failure into a generic one.

[HTTP](../../connectors/http/provider/src/provider/transport.rs) computes remaining wall
time, chooses the shorter duration in `bounded_timeout` and rejects zero. The
[PostgreSQL provider](../../connectors/sql/provider/src/engine.rs) clamps a requested
statement timeout to the binding, constructs a monotonic instant and applies any invocation
deadline. It maps conversion failure through the data timeout class. These are two concrete
consumers for a comparison. Other connectors need independent evidence.

## Decision and boundaries

Begin with reusable test scenarios. Leave clock acquisition, driver setup, retries,
Retry-After interpretation, cancellation and error conversion with each provider.
[PLUGIN-01](RFC-PLUGIN-01-author-workflow.md) owns author guidance,
[PLUGIN-02](RFC-PLUGIN-02-independent-releases.md) owns release independence and
[PLUGIN-03](RFC-PLUGIN-03-extension-levels.md) defines extension levels.
[IMP-03](RFC-IMP-03-promotion-selection.md) owns promotion. Reuse establishes no new
[connector support](../features/18-connectors.md) or service evidence.

## Implementation sequence

1. **First task** — Extend the SQL case `operation_timeout_is_clamped_to_binding_deadline`
   and exercise the equivalent HTTP duration inputs. With a 100 ms ceiling, compare
   requests of 30 and 500 ms, then apply a remaining budget of 10 ms. Identify which
   inputs must be resolved locally before the two computations can be compared.
2. Record missing, equal, expired, zero and overflowing bounds. Use fixed reference times
   for arithmetic and bounded assertions for real timers. Check whether a driver is
   contacted on failure. Preserve each provider's current behavior in its own tests.
3. Compare only the selection of a minimum over valid durations. If this reduces to a
   standard library call, retain local expressions and share the scenario description.
   If a larger rule is identical, identify an existing neutral owner already available
   to both providers and justify its maintenance and release cost before extracting it.
4. Stop if sharing would require a connector dependency, a new public plugin API or
   moving external I/O into Core. Record differences for the next provider author.

## Acceptance and evidence

Run both provider test suites separately and record enabled features, clock assumptions,
timeout classes and calls made. Require identical bounds and error classifications against
each baseline, including a cancellation during I/O. Keep live service evidence distinct
from deterministic tests. A matrix that rules out code reuse is a complete result.

## Compatibility and rollback

Preserve bindings, serialized values, independent builds and retry policy. Revert any
private helper at its two call sites while retaining the local cases. No connector migration.

## Implementation record (2026-12-27)

Base revision `d63e080`. Production code is unchanged: the new cases run against the providers as
they are.

**Decision: no shared code.** Once each provider has resolved its own inputs, the common rule is
the minimum of two durations, which `Ord::min` already provides. What surrounds it differs, so the
local expressions stay and only the scenarios below are shared.

### Inputs resolved locally before the comparison

| Input | HTTP | PostgreSQL |
|---|---|---|
| Requested bound | `timeoutMs`; `0` or absent selects 30 s; above 120 000 is rejected | `statementTimeoutMs`; absent selects the binding; `0` or above 300 000 is rejected |
| Configured ceiling | none | binding `statementTimeoutMs`, applied first |
| Invocation deadline | Unix milliseconds resolved to a remaining `Duration` on the wall clock | Unix milliseconds resolved on the wall clock, then re-anchored to a monotonic `Instant` |
| Result | a `Duration` given to each request | one absolute `Instant` for pool acquisition and the statement |

### Scenario matrix

Bounds are in milliseconds. HTTP has no binding, so D1 to D3 pass the 100 ms ceiling to
`bounded_timeout` as the deadline argument.

| ID | Scenario | HTTP | PostgreSQL |
|---|---|---|---|
| D1 | ceiling 100, request 30 | 30 | 30 |
| D2 | ceiling 100, request 500 | 100 | 100 |
| D3 | D1 and D2 with 10 remaining | 10 | at most 10 |
| D4 | missing deadline or requested bound | configured value | configured value |
| D5 | equal bounds | that value | that value |
| D6 | expired deadline | `OperatorError::deadline_exceeded`, no connection | `DATA_TIMEOUT`, no connection |
| D7 | zero | request boundary: 30 s default. Helper: `deadline_exceeded` | config: validation error, no connection. Helper: immediate deadline |
| D8 | oversized | request above 120 000: validation error, no connection. Unix `u64::MAX`: configured value wins | request clamped to the binding. Unix `u64::MAX`: configured value wins (asserted on Unix only) |

### I/O, classifications and calls

| Case | HTTP | PostgreSQL |
|---|---|---|
| Deadline expires during I/O | `FLEKTOR.HTTP.TRANSPORT`, kind `Timeout`; one connection | `DATA_TIMEOUT`; one connection |
| Cancellation during I/O | the operator handler does not observe the token in flight: a response yields `FLEKTOR.OPERATOR.CANCELLED`, a timeout stays a transport timeout | the handler returns `DATA_CANCELLED` and the connection is closed |
| Operator deadline during I/O | not raced by the handler | `DATA_TIMEOUT` and the connection is closed |

### Differences for the next provider author

- Decide what zero means at your boundary. HTTP reads it as "use the default"; SQL rejects it.
- Decide what a deadline covers. From reading the HTTP source (no case covers it): the resolved
  duration is reused for each redirect hop and page, so it does not bound the whole operation.
  SQL keeps one absolute instant.
- Cancellation is not part of the deadline helper. Check whether your handler observes it during
  I/O; HTTP does not.
- A GraphQL request without an invocation deadline relies on the pinned client's 30 s default
  (source reading).
- `SystemTime` range differs by platform, so do not assume an oversized Unix deadline behaves the
  same on Windows. No Windows run covers it here.

### Evidence

- Deterministic, local, loopback peers that never answer: `provider::deadline_tests` (HTTP),
  `engine::tests` and `tests/deadlines.rs` (SQL). The HTTP crate has no optional features; SQL ran
  with `sql-postgres` and `sql-mysql`. Arithmetic cases use fixed values where the function takes
  them; cases that read a clock assert bounds taken around the call.
- Live service, kept separate: `tests/promotion.rs` of the SQL provider with
  `FLEKTOR_TEST_SERVICES=1` and Docker, including statement deadline and cancellation cases.
- MySQL has no new cases; it shares the engine computation but was not compared separately.
