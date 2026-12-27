# RFC REF-08 · Identify reusable provider behavior with deadline fixtures

**Proposed · P3 · M · Connector providers**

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
