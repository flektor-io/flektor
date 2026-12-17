# SDK-03: Host operators for the TypeScript managed Host

**Outcome:** Implemented.

**Context:** An application that embeds Flektor through the TypeScript SDK often owns the clients that perform its side effects: an HTTP library, a Redis or database client, a rules service, a calculation. The Rust SDK lets an embedder register such an operator in process. The TypeScript SDK does not: the only operator path is a verified plugin package that runs as a sidecar (feature 17).

**Decision:** Implemented (2026-12-11). WP0–WP6 are implemented. The PostgreSQL replay conformance test passes locally against a temporary TLS-enabled PostgreSQL fixture. Clean B30 measurement evidence is deferred because this session excludes performance RFC work; exact-SHA CI and the repository-wide blockers recorded below remain pending.

**Evidence:** The clean SDK-02 WP4 session independently measured the Graph Code child at p50/p95 262.628/268.594 ms versus 13.842/15.032 ms for mapping, with 248.786 ms added at p50. This supports using a host operator for a single application-owned side effect while keeping Code workflows for durable orchestration; see the SDK-02 session. Final focused local results: loopback Host-operator tests 9/9; runtime array-redaction test 1/1; TypeScript descriptor/sensitivity tests 6/6 (24 assertions); managed stateless restart E2E 1/1 (4 assertions); PostgreSQL durable replay 1/1 (7 assertions); tenant activation state-key and quota tests 3/3. The SDK package typecheck and full test suite pass (177 tests: 164 passed…

**Consequences:** The operator descriptor and effect class follow DUR-01 and are frozen at publication. The existing execution identity pin covers its schemas, version, and effect class, so no durable pin format change is needed. Startup options and invocation use existing bounded host JSON and PortBridge v1 contracts; the loopback ABI remains 2.2. Each invocation crosses the bridge once. The B30 diagnostic compares that cost with mapping and a Code child without defining a threshold or CI…

**Source:** [`docs/RFC/RFC-SDK-03-typescript-host-operators.md`](../../RFC/RFC-SDK-03-typescript-host-operators.md). **Related commit:** ["605848e05132"](https://github.com/flektor-io/flektor/commit/605848e051329dd0417970a2655f020495c9b791).
