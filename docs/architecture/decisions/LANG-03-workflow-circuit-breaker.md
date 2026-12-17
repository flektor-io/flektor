# LANG-03: Workflow circuit breaker with shared stateless state

**Outcome:** Implemented.

**Context:** Flektor's breaker today protects one node. circuitBreaker { group, threshold, openForMs, key } counts consecutive failures, opens for a fixed time, and then admits one probe. Its state is kept per process. It can be kept in Redis only when a PostgreSQL decision store is attached.

**Decision:** WPs 1–5 are complete. Workflow policy, canonical digest compatibility, validation, runtime admission/replay/terminal recording, Redis standalone/Cluster storage, Host controls, Rust and TypeScript surfaces, the native bridge, error and status catalogs, API baselines, feature guides, AD-10, and generated inventories are synchronized. Focused evidence includes 10 Runtime circuit-breaker tests, one stable child-error test, one Host control test that verifies the required event sink and supplied principal, one existing failure-edge integration test, one native-bridge control test, one Rust SDK authoring test, one Rust SDK remote surface test, 24 TypeScript Core authoring tests, and one TypeScript control test. The 10-second B39 smoke at 40 nodes, 10 KiB responses, and 10…

**Evidence:** ./scripts/check.sh fast passed for flektor-app-loopback, flektor-contracts, flektor-core, flektor-host, flektor-infrastructure-control-redis, flektor-runtime, and flektor-sdk. Focused coverage passed: 10 Runtime tests; one stable child-error test; one Host control test; one failure-route integration test; one native-bridge control test; two Rust SDK tests; 24 TypeScript Core authoring tests; and one TypeScript control test. The focused benchmark-variant test also passed. Redis standalone and Cluster service conformance passed both Docker-backed cases (2/2); the focused Redis INFO parser unit tests passed (2/2). Exact-SHA CI evidence remains pending. The Host port-profile source now inventories workflow_circuit_breaker as a distributed-control port required by durable-production; its feature 15 table was regenerated. The inventory guard and all…

**Consequences:** The policy, store, and short_circuited status are additive. A workflow with the policy adds one Redis round trip before the first node. Recording happens off the response path.

**Source:** [`docs/RFC/RFC-LANG-03-workflow-circuit-breaker.md`](../../RFC/RFC-LANG-03-workflow-circuit-breaker.md). **Related commit:** ["8bc4c0a4318a"](https://github.com/flektor-io/flektor/commit/8bc4c0a4318a916b23c5d4cb19ccc34aae860b7d).
