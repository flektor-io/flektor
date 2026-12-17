# SDK-02: Code workflows as host-owned steps in Graph workflows

**Outcome:** Implemented.

**Context:** An application that embeds Flektor often owns side effects the engine does not: a state store it already operates, a policy service, or a stateful check such as a circuit breaker. A Graph workflow has no node that runs the application's own TypeScript, and feature 17 allows a custom operator only as a verified package.

**Decision:** Implemented 2026-11-25 (WPs 1–5). WP1–WP3 and the WP4 benchmark harness were committed in c8dbae4. The clean WP4 measurement is recorded in the SDK-02 session: a Code child adds 248.786 ms at p50 and 253.562 ms at p95 over a Graph mapping node on the measured macOS host. WP5 records the host operator from SDK-03 as the preferred path for a single application-owned side effect; Code workflows remain suited to durable orchestration. Exact-SHA CI evidence remains pending.

**Evidence:** Windows validation record (2026-11-19): the focused managed Host test passed 5 tests with 10 assertions, the boundary replay test passed 1 test with 4 assertions, and the focused Runtime and Hosting timeout tests each passed 1 test in the shared checkout. At that time the clean Windows worker build stopped on unresolved BatchRecovery* imports; this historical blocker was not reproduced by the current clean macOS release build.

**Consequences:** No contract, protobuf, or persisted type changes. The documented behavior already exists; the RFC adds tests and a guide. Each Code call is a child execution and pays the stateless floor measured in the analysis, so it is not suitable for a call that must cost microseconds.

**Source:** [`docs/RFC/RFC-SDK-02-code-workflow-as-host-node.md`](../../RFC/RFC-SDK-02-code-workflow-as-host-node.md). **Related commit:** ["c8dbae4502e2"](https://github.com/flektor-io/flektor/commit/c8dbae4502e2bae66dd37cdefcd7ca279d0bd677).
