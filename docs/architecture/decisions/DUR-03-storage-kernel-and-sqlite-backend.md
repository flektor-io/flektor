# DUR-03: Storage kernel and a gated SQLite durable backend

**Outcome:** Cancelled.

**Context:** PostgreSQL is the only durable backend. ExecutionStore alone aggregates eight role traits with 81 methods, plus queue, activation, promise, schedule, and other families, so a new backend is a very large project. An embedded backend would open desktop, CLI, edge, and single-node deployments.

**Decision:** Cancelled 2026-12-14 at the owner's request. No work package was started. The storage kernel and SQLite proposal is withdrawn; the design below is retained for historical context and does not authorize implementation.

**Evidence:** Cancelled 2026-12-14 at the owner's request. No work package was started. The storage kernel and SQLite proposal is withdrawn; the design below is retained for historical context and does not authorize implementation.

**Consequences:** Phase 1 is internal. Phase 2 adds an opt-in feature with no change for PostgreSQL users.

**Source:** [`docs/RFC/RFC-DUR-03-storage-kernel-and-sqlite-backend.md`](../../RFC/RFC-DUR-03-storage-kernel-and-sqlite-backend.md). **Related commit:** ["3d8fc4b158ac"](https://github.com/flektor-io/flektor/commit/3d8fc4b158ac1615f3ab3d5134d71940c59f0937).
