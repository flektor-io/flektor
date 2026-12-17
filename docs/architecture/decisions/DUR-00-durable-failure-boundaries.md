# DUR-00: Durable commit and blob-relay failure boundaries

**Outcome:** Implemented.

**Context:** PostgreSQL PostgresStorage::commit_delta writes the execution view, receipts, event, job outbox, and visibility update in one transaction. The new service-gated transition fixture cuts the backend at selected writes and drops the response after COMMIT. The S3 blob relay fixture drops a successful PUT response and injects a PostgreSQL completion failure. The relay now reads the object back and verifies its size and SHA-256 before making the reference available.

**Decision:** complete as of 2026-12-11. The implementation landed in 83e41e7; the closure evidence is recorded here. On macOS, the PostgreSQL target passed both tests (including the four pre-COMMIT cuts and lost-response retry), and the PostgreSQL/LocalStack S3 target passed its recovery test across both relay failure cuts. Documentation and dependency-policy checks passed. The affected and full repository checks remain blocked by existing architecture findings; the playground's plain package check also exposes a separate missing host-support feature. Exact-SHA CI evidence remains pending.

**Evidence:** The Linux ./scripts/check.sh attempt on 2026-12-11 passed the disk guard and stopped at the same three architecture inventory findings; later full-check steps did not run. Exact-SHA full-check and CI evidence remain pending with this command:

**Consequences:** No public contract, persisted format, hash, or PostgreSQL transaction boundary changes. Blob references now become available only after a read-back confirms the S3 object size and SHA-256. Test runtime and local service requirements increase. Any further change to persisted state, transaction ordering, stable errors, or serialized receipts must use the compatibility process in feature 24.

**Source:** [`docs/RFC/RFC-DUR-00-durable-failure-boundaries.md`](../../RFC/RFC-DUR-00-durable-failure-boundaries.md). **Related commit:** ["83e41e72f503"](https://github.com/flektor-io/flektor/commit/83e41e72f503370e57210960d4340619f886f033).
