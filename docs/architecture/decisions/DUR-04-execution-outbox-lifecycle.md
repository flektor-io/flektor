# DUR-04: Execution outbox rows that are never delivered

**Outcome:** Implemented.

**Context:** Before this RFC, append_outbox wrote every job, outbox message, event effect, and flow-control release of a start or transition into flektor_execution_outbox, besides writing the jobs and outbox messages to flektor_internal_job_outbox and the releases to flektor_flow_control_releases. Those two tables have relays that deliver and acknowledge their rows. flektor_execution_outbox has none: no code reads its payload or sets delivered_at, and sweep_outbox returns Ok(0). Purge, archive, and the durable backlog statistics nevertheless treat its undelivered rows as live obligations. This RFC stops the…

**Decision:** Stop writing duplicate execution outbox rows. Purge, archive and backlog queries use the actual job and flow-control obligations. Migration 50 reconciles stale rows and records deleted and retained counts.

**Evidence:** Focused PostgreSQL regression tests covered purge, archive, concurrent acknowledgement, migration reconciliation, backlog observations, flow-control recovery and job redelivery. The contract suite also passed with Binaryen 133 during OPS-02 validation.

**Consequences:** Each start and transition issues one fewer insert per job and per release, and one fewer table and index is written; PERF-18's statement counts drop accordingly for transitions with effects. The purge report and archive block reason keep their names. The migration deletes data that no code reads.

**Source:** [`docs/RFC/RFC-DUR-04-execution-outbox-lifecycle.md`](../../RFC/RFC-DUR-04-execution-outbox-lifecycle.md). **Related commit:** ["19e7cbc7114e"](https://github.com/flektor-io/flektor/commit/19e7cbc7114eee3189a3c6e75f32d9c861f0494f).
