# EVO-01: Fleet evolution operations

**Outcome:** Implemented.

**Context:** Retiring a workflow version today means scripting one PlanMigration and one ApplyMigration per execution, and there is no bulk cancel. The existing batch ledger already provides previews, digests, per-item receipts, a failure breaker, pause and resume, and restart recovery, but offers only RerunFromFailedNode and RestartAsNew over failed executions. Schedules store one exact workflow version and cannot follow a tag, so every promotion requires editing every schedule.

**Decision:** **Code commit:** e28379b8689b48ba81c17c5a8d360e572fdafb41 **Date:** 2026-11-18 **Work packages:** WPs 1–5.

**Evidence:** Regenerated the Rust API snapshots through ./scripts/sync_generated.sh --write --only api and synchronized the TypeScript session inventory from its compiler-backed surface test. The default, no-default-features, and all-features Rust SDK surfaces compile; ./scripts/check.sh api passes. bun test packages/sdk/src/__tests__/session-surface.test.ts from sdk/typescript passes 2 tests. cargo test -p flektor-sdk --features protocol,testing --lib public_session_methods_match_inventory passes 1 test. The assembled no-default SDK now gates protocol-only connection re-exports. The published decimal feature declares its ethnum dependency so the all-features assembled SDK compiles. cargo check -p flektor-sdk --features decimal passes. The focused facade_corpus integration target compiles, but its run reports 0 passed and 2 failed. The shared corpus…

**Consequences:** Renames RPCs, a permission, CLI commands, SDK methods, and persisted ledger fields; adds projection columns and workflow-registry lifecycle tables through forward-only PostgreSQL migrations; changes the persisted schedule target. All are breaking and acceptable before publication. The projection gains two persisted pin columns. The matched Windows visibility_commit measurement found p50 changes of +3.12%, -0.74%, and +1.10% at 100, 1,000, and 10,000 executions. No secondary pin index was added; the measurement does not cover index write cost…

**Source:** [`docs/RFC/RFC-EVO-01-fleet-evolution-operations.md`](../../RFC/RFC-EVO-01-fleet-evolution-operations.md). **Related commit:** ["e28379b8689b"](https://github.com/flektor-io/flektor/commit/e28379b8689b48ba81c17c5a8d360e572fdafb41).
