# ARCH-04: Runtime node-run stages and per-kind handlers

**Outcome:** Implemented.

**Context:** The hottest runtime path contains the two longest production functions: handle_workflow_extension_activation (about 811 lines) and handle_run (about 542 lines) in engine/runtime/src/engine/execution/node/run.rs. Other long functions include start_receipt_with_seed (497), FlektorBuilder::build (480), and two admin handlers in hosting/src/admin.rs (446 and 395). They are hard to review, cannot be tested by stage, and produce very large futures. The RAII guards (JobHandlingStage, NodeSpecStage, PlannerSetupStage) already name natural stages.

**Decision:** Implemented 2026-12-04. WPs 1–6 are implemented. All production functions under engine/runtime/src/engine/execution/node/ are at most 150 lines. The pre-existing init-hook/run status mismatch, repository-wide guard drift, and deferred future-size evidence are recorded in the validation section.

**Evidence:** Passed focused tests: runtime post-human-task transition (1), hook runner outcomes (2), terminal exit hook (1), core helper resolution (1), all job-kind classifications (1), extension promise behavior (4), and debounce wake (1); hosting offboarding (1) and admin revision guard (1); SDK external Code batch (1) and native parity (1). The init-hook/run test above executed 1 test and failed with the recorded status mismatch. ./scripts/check.sh loom passed all 9 Loom models. Final fast library checks passed for runtime, hosting with protocol, and SDK with code,protocol,testing; focused runtime and SDK Cargo tests also compiled their owning packages. ./scripts/check.sh docs passed: English-language checks, 3,587…

**Consequences:** None observable. Smaller futures are expected.

**Source:** [`docs/RFC/RFC-ARCH-04-runtime-stage-decomposition.md`](../../RFC/RFC-ARCH-04-runtime-stage-decomposition.md). **Related commit:** ["ae35682c0e8a"](https://github.com/flektor-io/flektor/commit/ae35682c0e8ae33d82a0f2f42fa89c8e73854e04).
