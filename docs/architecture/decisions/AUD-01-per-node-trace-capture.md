# AUD-01: Per-node trace capture policy

**Outcome:** Implemented.

**Context:** Inputs are captured only for failed or retrying attempts. Capture is all-or-nothing per execution: there is no way to choose nodes or fields. Inputs and outputs share one byte budget (256 KiB by default). A workflow of 100+ nodes with 10–100 KB payloads exceeds it, and whole maps are dropped in stable order.

**Decision:** Implemented 2026-12-03. WPs 1–5 are complete; deferred validation and performance work are recorded below.

**Evidence:** ./scripts/check.sh fast flektor-domain, ./scripts/check.sh fast flektor-host-api, and ./scripts/check.sh fast flektor-runtime passed. cargo test -p flektor-runtime trace_input_budget_keeps_node_policy_before_workflow_all passed (1 test); cargo test -p flektor-host-api workflow::trace_policy passed (5 tests); cargo test -p flektor-host-api state::trace::tests passed (12 tests); and cargo test -p flektor-application trace_capture_policy_is_typed passed (1 test). The policy-enabled terminal integration test exercises retries, compensation, input and output projection, and sensitiveData masking (cargo test -p flektor-sdk --features testing --test protocol_embedded_host execution_diagnosis_baseline_captures_retry_skip_compensation_and_view, 1 test). The 120-node memory campaign is deferred to the performance work. The legacy no-policy branch remains in place; its complete differential fixture sweep is pending repository CI. cargo test -p flektor-sdk…

**Consequences:** Typing trace changes the authoring schema and the workflow digest inputs for documents that use it; Flektor 1.0 is unpublished, so the change lands before the contract freezes, with feature 24 review. Documents without a policy are unaffected. Capturing succeeded inputs adds retained memory proportional to the projected size for declared nodes only.

**Source:** [`docs/RFC/RFC-AUD-01-per-node-trace-capture.md`](../../RFC/RFC-AUD-01-per-node-trace-capture.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
