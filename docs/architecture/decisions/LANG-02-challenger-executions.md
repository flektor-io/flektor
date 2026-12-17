# LANG-02: Weighted version routing and shadow executions

**Outcome:** Implemented.

**Context:** **WP1** adds $weightedPick, a stable weighted choice of a value. It is built on the existing $hashBucket operator, which already gives a stable bucket for a key. **WP2** lets WORKFLOW_CALL.version be an expression, so a router calls the picked version, and validates the candidate set statically when the expression is a $weightedPick literal. **WP3** replaces the 250-ms polling of synchronous in-process children with completion notification. Without it every routed evaluation pays up to 250 ms. **WP4** adds detached: true asynchronous…

**Decision:** Complete (WPs 1–5, 2026-12-13; cross-platform and exact-SHA CI evidence pending).

**Evidence:** The detached-call counter was added to the source-driven observability snapshot and generated metric reference. The source guard passes with 232 production emissions and 206 catalog names; the catalog snapshot test and runtime reference-workflow snapshot test each pass 1/1. The scoped generated-output check, the classified configuration inventory, the 55-entry Host port-profile inventory, the diagnostic-code inventory, and ./scripts/check.sh api pass. ./scripts/check.sh docs passes with 3,158 local links and 11 compiled Rust snippets (SDK doctests 3/3; Plugin SDK doctests 2/2). Owner fast checks pass for Contracts, Core, Runtime, Host, and SDK, and the benchmark package check passes. Focused Rust coverage passes 26 tests…

**Consequences:** One additive operator and additive fields. WP3 lowers synchronous sub-workflow latency with identical results. Shadow executions add CPU in proportion to their share and are shed first under load.

**Source:** [`docs/RFC/RFC-LANG-02-challenger-executions.md`](../../RFC/RFC-LANG-02-challenger-executions.md). **Related commit:** ["5f07888f15c0"](https://github.com/flektor-io/flektor/commit/5f07888f15c0ca07948efcdde5987397dd9ae28d).
