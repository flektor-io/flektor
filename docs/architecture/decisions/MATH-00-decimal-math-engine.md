# MATH-00: Deterministic decimal math engine

**Outcome:** Implemented.

**Context:** The $math operator evaluates a formula with fasteval over f64. It allows eight functions (abs, min, max, floor, ceil, round, int, sign), cannot round to a scale or a chosen mode, rejects integers above 2^53 - 1, and returns a float that depends on the platform's math library for anything beyond the four basic operations. Workloads that compute amounts, rates, scores, and limits need exact decimal arithmetic, controlled rounding, and a richer function set, and need it to be deterministic…

**Decision:** Implemented 2026-11-19 in code commit 8346252 (WP0–WP5); local validation completed 2026-12-12.

**Evidence:** Variables accept JSON numbers and decimal strings. Because the value tree holds numbers as f64 or 64-bit integers, a variable that needs more precision than f64 must be passed as a string. The result is rendered as a JSON number when it round-trips through the canonical number form exactly, and otherwise as a decimal string, with an as: "string" option to force the string form. This rule is decided in WP3 under feature 24 and must not change a recorded value's canonical bytes. The scheduled decimal_formula fuzz target uses generated arithmetic, rounding, and root seeds; the local instrumented run completed 256,732 inputs in 61 seconds without a crash. The Rust API baselines regenerate and pass the API check.

**Consequences:** Additive operator and error codes; $math and recorded results are unchanged. The catalog digest and the contract bundle change, so the catalog addition follows feature 24. Allocation per evaluation is zero on the common path once the plan is cached, and the plan cache holds one entry per distinct formula under its existing bound. The feature gate keeps lite builds unchanged.

**Source:** [`docs/RFC/RFC-MATH-00-decimal-math-engine.md`](../../RFC/RFC-MATH-00-decimal-math-engine.md). **Related commit:** ["83462522d3a1"](https://github.com/flektor-io/flektor/commit/83462522d3a18f3932548da249b6fd697180e672).
