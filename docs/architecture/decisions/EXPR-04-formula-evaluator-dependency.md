# EXPR-04: Formula evaluator dependency review

**Outcome:** Implemented.

**Context:** $math formulas are evaluated with fasteval 0.2, a non-optional dependency of the published SDK. The formula grammar becomes a compatibility surface once published, and the dependency's maintenance status has not been reviewed. MATH-00 already owns a deterministic decimal evaluator.

**Decision:** Implemented 2026-12-05 (WPs 1–3). Keep fasteval pinned at 0.2.4; the replay compatibility corpus and formula contract are in place. The PERF-01 expression comparison and repository-wide validation remain pending as recorded below.

**Evidence:** The focused $math compatibility corpus passes locally; its test count is recorded in the commit report. The decimal_formula fuzz target was not run: it exercises the separate $decimal evaluator and has no checked-in seed corpus for $math differential comparison. Its bounded fuzz run remains a separate MATH-00/Linux validation item. PERF-01 expression lane comparison is deferred by the owner while performance campaigns are paused; no performance claim is made by this RFC. CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 ./scripts/check.sh fast flektor-expressions passed, and cargo tree -p flektor-expressions -i fasteval --locked resolves only fasteval v0.2.4. ./scripts/check.sh dependencies was blocked because the advisory database lock at /Users/dylanbarbona/.cargo/advisory-dbs/db.lock…

**Consequences:** No change in results is permitted. The local corpus compares f64::to_bits() for finite results. Performance remains unmeasured against PERF-01 lanes and is not claimed.

**Source:** [`docs/RFC/RFC-EXPR-04-formula-evaluator-dependency.md`](../../RFC/RFC-EXPR-04-formula-evaluator-dependency.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
