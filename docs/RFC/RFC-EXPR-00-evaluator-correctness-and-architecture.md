# RFC EXPR-00: Expression evaluator correctness and architecture

**Status:** Implemented 2026-12-12. WP0–WP7 are complete in `7803e11`; focused revalidation passed 401 Rust expression tests, 3 TypeScript parity tests (214 assertions), and 6 expression catalog generation tests. WP8 after timing and allocation measurements are deferred under the session direction to omit performance work; no performance claim is made. Repository-wide API/full evidence remains pending the final program validation and exact-SHA CI.

This closed RFC is summarized in the [decision record](../architecture/decisions/EXPR-00-evaluator-correctness-and-architecture.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-expr-00-expression-evaluator-correctness-and-architecture"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp0-release-state-check"></a>
<a id="wp1-d1-evaluate-once-never-re-resolve"></a>
<a id="wp2-d2-typed-total-order-and-by"></a>
<a id="wp3-operator-identifiers-and-compile-time-checks"></a>
<a id="wp4-borrowed-arguments-and-fewer-allocations"></a>
<a id="wp5-purity-folding-and-plan-held-state"></a>
<a id="wp6-budgets"></a>
<a id="wp7-one-generated-operator-list"></a>
<a id="wp8-benchmarks"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
