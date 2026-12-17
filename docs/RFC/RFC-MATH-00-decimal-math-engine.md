# RFC MATH-00: Deterministic decimal math engine

**Status:** Complete 2026-12-12. The generated decimal-formula corpus and scheduled fuzz lane are in place. On macOS ARM64, the instrumented target completed 256,732 inputs in 61 seconds from three checked-in seeds without a crash. API generation and snapshot checks pass; exact-SHA CI remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/MATH-00-decimal-math-engine.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-math-00-deterministic-decimal-math-engine"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="operator-and-formula-language"></a>
<a id="number-representation-decided-in-wp0-constrained-here"></a>
<a id="compilation-and-evaluation"></a>
<a id="values-and-serialization"></a>
<a id="work-packages"></a>
<a id="wp0-representation-spike"></a>
<a id="wp1-numeric-core"></a>
<a id="wp2-parser-compiler-and-evaluator"></a>
<a id="wp3-operator-integration"></a>
<a id="wp4-tier-2-functions"></a>
<a id="wp5-benchmarks-and-measurement"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
