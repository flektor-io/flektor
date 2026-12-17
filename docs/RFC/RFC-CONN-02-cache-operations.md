# RFC CONN-02: Cache connector operations

**Status:** Implemented (2026-11-24). Focused, standalone Redis, and Redis Cluster evidence is recorded below; the clean B35-B37 benchmark session is linked under WP8. Exact-SHA CI remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/CONN-02-cache-operations.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-conn-02-cache-connector-operations"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-counters"></a>
<a id="wp2-set-if-absent-and-compare-and-set"></a>
<a id="wp3-batch-operations"></a>
<a id="wp4-lifetime-operations"></a>
<a id="wp5-group-invalidation"></a>
<a id="wp6-negative-caching-and-stale-reads"></a>
<a id="wp7-effect-classes-limits-and-metrics"></a>
<a id="wp8-tests-and-benchmarks"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
