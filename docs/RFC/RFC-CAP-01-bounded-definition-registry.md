# RFC CAP-01: Bounded definition registry per Host

**Status:** Implementation complete 2026-12-11. WPs 1–7 are implemented and the focused Rust and TypeScript functional suites pass. The B39 1,000-version run is available through `FLEKTOR_BENCH_REGISTERED_WORKFLOW_VERSIONS`, but the local Host composition returns `FLEKTOR.CAPABILITY.MISSING` before registration, so no lookup-performance claim is made. Repository-wide and exact-SHA CI evidence remain pending until the final program validation.

This closed RFC is summarized in the [decision record](../architecture/decisions/CAP-01-bounded-definition-registry.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-cap-01-bounded-definition-registry-per-host"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-limits"></a>
<a id="wp2-eviction"></a>
<a id="wp3-unregister"></a>
<a id="wp4-loader-hook"></a>
<a id="wp5-durable-registry-cache-bound"></a>
<a id="wp6-observability-and-documentation"></a>
<a id="implementation-guide"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
