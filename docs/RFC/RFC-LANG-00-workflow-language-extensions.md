# RFC LANG-00: Workflow language extensions

**Status:** Complete with performance validation deferred (2026-12-12). WPs 1–7 were implemented in `f089a9`. Eight focused test commands passed 15 tests covering failure-edge routing, bounded `while`, wait and workflow timeouts, timer ceilings, managed-Host examples, and a 30-day PostgreSQL timer deadline surviving reconnect. The many-edge no-regression benchmark is omitted under this session’s performance scope; no performance claim is made. Exact-SHA CI remains pending; prior full-suite/contracts guard failures and the unavailable Buf 1.73.0 requirement are recorded.

This closed RFC is summarized in the [decision record](../architecture/decisions/LANG-00-workflow-language-extensions.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-lang-00-workflow-language-extensions"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-establish-the-open-facts"></a>
<a id="wp2-timer-ceiling"></a>
<a id="wp3-error-filter-on-failure-edges"></a>
<a id="wp4-bounded-while-control-node"></a>
<a id="wp5-execution-timeout"></a>
<a id="wp6-scope-and-the-code-boundary"></a>
<a id="wp7-waits-that-end-on-whichever-comes-first"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
