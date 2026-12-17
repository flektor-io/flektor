# RFC LANG-03: Workflow circuit breaker with shared stateless state

**Status:** Implementation complete 2026-12-14. WPs 1–5 are implemented. Redis standalone and Cluster service conformance pass locally (2/2 Docker-backed tests); exact-SHA CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/LANG-03-workflow-circuit-breaker.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-lang-03-workflow-circuit-breaker-with-shared-stateless-state"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="reference-behavior"></a>
<a id="admission-before-the-execution"></a>
<a id="classification-after-the-execution"></a>
<a id="recording-after-the-execution"></a>
<a id="manual-operations"></a>
<a id="concurrency"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-policy"></a>
<a id="wp2-runtime"></a>
<a id="wp3-shared-stateless-store"></a>
<a id="wp4-control-api"></a>
<a id="wp5-documentation"></a>
<a id="implementation-guide"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="implementation-record"></a>
<a id="references"></a>
