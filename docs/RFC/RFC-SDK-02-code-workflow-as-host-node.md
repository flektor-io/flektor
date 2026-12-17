# RFC SDK-02: Code workflows as host-owned steps in Graph workflows

**Status:** Implemented 2026-11-25 (WPs 1–5). WP1–WP3 and the WP4 benchmark harness were committed in `c8dbae4`. The clean WP4 measurement is recorded in [the SDK-02 session](../analysis/measurements/2026-11-25-sdk-02-code-workflow-call.md): a Code child adds 248.786 ms at p50 and 253.562 ms at p95 over a Graph mapping node on the measured macOS host. WP5 records the host operator from [SDK-03](RFC-SDK-03-typescript-host-operators.md) as the preferred path for a single application-owned side effect; Code workflows remain suited to durable orchestration. Exact-SHA CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-02-code-workflow-as-host-node.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-02-code-workflows-as-host-owned-steps-in-graph-workflows"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-prove-the-graph-to-code-call-in-the-typescript-managed-host"></a>
<a id="wp2-define-the-boundary-contract-for-application-io"></a>
<a id="wp3-input-and-output-schemas-and-limits"></a>
<a id="wp4-measure-the-call"></a>
<a id="wp5-hand-off-to-host-operators"></a>
<a id="worked-example-a-stateful-gate-owned-by-the-application"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
