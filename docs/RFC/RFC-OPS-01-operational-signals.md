# RFC OPS-01: Operational signals, alerts and snapshot freshness

**Status:** implemented 2026-11-18 in code commit `f9c2fbcf69bcd4b91b9f4fc4845154053e950066` (WPs 1–5); Host status observation sources reconciled and revalidated 2026-11-20. The focused transport, hosting, SDK, and observability tests passed. Contract generation passed with `libprotoc 33.5`; the clean Windows D17 assembly also passed at this commit. The Windows full check stops in architecture validation on 27 unrelated working-tree findings. Contract, generated-artifact, API, and scripts suite results and remaining Linux/WSL2 checks are recorded below. See [the DEV-00 D17 session](../analysis/measurements/2026-11-18-dev-loop-windows-d17.md).

This closed RFC is summarized in the [decision record](../architecture/decisions/OPS-01-operational-signals.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-ops-01-operational-signals-alerts-and-snapshot-freshness"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-worker-credit-stall-signal"></a>
<a id="wp2-complete-the-starting-alert-rules"></a>
<a id="wp3-observation-time-on-status"></a>
<a id="wp4-approved-tracing-attributes"></a>
<a id="wp5-durable-drain-outcome"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="implementation-record"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
