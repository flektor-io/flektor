# RFC SEC-03: GitHub ingress replay and event binding

**Status:** implemented 2026-11-23. WP1 step 0 selected payload-only identity: the durable request digest includes the event type, so reusing the body identity with another event name conflicts. All work items are complete; the implementation and validation record is below.

This closed RFC is summarized in the [decision record](../architecture/decisions/SEC-03-github-ingress-replay-and-event-binding.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sec-03-github-ingress-replay-and-event-binding"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-verification-covers-the-body-only"></a>
<a id="e2-delivery-metadata-is-read-from-unsigned-headers"></a>
<a id="e3-the-durable-identity-is-the-guid"></a>
<a id="e4-consequence"></a>
<a id="e5-public-construction-and-tests"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-payload-based-delivery-identity-default"></a>
<a id="wp2-event-shapes-required"></a>
<a id="wp3-documentation"></a>
<a id="wp4-tests-aaa-in-hostingingress-httptestsgithubrs"></a>
<a id="examples"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="implementation-record-2026-11-23"></a>
<a id="wp1-step-0"></a>
<a id="delivered-changes"></a>
<a id="validation"></a>
<a id="references"></a>
