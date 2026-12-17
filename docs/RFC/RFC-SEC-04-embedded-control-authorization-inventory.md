# RFC SEC-04: Embedded control authorization inventory and guard

**Status:** implemented 2026-11-23. This RFC records the current authentication and authorization path without changing who may access an operation. The source now has 55 `ControlHost` methods (the 52-operation count below is the original baseline evidence) and three inherent entry points. The inventory and guard are the acceptance tools TEN-00 uses for per-operation authorization.

This closed RFC is summarized in the [decision record](../architecture/decisions/SEC-04-embedded-control-authorization-inventory.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sec-04-embedded-control-authorization-inventory-and-guard"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-52-operations-in-one-trait-implementation"></a>
<a id="e2-mechanism-a-the-host-bearer"></a>
<a id="e3-mechanism-b-a-verified-identity-and-the-authorization-port"></a>
<a id="e4-mechanism-c-schedule-specific-token-and-permission"></a>
<a id="e5-documented-trust-model"></a>
<a id="e6-tests"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-produce-the-inventory"></a>
<a id="wp2-guard"></a>
<a id="wp3-behavioral-test-every-operation-rejects-a-bad-credential"></a>
<a id="wp4-hand-off-to-ten-00"></a>
<a id="wp5-guide-pointer"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="implementation-verification"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
