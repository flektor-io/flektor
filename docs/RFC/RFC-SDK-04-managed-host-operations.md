# RFC SDK-04: Managed Host operations for TypeScript services

**Status:** Implemented 2026-11-24 (WP1–WP5). TypeScript workflow registration is idempotent, registration conflicts retain `WORKFLOW_REGISTRATION_CONFLICT`, disabled starts retain `WORKFLOW_VERSION_DISABLED`, batch registration is bounded, and version administration reuses the existing `Flektor.admin` API. Cache sizing and container startup guidance are documented in feature 21 and the TypeScript SDK README.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-04-managed-host-operations.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-04-managed-host-operations-for-typescript-services"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-pin-down-existing-registration-behavior"></a>
<a id="wp2-version-lifecycle-methods"></a>
<a id="wp3-bulk-registration-helper"></a>
<a id="wp4-capacity-guidance"></a>
<a id="wp5-container-deployment-guide"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
