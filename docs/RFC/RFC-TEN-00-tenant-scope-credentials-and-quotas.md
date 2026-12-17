# RFC TEN-00: Tenant scope, credentials, quotas, usage and secrets

**Status:** Complete (2026-12-12). WPs 2–9 were committed in `216dc515e`; WP1 was committed in `3763a55`. Local acceptance evidence and validations still pending in CI or due to unavailable tooling are recorded below. The owner decided on 2026-11-16 that the tenant is the organization, made explicit in the protocol and SDKs, and that 1.0 includes scope-bound credentials, quotas with a usage query, and per-tenant secret allowlists.

This closed RFC is summarized in the [decision record](../architecture/decisions/TEN-00-tenant-scope-credentials-and-quotas.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-ten-00-tenant-scope-credentials-quotas-usage-and-secrets"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="trust-statement"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-explicit-scope"></a>
<a id="wp2-scope-bound-credentials"></a>
<a id="wp3-one-authorization-decision"></a>
<a id="wp4-quotas"></a>
<a id="wp5-usage-query"></a>
<a id="wp6-secret-allowlists"></a>
<a id="wp7-host-per-tenant-reference"></a>
<a id="wp8-tenant-offboarding"></a>
<a id="wp9-delegated-tenant-administration"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="implementation-record"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
