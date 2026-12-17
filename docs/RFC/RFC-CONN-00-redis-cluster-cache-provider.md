# RFC CONN-00: Redis Cluster support for the cache provider

**Status:** Implemented 2026-11-18 (WP1-WP5). The implementation adds opt-in Redis Cluster bindings, bounded cluster connections and retries, per-node egress authorization and address pinning, integration coverage, and configuration documentation. Implementation commit: `238ab56` (`feat(cache): add redis cluster support`). This commit records the completed status.

This closed RFC is summarized in the [decision record](../architecture/decisions/CONN-00-redis-cluster-cache-provider.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-conn-00-redis-cluster-support-for-the-cache-provider"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-binding-configuration-and-feature-wiring"></a>
<a id="wp2-cluster-connection-manager"></a>
<a id="wp3-egress-and-address-pinning-for-every-node"></a>
<a id="wp4-error-mapping-and-bounds"></a>
<a id="wp5-tests-and-documentation"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
