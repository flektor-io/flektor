# RFC EMB-00: Embedded Host isolation

**Status:** implemented 2026-11-25 (WP1–WP6). Managed Hosts now account retained execution payloads, report panic strategy, and support opt-in process isolation in the Rust and TypeScript SDKs. Release archives, inventories, and features 28 and 33 describe the executable and isolation boundaries. The owner decided on 2026-11-16 that embedded mode is a production deployment, in-process by default, with an opt-in process-isolated mode.

This closed RFC is summarized in the [decision record](../architecture/decisions/EMB-00-embedded-host-isolation.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-emb-00-embedded-host-isolation"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-retained-payload-admission-bound"></a>
<a id="wp2-panic-strategy"></a>
<a id="wp3-process-isolated-managed-host"></a>
<a id="wp4-release-artifacts"></a>
<a id="wp5-documentation"></a>
<a id="wp6-inventory-of-in-process-native-code"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="implementation-record"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
