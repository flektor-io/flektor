# RFC EVO-00: Execution pins and engine upgrades

**Status:** Implemented 2026-11-18 in code commit `731ab24545b415aadaf882dec4a191b5840d5905`; WPs 1–8 are complete. Windows focused tests and D17 passed. API snapshots and the complete generated, contract, proto-breaking, and repository checks remain pending on Linux/CI; details and exact commands are in the [implementation record](#implementation-record). The measured pin-validation cost rose by 0.906 microseconds per call; the RFC sets no latency threshold.

This closed RFC is summarized in the [decision record](../architecture/decisions/EVO-00-execution-pins-and-engine-upgrades.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-evo-00-execution-pins-and-engine-upgrades"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="implementation-record"></a>
<a id="owner-decisions"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-reproduce-the-upgrade-outcomes"></a>
<a id="wp2-semantic-pin-digest"></a>
<a id="wp3-compatible-and-incompatible-differences"></a>
<a id="wp4-audited-re-pin"></a>
<a id="wp5-pins-during-migration"></a>
<a id="wp6-accepted-contract-digests"></a>
<a id="wp7-version-constants-and-documentation"></a>
<a id="wp8-pins-for-installed-plugins"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
