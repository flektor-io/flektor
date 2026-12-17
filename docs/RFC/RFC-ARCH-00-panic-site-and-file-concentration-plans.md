# RFC ARCH-00: Panic-site review and file concentration plans

**Status:** Complete (2026-12-11, WP1–WP3; source-concentration follow-up complete 2026-12-16). The reviewed panic sites did not justify a conversion. The follow-up moved 23 inline unit-test modules to sibling `_tests.rs` files and refreshed the source-concentration inventory to 13 current production files at or above 2,500 lines.

This closed RFC is summarized in the [decision record](../architecture/decisions/ARCH-00-panic-site-and-file-concentration-plans.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-arch-00-panic-site-review-and-file-concentration-plans"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-classify-runtime-path-entries"></a>
<a id="wp2-convert-the-entries-that-can-fail"></a>
<a id="wp3-disposition-for-concentrated-files"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
