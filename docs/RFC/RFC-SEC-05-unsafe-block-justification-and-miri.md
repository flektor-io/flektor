# RFC SEC-05: Per-block unsafe justification and Miri for the C ABI bridge

**Status:** Complete 2026-12-05. Both unsafe owners enforce local safety comments and single-operation blocks; the socket-free FFI subset is configured to run under Miri in CI. Exact-SHA Miri and Linux sandbox evidence remain pending CI.

This closed RFC is summarized in the [decision record](../architecture/decisions/SEC-05-unsafe-block-justification-and-miri.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sec-05-per-block-unsafe-justification-and-miri-for-the-c-abi-bridge"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-justifications-and-lints"></a>
<a id="wp2-miri-compatible-tests"></a>
<a id="wp3-ci"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
