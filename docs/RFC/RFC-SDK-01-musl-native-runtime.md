# RFC SDK-01: Linux musl native runtime for the TypeScript SDK

**Status:** Implementation complete (WPs 0–4; code commit `31701b3e`; closed 2026-12-04). Local x86-64 and ARM64 Alpine builds, lifecycle suites, and installed-SDK smokes passed. Exact-SHA release-matrix validation for both targets remains pending. The owner explicitly deferred WP5's same-hardware PERF-00 comparison until performance work resumes; this RFC makes no performance-parity, capacity, or production-load recommendation.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-01-musl-native-runtime.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-01-linux-musl-native-runtime-for-the-typescript-sdk"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="wp0-evidence-and-blocker-2026-11-18"></a>
<a id="wp0-revalidation-2026-12-01"></a>
<a id="current-implementation-evidence-2026-12-03"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp0-inventory-what-must-work-on-musl"></a>
<a id="wp1-sdk-target-selection"></a>
<a id="wp2-support-matrix-and-conformance-data"></a>
<a id="wp3-build-and-attestation"></a>
<a id="wp4-consumer-smoke-test"></a>
<a id="wp5-documentation-and-measurement"></a>
<a id="implementation-guide"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
