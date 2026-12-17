# RFC SDK-08: Per-platform npm packages and a glibc 2.28 floor for the TypeScript runtime

**Status:** Complete 2026-12-04. WPs 1–5 are implemented and locally validated. Exact-SHA platform consumer evidence remains a release gate under REL-00 H30/V2. The per-platform npm distribution decision is superseded before first publication by [SDK-11](RFC-SDK-11-universal-typescript-runtime-package.md); SDK-08's glibc/macOS floors, target checks, bridge identity, and archive verification remain in force.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-08-typescript-native-runtime-packages.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-08-per-platform-npm-packages-and-a-glibc-228-floor-for-the-typescript-runtime"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="completion-evidence-2026-12-04"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-glibc-228-builds"></a>
<a id="wp2-platform-packages"></a>
<a id="wp3-pre-load-compatibility-check"></a>
<a id="wp4-support-inventory-and-docs"></a>
<a id="wp5-nestjs-peer-range"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
