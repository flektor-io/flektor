# RFC DUR-01: Connector effect safety contract

**Status:** implemented 2026-11-22. Effect declarations, engine-owned retry-stable effect keys, registration and SDK preflight diagnostics, first-party connector adoption, redelivery coverage, and the generated connector table are complete. API, generated, and docs checks passed. The full check still stops at existing architecture findings; `contracts` reaches a pre-existing TypeScript file-size violation in `expressions.generated.ts`.

This closed RFC is summarized in the [decision record](../architecture/decisions/DUR-01-connector-effect-safety.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-dur-01-connector-effect-safety-contract"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-inventory"></a>
<a id="wp2-effect-class-in-the-descriptor"></a>
<a id="wp3-the-effect-key"></a>
<a id="wp4-registration-validation"></a>
<a id="wp5-connector-adoption"></a>
<a id="wp6-generated-table"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
