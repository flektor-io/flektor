# RFC OPS-00: Recovery diagnostics and runbook completion

**Status:** Complete with owner exception (2026-12-12). WPs 1–4 were implemented in `ee95a61`; recovery-fixture coverage was extended on 2026-12-11. At the owner's direction, the independent operator walkthrough with a staging-like fixture will not be resolved as part of this RFC and was not performed. This is an explicit exception, not evidence that the walkthrough criterion was met. Focused fixture coverage includes a failed S3 PUT, a lost PUT response, and a PostgreSQL reference-completion failure; all three pass against a local PostgreSQL container and bounded S3 fixture. The full S3 artifact suite ran 14/15 tests; its unrelated archive-export fixture fails because `pinned_workflow_version` is null. No production API or metric was added.

This closed RFC is summarized in the [decision record](../architecture/decisions/OPS-00-recovery-diagnostics-and-runbooks.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-ops-00-recovery-diagnostics-and-runbook-completion"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-uncertain-workflow-migration-result"></a>
<a id="wp2-pending-s3-upload-obligations"></a>
<a id="wp3-clarify-status-and-health-semantics"></a>
<a id="wp4-alert-and-diagnosis-matrix"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
