# RFC ARCH-04: Runtime node-run stages and per-kind handlers

**Status:** Implemented 2026-12-04. WPs 1–6 are implemented. All production functions under `engine/runtime/src/engine/execution/node/` are at most 150 lines. The pre-existing init-hook/run status mismatch, repository-wide guard drift, and deferred future-size evidence are recorded in the validation section.

This closed RFC is summarized in the [decision record](../architecture/decisions/ARCH-04-runtime-stage-decomposition.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-arch-04-runtime-node-run-stages-and-per-kind-handlers"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-characterization-tests"></a>
<a id="wp2-node-run-context-and-stages"></a>
<a id="wp3-handler-table-per-job-kind"></a>
<a id="wp4-extension-activation"></a>
<a id="wp5-other-long-functions-and-conventions"></a>
<a id="wp6-concentration-baseline"></a>
<a id="validation"></a>
<a id="implementation-progress"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
