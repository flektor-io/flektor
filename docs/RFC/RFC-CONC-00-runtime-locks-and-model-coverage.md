# RFC CONC-00: Host runtime lock scope and concurrency model coverage

**Status:** Complete (P2, 2026-12-11); source implementation commit `2b4ad7076a84dd9555f201fbfe12c25f57e76316`. On macOS, the two deterministic control tests passed: each paused its config/replay read, allowed a runtime writer to finish, and verified the response used the selected snapshot. Six focused broker/session tests and six worker drain/cancellation tests also passed. The configured Loom suite passed all nine models in 22 seconds with its preemption bound of three. `./scripts/check.sh docs` and the affected package validation are recorded below; the planner-selected `affected --docs` run passed repository guards and product-feature compilation, then stopped in its unrelated benchmark all-features target because benchmark binaries install incompatible global allocators. The final repository check and exact-SHA CI remain pending. No runtime delay magnitude is claimed.

This closed RFC is summarized in the [decision record](../architecture/decisions/CONC-00-runtime-locks-and-model-coverage.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-conc-00-host-runtime-lock-scope-and-concurrency-model-coverage"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-deterministic-runtime-writer-blocking-test"></a>
<a id="wp2-narrow-guard-lifetime-if-wp1-confirms-blocking"></a>
<a id="wp3-model-broker-and-drain-state-transitions"></a>
<a id="wp4-preserve-unsafe-evidence-boundaries"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
