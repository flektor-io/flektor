# RFC DEV-02: Explainable change planner and component development loops

**Status:** Complete (2026-12-04; implementation commit `ab76fb3`). WPs 1–4 and the one-time recall and timing evidence are complete. The focused suite passed 23 tests; on 2026-12-11 the workspace ownership matrix and current change-class prefixes were reconciled, and the focused planner, component-loop, change-class, and evidence suites passed 29/29 tests. `./scripts/check.sh docs` passed. The planner selected a package superset for 30 historical commits across the six required classes, with no global-path false negatives; the sample was not retained as a fixture because the historical selection is not stable. A 12-path mixed worktree plan averaged 0.003134 seconds, excluding Cargo metadata (0.592 seconds) and source-sharing discovery (0.427 seconds). The seeded-failure demonstration detected the intentionally added failing test (1 failed as expected), and that test was removed afterward. Windows `./scripts/check.sh scripts` reported 669 tests, 15 failures, and 15 errors from platform-specific subprocess and path assumptions; Windows `./scripts/check.sh` stopped at the known `flektor-assemble` D17 include-path failure. On macOS (2026-12-04), the focused planner, component-loop, and change-class suites passed 23 tests. This run added the vendored `rdkafka` package to the messaging owner row and generalized the ownership test to recognize every Cargo package name. The planner also reports `flektor-domain` as the source owner and both `flektor-domain` and `flektor-host-api` as compiling owners for `engine/domain/src/mod.rs`. The macOS `./scripts/check.sh scripts` run executed 676 tests (18 failures, 10 errors, one skipped). Unrelated repository blockers included unavailable PyYAML, stale RuntimePorts/GA/native-target inventories, observability and guide catalog drift, quickstart failures, and an external-doc lockfile mismatch. The full check remains blocked before package validation by existing architecture findings. Exact-SHA CI and Linux `scripts` validation remain pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/DEV-02-change-planner-and-component-loops.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-dev-02-explainable-change-planner-and-component-development-loops"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-what-exists"></a>
<a id="e2-the-cost-of-guessing"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-change-classes-data-not-code"></a>
<a id="wp2-the-planner"></a>
<a id="wp3-component-loops-document"></a>
<a id="wp4-agent-and-contributor-surface"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
