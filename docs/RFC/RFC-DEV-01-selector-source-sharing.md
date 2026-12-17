# RFC DEV-01: Make the change selector see shared source files

**Status:** Complete (2026-12-04). Focused acceptance and real-workspace selection pass; repository-wide `scripts` and full-check validation remain pending for the final program SHA and CI. WP commits: `5b74377` (WP1), `9934547` (WP2), `119da14` (WP4). The selector derives cross-package `#[path]` edges, adds compiler packages before reverse-closure selection, and fails closed on unresolved source discovery. The stale `postgres_capabilities.rs` test inclusion was removed after confirming its target is absent and it has no consumers. Inline attributes now resolve against their enclosing inline module, with lexical normalization for virtual module directories.

This closed RFC is summarized in the [decision record](../architecture/decisions/DEV-01-selector-source-sharing.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-dev-01-make-the-change-selector-see-shared-source-files"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-the-selector-maps-a-path-to-its-directory-owner-and-walks-cargo-reverse-dependencies"></a>
<a id="e2-path-source-sharing-across-package-roots"></a>
<a id="e3-reproduction-of-the-gap-on-the-real-workspace-graph"></a>
<a id="e4-how-the-selector-output-is-consumed"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-derive-source-sharing-edges"></a>
<a id="wp2-use-the-edges-in-from_paths"></a>
<a id="wp3-tests-all-in-scriptsteststest_ci_affectedpy-aaa-style"></a>
<a id="wp4-seeded-failure-demonstration-documentation-of-evidence-not-a-committed-test"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="follow-up-for-perf-rfcs"></a>
<a id="references"></a>
