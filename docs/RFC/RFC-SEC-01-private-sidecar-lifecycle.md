# RFC SEC-01: Private sidecar lifecycle (launch credential and recovery records)

**Status:** implemented (2026-11-22). The local red-first token-path test failed on the pre-fix implementation and passes after the change. Focused Host tests, API snapshots, docs, and workflow lint pass; SemVer is the expected pre-publication skip. Linux multiuser evidence awaits CI. The full check stops at existing architecture findings outside this RFC; the existing `sidecar_crash` runtime case is blocked locally by `Operation not permitted` when it starts its child.

This closed RFC is summarized in the [decision record](../architecture/decisions/SEC-01-private-sidecar-lifecycle.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sec-01-private-sidecar-lifecycle-launch-credential-and-recovery-records"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-the-credential-is-part-of-the-directory-name-and-of-argv0"></a>
<a id="e2-the-token-authenticates-the-sidecar-endpoint"></a>
<a id="e3-the-recovery-record-is-unauthenticated"></a>
<a id="e4-what-the-existing-tests-cover"></a>
<a id="e5-related-facts-used-by-the-design"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-privateroot"></a>
<a id="wp2-separate-the-instance-identifier-from-the-credential"></a>
<a id="wp3-hardened-records-and-sweep"></a>
<a id="wp4-startup-and-launch-wiring"></a>
<a id="wp5-tests-aaa-beside-the-code-unless-stated"></a>
<a id="wp6-documentation"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="implementation-evidence-2026-11-22"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
