# RFC SEC-00: Security verification harness and finding reproduction

**Status:** Implemented 2026-12-14 (WPs 1–6). The first hosted-runner capability measurement and the Linux multiuser/enforcement test evidence await CI. The refreshed online advisory audit is recorded in the security review; osv-scanner does not expose an OSV database snapshot timestamp.

This closed RFC is summarized in the [decision record](../architecture/decisions/SEC-00-security-verification-harness.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sec-00-security-verification-harness-and-finding-reproduction"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-verified-at-the-baseline-commit"></a>
<a id="e1-the-enforcement-tests-are-ignored-and-not-run-by-any-script-or-workflow"></a>
<a id="e2-the-existing-ci-helpers"></a>
<a id="e3-required-kernel-capability-is-higher-than-a-hosted-runner-may-offer"></a>
<a id="e4-no-multiuser-fixture-exists"></a>
<a id="e5-the-github-ingress-contract-is-pinned"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-kernel-capability-probe-and-recording"></a>
<a id="wp2-the-sandbox-enforcement-lane"></a>
<a id="wp3-multiuser-support-module"></a>
<a id="wp4-replay-fixture-helper"></a>
<a id="wp5-the-reproduce-first-rule-and-evidence"></a>
<a id="wp6-refreshed-dependency-advisory-record"></a>
<a id="implementation-plan-ordered"></a>
<a id="test-plan-and-commands"></a>
<a id="acceptance-criteria"></a>
<a id="compatibility-and-contract-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
