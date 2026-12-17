# RFC SDK-00: SDK surface and first-run experience

**Status:** implemented 2026-11-21 (WPs 1–7). Both SDKs now share the `Workflow` entry points and result shape, generated closed execution statuses, actionable error accessors, and the native runtime preparation command. Rust and TypeScript external quickstarts pass; Rust API snapshots, the SDK feature matrix, 250 SDK library tests, 9 external session-consumer tests, and documentation checks pass locally. The assembled Rust consumer also compiles and runs with `PROTOC=/nonexistent`.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-00-sdk-surface-and-first-run.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-00-sdk-surface-and-first-run-experience"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-run-the-path"></a>
<a id="wp2-one-vocabulary"></a>
<a id="wp3-one-result-and-status"></a>
<a id="wp4-actionable-errors"></a>
<a id="wp5-rust-first-build"></a>
<a id="wp6-documentation-of-what-ships"></a>
<a id="wp7-preparing-the-native-runtime-ahead-of-time"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
