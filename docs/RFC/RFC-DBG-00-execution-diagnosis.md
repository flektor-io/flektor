# RFC DBG-00: Execution diagnosis

**Status:** Complete 2026-12-12. WPs 1–8 were implemented in `1c41178`; prior focused evidence records 25 tests across 13 Rust and TypeScript commands. On macOS ARM64, the diagnosis baseline and readiness RPC tests pass (2/2), and the PostgreSQL failed-attempt-input lane passes one test with six measurements (three payload sizes, capture off/on). Stored view/event JSON increases on the compressible repeated-`x` fixture are recorded below; exact-SHA API, protobuf, full-suite, and TypeScript-Wasm CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/DBG-00-execution-diagnosis.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-dbg-00-execution-diagnosis"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-record-a-real-failure"></a>
<a id="wp2-trace-as-the-single-explanation"></a>
<a id="wp3-input-capture-for-failed-attempts"></a>
<a id="wp4-readiness-query"></a>
<a id="wp5-cli-and-sdks"></a>
<a id="wp6-stateless-retention"></a>
<a id="wp7-guide-and-logs"></a>
<a id="wp8-telemetry-correlation"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="implementation-record"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
