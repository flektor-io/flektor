# RFC DUR-00: Durable commit and blob-relay failure boundaries

**Status:** complete as of 2026-12-11. The implementation landed in `83e41e7`; the closure evidence is recorded here. On macOS, the PostgreSQL target passed both tests (including the four pre-COMMIT cuts and lost-response retry), and the PostgreSQL/LocalStack S3 target passed its recovery test across both relay failure cuts. Documentation and dependency-policy checks passed. The affected and full repository checks remain blocked by existing architecture findings; the playground's plain package check also exposes a separate missing `host-support` feature. Exact-SHA CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/DUR-00-durable-failure-boundaries.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-dur-00-durable-commit-and-blob-relay-failure-boundaries"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-ordinary-transition-transaction-cut"></a>
<a id="wp2-postgresqls3-blob-relay-cut"></a>
<a id="wp3-evidence-reporting"></a>
<a id="validation"></a>
<a id="validation-record"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
