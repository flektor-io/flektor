# RFC TEST-01: Recorded cluster evidence

**Status:** complete (2026-12-11; evidence recorded, including failures and limits). The containerized Linux aarch64 run executed 23 tests: 17 passed, three failed, and three campaigns were ignored. The three failures are recorded by test name in the [TEST-01 session](../analysis/measurements/2026-12-11-test-01-cluster-evidence.md). Each ignored campaign ran once: the single/multi-host comparison wrote its report but failed because timer node claims were reclaimed; the one-second open-load smoke passed while reporting insufficient latency samples; and the 121-second soak passed with Host, PostgreSQL, and Kafka restart faults. Feature 28 now states these limits without making a capacity claim. The test package build and documentation checks passed. The execution ran in a Linux container on Docker Desktop hosted by macOS, so it is not evidence from a dedicated Linux machine. Exact-SHA CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/TEST-01-cluster-evidence-record.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-test-01-recorded-cluster-evidence"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-record-the-ordinary-cluster-run"></a>
<a id="wp2-record-the-ignored-campaigns"></a>
<a id="wp3-state-what-is-demonstrated"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
