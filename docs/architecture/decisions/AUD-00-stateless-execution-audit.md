# AUD-00: Stateless execution audit

**Outcome:** Implemented.

**Context:** A credit-decision service must be able to say what every node of every execution did. On a stateless Host the sources available today are not reliable enough. Runtime events are best-effort: a delivery failure only increments a counter, dispatch runs from a 500 ms sweep that handles at most 64 events, and a sustained rate of tens of events per execution outruns it, so events either accumulate without bound or are discarded at purge. Workflow logs are dropped without a…

**Decision:** implemented 2026-11-24 (WP1–WP5). Audit is a synchronous, fail-closed Host record accepted before a stateless result is released. The implementation and local validation are recorded below; repository-wide and release-specific checks remain subject to the stated results.

**Evidence:** Port behavior passed focused tests for identical and conflicting retries, begin timestamp canonicalization, bounded retry and timeout, and a maxInFlight=1 concurrency limit. Start gate passed: a rejected begin persists no execution and enqueues no job; a quota reservation is released when begin fails. Result gate passed an embedded Host test: a successful stateless result is released after both records are accepted; input and output digests are present and a sentinel input value is absent from the records. A failed completion withholds the output and returns AUDIT_RECORD_FAILED. Status, configuration, and CLI projections passed their focused SDK and CLI tests. The CLI…

**Consequences:** Adds a port, two record types, three error codes, a result error shape, and four configuration keys (audit.timeoutMs, audit.maxAttempts, audit.maxInFlight, audit.begin). Without the port, behavior is unchanged. With it, each execution adds two awaited calls; the cost depends on the host adapter and is not claimed here. The record is built from the view that already exists and adds one serialization per execution.

**Source:** [`docs/RFC/RFC-AUD-00-stateless-execution-audit.md`](../../RFC/RFC-AUD-00-stateless-execution-audit.md). **Related commit:** ["02a5245b9190"](https://github.com/flektor-io/flektor/commit/02a5245b919059c29f8ca6d57044b13e2aca6d1d).
