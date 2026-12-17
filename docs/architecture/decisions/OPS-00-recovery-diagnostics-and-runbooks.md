# OPS-00: Recovery diagnostics and runbook completion

**Outcome:** Implemented.

**Context:** The product already exposes authenticated status/configuration views, readiness and liveness, durable migration receipts, batch recovery status, relay metrics, and several useful runbooks. The review found three narrow gaps: no general procedure for an uncertain migration result, no specific runbook for a rising S3 upload-obligation gauge, and a risk that operators treat a bounded Host status snapshot as a live health probe for every dependency.

**Decision:** Keep recovery procedures within the existing metrics and control APIs: use read-first migration receipts and S3 obligation recovery, and state the limits of bounded Host health snapshots. Add no API or metric. The owner closed the RFC with an explicit exception for the unperformed independent staging-like operator walkthrough; no acceptance evidence for that walkthrough is claimed.

**Evidence:** **Validation record (2026-12-11).** s3_compatibility passed 7/7, including the one-shot PUT failure check. The three PostgreSQL/S3 recovery cases (failed PUT, lost PUT response, and failed reference completion) passed in the S3 artifact suite. The failed-PUT test captures the metric facade and confirms that the pending-obligation gauge reaches 1 and returns to 0 after relay recovery. That suite passed 14/15; the unrelated archive_export_verifies_s3_objects_before_committing_archived_visibility fixture failed while seeding flektor_execution_index because required pinned_workflow_version was null. The independent operator walkthrough remains unperformed under the owner's 2026-12-12 exception; no walkthrough evidence is claimed. Documentation validation results are recorded with the commit that updates this RFC.

**Consequences:** Documentation-only work. No API, protocol, stable error, or metric change is intended. If the operator review finds a missing metric or API field, stop and propose that separately with a cardinality, redaction, and compatibility review.

**Source:** [`docs/RFC/RFC-OPS-00-recovery-diagnostics-and-runbooks.md`](../../RFC/RFC-OPS-00-recovery-diagnostics-and-runbooks.md). **Related commit:** ["ee95a6167409"](https://github.com/flektor-io/flektor/commit/ee95a616740965241bd0a5a204c095141c4fd1e5).
