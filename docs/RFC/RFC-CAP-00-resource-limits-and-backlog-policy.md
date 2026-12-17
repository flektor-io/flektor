# RFC CAP-00: Resource limits and durable backlog policy

**Status:** Complete (P2, 2026-12-11); implementation commit `93d1726bdd6daa3d82bb2e8ea3004d17398c0965`. The owning Rust paths were revalidated on macOS with 39 focused tests passing across `flektor-host`, `flektor-contracts`, `flektor-runtime`, and `flektor-app-loopback`, including secret read bounds, timeline exact/over-limit and replay behavior, backlog observation/admission/readiness and recovery, listener saturation, and startup cancellation and registration limits. [Measurement results](../analysis/measurements/2026-11-17-cap-00-windows.md) record the post-implementation capacity workloads. The post-REL-01 `./scripts/check.sh api` check passed in 171 seconds; no CAP-owned API source has changed since. On 2026-12-11, the planner-selected `affected --docs` run passed disk, architecture, repository, and product-feature checks, including 21 configuration-inventory tests and 28 selector tests. Its all-features compilation stopped in the unrelated `flektor-app-benchmarks` package because its benchmark targets combine incompatible global allocators (`apps/benchmarks/benches/decision_workflow_benchmark.rs`, `allocation_count.rs`, and `allocation_profile.rs`). `./scripts/check.sh docs` passed. The final full check and exact-SHA CI remain pending; this unrelated all-features failure is distinct from the focused CAP-00 evidence.

This closed RFC is summarized in the [decision record](../architecture/decisions/CAP-00-resource-limits-and-backlog-policy.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-cap-00-resource-limits-and-durable-backlog-policy"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="owner-decisions"></a>
<a id="active-resource-policy-register"></a>
<a id="summary"></a>
<a id="evidence-from-the-analysis"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-exclusions"></a>
<a id="decided-design"></a>
<a id="wp1-resource-policy-register-and-owner-decisions"></a>
<a id="wp2-bounded-file-backed-secret-reads"></a>
<a id="wp3-coalesced-startup-cancellation"></a>
<a id="wp4-timeline-cap"></a>
<a id="wp5-durable-backlog-signals-and-admission-pause"></a>
<a id="wp6-host-enforced-connection-ceiling"></a>
<a id="wp7-bound-on-active-startup-registrations"></a>
<a id="examples"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
