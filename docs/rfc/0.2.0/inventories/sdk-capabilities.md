# SDK commitments by language

[0.2.0 guide](../README.md) · 68 rows · source snapshot `3d247510ee7d`

[Source matrix](../../../../contracts/1.0.0/sdk-capability-matrix.json) levels describe the
contract, not runtime verification. Preserve levels means the target for each language equals
its own baseline. Additional routes keep the original stability and feature gates. Review the
[admin rows](admin-operations.md) and [session exports](session-surface.md) together.
For each applicable language run the last column from an installed consumer. Record unavailable
paths as explicit negative cases. The new artifact family needs its own inventory entry in 16A.

| Capability | Rust | TS | 0.2.0 commitment | PR and assertion |
| --- | --- | --- | --- | --- |
| authoring-json-yaml | required | required | preserve levels | 27B YAML and JSON between package versions |
| workflow-authoring-guardrails | required | required | preserve levels | 27A null and schema failure at identical path |
| decision-table-coverage-analysis | optional | optional | preserve levels | 17C real Wasm decision overlap and missing ranges |
| engine-negotiation | required | required | preserve levels | 12B adjacent client handshake and exact durable worker pin |
| execution-control | required | required | preserve levels | 14B cancel wait separately from execution |
| control.effective-config | required | required | preserve levels | 23B effective origin after config apply and rollback |
| control-observation | required | required | preserve levels | 15C page, truncated trace and receipt after restart |
| execution-visibility | required | required | preserve levels | 22A concurrent page writes and capped counts |
| execution-migration | optional | optional | preserve levels | 20B permitted plan, lost Apply and receipt |
| control-streaming | required | required | preserve levels | 18A bounded reconnect with cursor and exhausted credits |
| graph-workflow-lifecycle | required | required | preserve levels | 14A one loader, two independent cancellations |
| code-workflow-lifecycle | required | required | preserve levels | 25D reject incompatible worker before activation |
| advanced-control | required | required | preserve levels | 21A compensation, human deadline and resume |
| replay-restart-reset | required | required | preserve levels | 20C replay, reset and restart preserve distinct histories |
| messages | required | required | preserve levels | 21A duplicate signal and update, ordered query |
| promise-callbacks | required | required | preserve levels | 21A escrow restored and settlement once |
| events-and-policy | required | required | preserve levels | 24C duplicated ingress under changed egress policy |
| plugin-clients | required | required | preserve levels | 16A separate plugin stream from scoped artifact access |
| durable-code-workers | required | required | preserve levels | 25D lease expiry and late ACK |
| plugin-protocol | required | required | preserve levels | 25D version negotiation with real guest and shutdown |
| embedded-local-runtime | Rust-only | not-applicable | preserve levels | 27B native Rust lifecycle and separate TS bridge path |
| stateless-local-host | required | required | preserve levels | 14B current view before close, no recovery promise |
| sdk-managed-loopback-host | not-applicable | required | preserve levels | 29A default stack in process and child |
| durable-semantics | Rust-only | not-applicable | preserve levels | 19B crash after intent and before delivery |
| engine-backed-testing | required | required | preserve levels | 27B simulated clock compared with real storage |
| error-envelope | required | required | preserve levels | 26A unknown remote code and redacted local failure |
| host-status | required | required | preserve levels | 23B distinguish live from ready |
| host-admission-drain | Rust-only | planned | preserve levels | 23B remote management and in-process drain |
| host-admin | optional | optional | preserve levels | 23B permission and method independently checked |
| host-admin-operation-host-status | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workers-list | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-admission-pause | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-admission-resume | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-drain | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-admin_receipt-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workflow-tag-move | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workflow-version-disable | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workflow-version-enable | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workflow-versions-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-workflow-tag_history-read | optional | optional | typed route in both | 23A add workflow_tag_history / workflowTagHistory |
| host-admin-operation-host-config-apply | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-config-rollback | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-credential-token-set_accepted | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-credential-session-revoke | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-egress-policy-apply | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-ingress-quarantine-list | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-ingress-quarantine-reprocess | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-deployment-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-deployment-rollout-set_policy | optional | optional | TS joins Rust | 23A TS setRolloutPolicy |
| host-admin-operation-host-deployment-build-set-state | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-schedule-backfill | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-schedule-trigger | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-execution-migration-apply | optional | optional | preserve levels | 20B scoped receipt |
| host-admin-operation-host-execution-migration-receipt-read | optional | optional | preserve levels | 20B scoped receipt |
| host-admin-operation-host-quota-set | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-usage-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-organization-offboard-preview | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-organization-offboard-apply | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-organization-offboard-receipt-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-egress-policy-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-operators-allow_set-read | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-operators-allow | optional | optional | preserve levels | 23B preserve routes |
| host-admin-operation-host-execution-pins-repin | optional | optional | TS session joins Rust | 23A add TS executions.repin above wire |
| host-admin-operation-host-execution-migration-plan | optional | optional | preserve levels | 20B scoped receipt |
| durable-schedules | optional | optional | preserve levels | 21A overlap trigger and backfill during ownership change |
| postgres-table-only-modules | planned | planned | split readiness by module | 22K split schema selection from ready modules |
| kernel-host-free-workflow | optional | optional | preserve levels | 17C typed authoring round trip through both kernels |
| postgres-batch-recovery | optional | optional | preserve levels | 22H preview counters and pause, resume, cancel |
