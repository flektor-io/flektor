# Admin operation routes

[0.2.0 guide](../README.md) · 35 rows · source snapshot `3d247510ee7d`

[Registry](../../../../contracts/1.0.0/operations.json) owns stability and permissions.
Method names are audit lookup keys across low-level and session clients. A method name alone
does not prove facade access. For each row trace the generated descriptor to a callable method,
test allowed and wrong-scope callers, and compare normalized replies in Rust and TypeScript.
For writes repeat one command and alter its payload. Require one audited transition, a conflict
on changed intent and the listed rollback policy. Preserve experimental labels. Resolve repeated
receipt names by family. Validate transport availability separately from local administration.

| ID | Permission | Stability | Change / audit / rollback | Rust lookup | TS lookup | Target |
| --- | --- | --- | --- | --- | --- | --- |
| host.admin_receipt.read | host.status.read | stable | read_only / best_effort / not_applicable | receipt | receipt | 23B preserve routes |
| host.admission.pause | host.admission.control | stable | reversible_containment / best_effort / resume_admission | pause | pause | 23B preserve routes |
| host.admission.resume | host.admission.control | stable | reversible_containment / best_effort / pause_admission | resume | resume | 23B preserve routes |
| host.config.apply | config.apply | experimental | reversible_containment / required / rollback_config | apply_config | applyConfig | 23B preserve routes |
| host.config.rollback | config.apply | experimental | reversible_containment / required / apply_config | rollback_config | rollbackConfig | 23B preserve routes |
| host.quota.set | host.quota.configure | experimental | registry / required / not_applicable | set_tenant_quota | setTenantQuota | 23B preserve routes |
| host.usage.read | host.status.read | experimental | read_only / best_effort / not_applicable | get_tenant_usage | tenantUsage | 23B preserve routes |
| host.organization.offboard.preview | host.organization.offboard | experimental | destructive / required / not_applicable | preview_organization_offboarding | previewOrganizationOffboarding | 23B preserve routes |
| host.organization.offboard.apply | host.organization.offboard | experimental | destructive / required / not_applicable | offboard_organization | offboardOrganization | 23B preserve routes |
| host.organization.offboard.receipt.read | host.organization.offboard | experimental | read_only / required / not_applicable | get_organization_offboarding_receipt | getOrganizationOffboardingReceipt | 23B preserve routes |
| host.credential.session.revoke | credential.rotate | experimental | reversible_containment / required / not_applicable | revoke_session | revokeSession | 23B preserve routes |
| host.credential.token.set_accepted | credential.rotate | experimental | reversible_containment / required / set_accepted_tokens | set_accepted_tokens | setAcceptedTokens | 23B preserve routes |
| host.deployment.build.set_state | deployment.rollout | experimental | registry / required / not_applicable | set_build_state | setBuildState | 23B preserve routes |
| host.deployment.read | deployment.read | stable | read_only / best_effort / not_applicable | get_deployment | getDeployment | 23B preserve routes |
| host.deployment.rollout.set_policy | deployment.rollout | stable | registry / required / not_applicable | set_rollout_policy | gap | 23A TS setRolloutPolicy |
| host.drain | host.drain | stable | reversible_containment / best_effort / resume_admission | drain | drain | 23B preserve routes |
| host.egress.policy.apply | egress.control | experimental | reversible_containment / required / apply_previous_policy | apply_egress_policy | applyEgressPolicy | 23B preserve routes |
| host.egress.policy.read | host.status.read | experimental | read_only / best_effort / not_applicable | get_tenant_egress_policy | tenantEgressPolicy | 23B preserve routes |
| host.operators.allow_set.read | host.status.read | experimental | read_only / best_effort / not_applicable | get_tenant_operator_allow_set | tenantOperatorAllowSet | 23B preserve routes |
| host.operators.allow | plugin.activate | experimental | registry / required / not_applicable | set_tenant_operator_allow_set | setTenantOperatorAllowSet | 23B preserve routes |
| host.ingress.quarantine.list | ingress.reprocess | experimental | read_only / best_effort / not_applicable | list_quarantined | listQuarantined | 23B preserve routes |
| host.ingress.quarantine.reprocess | ingress.reprocess | experimental | reversible_containment / required / not_applicable | reprocess_quarantined | reprocessQuarantined | 23B preserve routes |
| host.schedule.backfill | schedule.backfill | experimental | reversible_containment / required / not_applicable | trigger | trigger | 23B preserve routes |
| host.schedule.trigger | schedule.control | experimental | reversible_containment / required / not_applicable | backfill | backfill | 23B preserve routes |
| host.status | host.status.read | stable | read_only / best_effort / not_applicable | status | status | 23B preserve routes |
| host.workers.list | host.status.read | experimental | read_only / best_effort / not_applicable | list_workers | listWorkers | 23B preserve routes |
| host.workflow.tag.move | registry.tag.move | stable | registry / required / restore_previous_tag | move_workflow_tag | moveWorkflowTag | 23B preserve routes |
| host.workflow.tag_history.read | host.status.read | stable | read_only / best_effort / not_applicable | gap | gap | 23A add workflow_tag_history / workflowTagHistory |
| host.workflow.version.disable | registry.version.disable | experimental | reversible_containment / best_effort / enable_version | disable_workflow_version | disableWorkflowVersion | 23B preserve routes |
| host.workflow.version.enable | registry.version.disable | experimental | registry / best_effort / disable_version | enable_workflow_version | enableWorkflowVersion | 23B preserve routes |
| host.workflow.versions.read | registry.versions.read | stable | read_only / best_effort / not_applicable | workflow_versions | workflowVersions | 23B preserve routes |
| host.execution.migration.apply | execution.migrate.apply | experimental | registry / required / not_applicable | apply | apply | 20B scoped receipt |
| host.execution.pins.repin | execution.repin | experimental | registry / required / not_applicable | repin | repinExecution | 23A add TS executions.repin above wire |
| host.execution.migration.receipt.read | execution.migrate.read | experimental | read_only / best_effort / not_applicable | receipt | receipt | 20B scoped receipt |
| host.execution.migration.plan | execution.migrate.plan | experimental | read_only / best_effort / not_applicable | plan | plan | 20B scoped receipt |
