import { C as Schedules, D as StartOptions, E as Migrations, O as WorkflowTarget, S as ScheduleWriteReceipt, T as MigrationApplyOptions, _ as ScheduleOccurrencesReceipt, a as Diagnostics, b as ScheduleStatus, c as Plugins, d as WorkflowRegistrationBatchOptions, f as Workflows, g as ScheduleOccurrenceSkipReason, h as ScheduleOccurrenceSkipCode, i as Activations, l as PromiseOperations, m as ScheduleOccurrenceResult, o as Events, p as ScheduleOccurrenceOutcome, r as FlektorCreateOptions, s as Executions, t as Flektor, u as WorkflowRegistrationBatchItem, v as SchedulePage, w as BatchOperations, x as ScheduleTarget, y as ScheduleRecord } from "./session-<chunk>.js";
import { $ as UpdateResult, A as PendingGate$1, At as HostServerOptions, Bt as PortStreamAdapter, C as HostOptions, Ct as HostRetentionOptions, D as NodeTestResult, Dt as HostSchemaSecretRef, E as NodeTestHandle, Et as HostSchemaRuntimeHost, Ft as AdapterSource, G as WorkflowDocumentDefinition, Ht as RemoteAdapter, I as StartNodeTestOptions, It as FlektorAdapters, J as QueryConsistency, K as WorkflowRegistration, L as TimelinePage, Lt as ObservabilityAdapters, M as PendingStatus, Mt as HostWorkerOptions, N as ReplayExport, O as OperatorDefinition, Ot as HostSchemaWorker, P as RuntimeProfileSelector, Pt as AdapterBundle, Q as UpdateReceipt, R as TimelineQuery, Rt as PersistenceAdapters, St as HostProfileSelection, Tt as HostSchemaConnectorBinding, Ut as ExecutionStatus, V as WorkflowDefinition, Vt as QueueAdapters, X as QueryResult, Y as QueryOptions, Z as SignalReceipt, _ as ExecutionVisibilityCountRequest, _t as HostCasRetryOptions, a as EventPublishOptions, at as PromiseStatus, b as FlektorConnection, bt as HostListenerOptions, c as ExecutionEvent, d as ExecutionQuery, et as UpdateState, f as ExecutionReference, g as ExecutionVisibilityCount, gt as HostCapacityOptions, h as ExecutionStatusSnapshot, ht as HostCacheOptions, i as ControlInfo, it as PromiseRef, j as PendingGateReceipt$1, jt as HostSessionOptions, k as OperatorRegistration, kt as HostSecurityOptions, l as ExecutionHandle, m as ExecutionSnapshot, mt as HostAdminOptions, n as ComponentBootstrapOptions, nt as PromiseOptions, o as EventStreamOptions, ot as PromiseView, p as ExecutionResult, pt as AdminRole, q as MessageOptions, r as ControlAction, rt as PromiseReceipt, s as ExecutionControlAction, t as CommandReceiptResult, tt as PromiseError, u as ExecutionPage, v as ExecutionVisibilityPage, vt as HostDurabilityOptions, w as Int64Input, wt as HostRuntimeOptions, x as FlektorOperatorDefinition, xt as HostObservabilityOptions, y as ExecutionVisibilityQuery, yt as HostLimitsOptions, z as ValidationReport, zt as PortAdapter } from "./runtime-<chunk>.js";
import { $ as Job, A as PurgeReport, B as ExecutionEventPage, C as ExecutionView, D as NodeClaimRenewal, E as NodeClaim, F as TransitionCommit, G as PendingGateReleaseRequest, H as PendingGate, I as TransitionDelta, J as ControlReceiptClaimOutcome, K as PendingGateScope, L as WorkflowRegistryDecision, M as RetentionMarks, N as StartRequest, O as NodeClaimRequest, P as SuccessfulExecutionRef, Q as ControlReceiptRecord, R as EventEnvelope, S as ExecutionStore, T as InvocationReceipt, U as PendingGateHoldRequest, V as StateMutationSummary, W as PendingGateReceipt, X as ControlReceiptCommit, Y as ControlReceiptClaimRequest, Z as ControlReceiptIdentity, _ as MetricRecord, a as StateEntry, at as QueueControlAction, b as RuntimeEventSink, c as StateKeyPage, d as StateOperation, et as JobConsumer, f as StateScope, g as LogSink, h as LogRecord, i as StateDiff, it as JobQueue, j as PurgeScope, k as NormalizedTransition, l as StateLookup, lt as PersistenceCapabilities, m as LogLevel, n as HydratedState, nt as JobControlContext, o as StateHydration, ot as QueueControlReceipt, p as StateStorePort, pt as WorkflowRef, q as ControlReceiptClaim, r as StateCommit, rt as JobDelivery, s as StateKey, st as QueueControlRequest, tt as JobControl, u as StateMutation, ut as RequiredCapability, v as MetricsSink, w as FeatureDecisionSnapshot, x as ExecutionRef, y as RuntimeEvent, z as ExecutionEvent$1 } from "./bridge-<chunk>.js";
import { A as hostAdminScope, B as HostAdminWorkerListOptions, Bn as ResolvedFeatureDecision, F as HostAdminClientOptions, H as HostAdminWorkerSummary, I as HostAdminCommand, L as HostAdminDrainOptions, Lt as FeatureDecisionDescriptor, M as HostAdminEgressOriginRule, N as HostAdminEgressPolicy, Ot as EffectiveConfig, P as HostAdminSessionRevocation, R as HostAdminPauseOptions, Rt as FeatureDecisionSnapshot$1, U as RuntimeConfigRejection, V as HostAdminWorkerPage, X as PortWireRequest, _n as MigrationWaitSummary, at as AdminReceipt, ct as HostAdminScope, dn as MigrationActivationSummary, et as DurationMs, fn as MigrationBlocker, gn as MigrationVersionDigest, hn as MigrationReceipt, it as AdminCommandState, j as HostAdminAcceptedTokenWindow, k as HostAdminClient, kt as EffectiveConfigEntry, mn as MigrationPlanStep, nt as PortCallContext, ot as AdminStatus, pn as MigrationPlan, q as RuntimeConfigSnapshot, rt as TimestampMs, st as CredentialTokenScope, tt as MaybePromise, z as HostAdminScopeOptions, zt as FeatureDecisionType } from "./index-<chunk>.js";
/** Generated from contracts/1.0.0/operations.json. Do not edit. */
export declare const ADMIN_PERMISSIONS: readonly ["host.status.read", "host.admission.control", "host.drain", "host.quota.configure", "host.organization.offboard", "config.apply", "registry.tag.move", "registry.version.disable", "registry.versions.read", "worker.drain", "plugin.activate", "plugin.retire", "credential.rotate", "egress.control", "schedule.control", "schedule.backfill", "ingress.reprocess", "deployment.read", "deployment.rollout", "execution.migrate.plan", "execution.migrate.apply", "execution.migrate.read", "execution.repin", "execution.bulk", "execution.terminate"];
type AdminPermission = (typeof ADMIN_PERMISSIONS)[number];
export declare const ADMIN_ROLES: readonly ["workflow_user", "tenant_operator", "migration_operator", "host_administrator"];
type AdminRoleName = (typeof ADMIN_ROLES)[number];
export declare const ADMIN_ROLE_PERMISSIONS: Readonly<{
  readonly workflow_user: readonly string[];
  readonly tenant_operator: readonly string[];
  readonly migration_operator: readonly string[];
  readonly host_administrator: readonly string[];
}>;
export declare const HOST_ADMIN_OPERATIONS: readonly [{
  readonly name: "host.admin_receipt.read";
  readonly permission: "host.status.read";
  readonly stability: "stable";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.admission.pause";
  readonly permission: "host.admission.control";
  readonly stability: "stable";
  readonly changeClass: "reversible_containment";
  readonly rollback: "resume_admission";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.admission.resume";
  readonly permission: "host.admission.control";
  readonly stability: "stable";
  readonly changeClass: "reversible_containment";
  readonly rollback: "pause_admission";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.config.apply";
  readonly permission: "config.apply";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "rollback_config";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.config.rollback";
  readonly permission: "config.apply";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "apply_config";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.quota.set";
  readonly permission: "host.quota.configure";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.usage.read";
  readonly permission: "host.status.read";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.organization.offboard.preview";
  readonly permission: "host.organization.offboard";
  readonly stability: "experimental";
  readonly changeClass: "destructive";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.organization.offboard.apply";
  readonly permission: "host.organization.offboard";
  readonly stability: "experimental";
  readonly changeClass: "destructive";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.organization.offboard.receipt.read";
  readonly permission: "host.organization.offboard";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.credential.session.revoke";
  readonly permission: "credential.rotate";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.credential.token.set_accepted";
  readonly permission: "credential.rotate";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "set_accepted_tokens";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.deployment.build.set_state";
  readonly permission: "deployment.rollout";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.deployment.read";
  readonly permission: "deployment.read";
  readonly stability: "stable";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.deployment.rollout.set_policy";
  readonly permission: "deployment.rollout";
  readonly stability: "stable";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.drain";
  readonly permission: "host.drain";
  readonly stability: "stable";
  readonly changeClass: "reversible_containment";
  readonly rollback: "resume_admission";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.egress.policy.apply";
  readonly permission: "egress.control";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "apply_previous_policy";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.egress.policy.read";
  readonly permission: "host.status.read";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.operators.allow_set.read";
  readonly permission: "host.status.read";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.operators.allow";
  readonly permission: "plugin.activate";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["local", "remote"];
}, {
  readonly name: "host.ingress.quarantine.reprocess";
  readonly permission: "ingress.reprocess";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.schedule.backfill";
  readonly permission: "schedule.backfill";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.schedule.trigger";
  readonly permission: "schedule.control";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.status";
  readonly permission: "host.status.read";
  readonly stability: "stable";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workers.list";
  readonly permission: "host.status.read";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workflow.tag.move";
  readonly permission: "registry.tag.move";
  readonly stability: "stable";
  readonly changeClass: "registry";
  readonly rollback: "restore_previous_tag";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workflow.tag_history.read";
  readonly permission: "host.status.read";
  readonly stability: "stable";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workflow.version.disable";
  readonly permission: "registry.version.disable";
  readonly stability: "experimental";
  readonly changeClass: "reversible_containment";
  readonly rollback: "enable_version";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workflow.version.enable";
  readonly permission: "registry.version.disable";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "disable_version";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.workflow.versions.read";
  readonly permission: "registry.versions.read";
  readonly stability: "stable";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.execution.migration.apply";
  readonly permission: "execution.migrate.apply";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.execution.pins.repin";
  readonly permission: "execution.repin";
  readonly stability: "experimental";
  readonly changeClass: "registry";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "required";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.execution.migration.receipt.read";
  readonly permission: "execution.migrate.read";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}, {
  readonly name: "host.execution.migration.plan";
  readonly permission: "execution.migrate.plan";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
}];
type HostAdminOperation = (typeof HOST_ADMIN_OPERATIONS)[number];
export { Activations, type AdapterBundle, type AdapterSource, type AdminCommandState, type AdminPermission, type AdminReceipt, type AdminRole, type AdminRoleName, type AdminStatus, BatchOperations, type CommandReceiptResult, type ComponentBootstrapOptions, type ControlAction, type ControlInfo, type ControlReceiptClaim, type ControlReceiptClaimOutcome, type ControlReceiptClaimRequest, type ControlReceiptCommit, type ControlReceiptIdentity, type ControlReceiptRecord, type CredentialTokenScope, Diagnostics, type DurationMs, type EffectiveConfig, type EffectiveConfigEntry, type EventEnvelope, type EventPublishOptions, type EventStreamOptions, Events, type ExecutionControlAction, type ExecutionEvent, type ExecutionEventPage, type ExecutionHandle, type ExecutionPage, type ExecutionQuery, type ExecutionRef, type ExecutionReference, type ExecutionResult, type ExecutionSnapshot, type ExecutionStatus, type ExecutionStatusSnapshot, type ExecutionStore, type ExecutionEvent$1 as ExecutionStoreEvent, type FeatureDecisionSnapshot as ExecutionStoreFeatureDecisionSnapshot, type PendingGate as ExecutionStorePendingGate, type PendingGateReceipt as ExecutionStorePendingGateReceipt, type ExecutionView, type ExecutionVisibilityCount, type ExecutionVisibilityCountRequest, type ExecutionVisibilityPage, type ExecutionVisibilityQuery, Executions, type FeatureDecisionDescriptor, type FeatureDecisionSnapshot$1 as FeatureDecisionSnapshot, type FeatureDecisionType, Flektor, type FlektorAdapters, type FlektorConnection, type FlektorCreateOptions, type FlektorOperatorDefinition, type HostAdminAcceptedTokenWindow, HostAdminClient, type HostAdminClientOptions, type HostAdminCommand, type HostAdminDrainOptions, type HostAdminEgressOriginRule, type HostAdminEgressPolicy, type HostAdminOperation, type HostAdminOptions, type HostAdminPauseOptions, type HostAdminScope, type HostAdminScopeOptions, type HostAdminSessionRevocation, type HostAdminWorkerListOptions, type HostAdminWorkerPage, type HostAdminWorkerSummary, type HostCacheOptions, type HostCapacityOptions, type HostCasRetryOptions, type HostDurabilityOptions, type HostLimitsOptions, type HostListenerOptions, type HostObservabilityOptions, type HostOptions, type HostProfileSelection, type HostRetentionOptions, type HostRuntimeOptions, type HostSchemaConnectorBinding, type HostSchemaRuntimeHost, type HostSchemaSecretRef, type HostSchemaWorker, type HostSecurityOptions, type HostServerOptions, type HostSessionOptions, type HostWorkerOptions, type HydratedState, type Int64Input, type InvocationReceipt, type Job, type JobConsumer, type JobControl, type JobControlContext, type JobDelivery, type JobQueue, type LogLevel, type LogRecord, type LogSink, type MaybePromise, type MessageOptions, type MetricRecord, type MetricsSink, type MigrationActivationSummary, MigrationApplyOptions, type MigrationBlocker, type MigrationPlan, type MigrationPlanStep, type MigrationReceipt, type MigrationVersionDigest, type MigrationWaitSummary, Migrations, type NodeClaim, type NodeClaimRenewal, type NodeClaimRequest, type NodeTestHandle, type NodeTestResult, type NormalizedTransition, type ObservabilityAdapters, type OperatorDefinition, type OperatorRegistration, type PendingGate$1 as PendingGate, type PendingGateHoldRequest, type PendingGateReceipt$1 as PendingGateReceipt, type PendingGateReleaseRequest, type PendingGateScope, type PendingStatus, type PersistenceAdapters, type PersistenceCapabilities, Plugins, type PortAdapter, type PortCallContext, type PortWireRequest as PortRequest, type PortStreamAdapter, type PromiseError, PromiseOperations, type PromiseOptions, type PromiseReceipt, type PromiseRef, type PromiseStatus, type PromiseView, type PurgeReport, type PurgeScope, type QueryConsistency, type QueryOptions, type QueryResult, type QueueAdapters, type QueueControlAction, type QueueControlReceipt, type QueueControlRequest, type RemoteAdapter, type ReplayExport, type RequiredCapability, type ResolvedFeatureDecision, type RetentionMarks, type RuntimeConfigRejection, type RuntimeConfigSnapshot, type RuntimeEvent, type RuntimeEventSink, type RuntimeProfileSelector, type ScheduleOccurrenceOutcome, type ScheduleOccurrenceResult, type ScheduleOccurrenceSkipCode, type ScheduleOccurrenceSkipReason, type ScheduleOccurrencesReceipt, type SchedulePage, type ScheduleRecord, type ScheduleStatus, type ScheduleTarget, type ScheduleWriteReceipt, Schedules, type SignalReceipt, type StartNodeTestOptions, type StartOptions, type StartRequest, type StateCommit, type StateDiff, type StateEntry, type StateHydration, type StateKey, type StateKeyPage, type StateLookup, type StateMutation, type StateMutationSummary, type StateOperation, type StateScope, type StateStorePort, type SuccessfulExecutionRef, type TimelinePage, type TimelineQuery, type TimestampMs, type TransitionCommit, type TransitionDelta, type UpdateReceipt, type UpdateResult, type UpdateState, type ValidationReport, type WorkflowDefinition, type WorkflowDocumentDefinition, WorkflowRef, type WorkflowRegistration, type WorkflowRegistrationBatchItem, type WorkflowRegistrationBatchOptions, type WorkflowRegistryDecision, type WorkflowTarget, Workflows, hostAdminScope };