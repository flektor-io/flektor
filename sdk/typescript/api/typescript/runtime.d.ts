import { Activations, BackfillScheduleOptions, BatchOperations, CreateScheduleOptions, Diagnostics, Events, Executions, Flektor, FlektorCreateOptions, MigrationApplyOptions, Migrations, Plugins, PromiseOperations, ScheduleCommandOptions, ScheduleExpression, ScheduleOccurrenceOutcome, ScheduleOccurrenceResult, ScheduleOccurrenceSkipCode, ScheduleOccurrenceSkipReason, ScheduleOccurrencesReceipt, ScheduleOverlap, SchedulePage, ScheduleRecord, ScheduleRevisionOptions, ScheduleSpec, ScheduleStatus, ScheduleTarget, ScheduleWriteReceipt, ScheduledWorkflow, Schedules, StartOptions, TriggerScheduleOptions, UpdateScheduleOptions, WorkflowRegistrationBatchItem, WorkflowRegistrationBatchOptions, WorkflowTarget, Workflows } from "./session-<chunk>.js";
import { AdapterBundle, AdapterSource, AdminRole, ApplicationFunctions, BundledConnector, BundledConnectorName, CommandReceiptResult, ComponentBootstrapOptions, ControlAction, ControlInfo, EventPublishOptions, EventStreamOptions, ExecutionControlAction, ExecutionEvent, ExecutionHandle, ExecutionPage, ExecutionQuery, ExecutionReference, ExecutionResult, ExecutionSnapshot, ExecutionStatus, ExecutionStatusSnapshot, ExecutionVisibilityCount, ExecutionVisibilityCountRequest, ExecutionVisibilityPage, ExecutionVisibilityQuery, FlektorAdapters, FlektorConnection, FlektorOperatorDefinition, HostAdapterSections, HostAdminOptions, HostBusinessAuditOptions, HostCacheOptions, HostCapacityOptions, HostCasRetryOptions, HostCoordinationOptions, HostDurabilityOptions, HostHttpIngressOptions, HostJobQueueOptions, HostLimitsOptions, HostListenerOptions, HostObjectStorageOptions, HostObservabilityOptions, HostOptions, HostProfileSelection, HostQueueOptions, HostRetentionOptions, HostRuntimeOptions, HostSchemaConnectorBinding, HostSchemaHostEventSource, HostSchemaRuntimeHost, HostSchemaSecretRef, HostSchemaWorker, HostSecretsOptions, HostSecurityOptions, HostServerOptions, HostSessionOptions, HostWorkerOptions, Int64Input, MessageOptions, NodeTestHandle, NodeTestResult, ObservabilityAdapters, OperatorDefinition, OperatorRegistration, PendingGate as PendingGate$1, PendingGateReceipt as PendingGateReceipt$1, PendingStatus, PersistenceAdapters, PortAdapter, PortStreamAdapter, PromiseError, PromiseOptions, PromiseReceipt, PromiseRef, PromiseStatus, PromiseView, QueryConsistency, QueryOptions, QueryResult, QueueAdapters, RemoteAdapter, ReplayExport, RuntimeProfileSelector, SignalReceipt, SourceBindingOptions, StartNodeTestOptions, TimelinePage, TimelineQuery, UpdateReceipt, UpdateResult, UpdateState, ValidationReport, WorkflowDefinition, WorkflowDocumentDefinition, WorkflowRegistration } from "./runtime-<chunk>.js";
import { ManagedNativeProfile } from "./native-<chunk>.js";
import { ControlReceiptClaim, ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptCommit, ControlReceiptIdentity, ControlReceiptRecord, EventEnvelope, ExecutionEvent as ExecutionEvent$1, ExecutionEventPage, ExecutionRef, ExecutionStore, ExecutionView, FeatureDecisionSnapshot, HydratedState, InvocationReceipt, Job, JobConsumer, JobControl, JobControlContext, JobDelivery, JobQueue, LogLevel, LogRecord, LogSink, MetricRecord, MetricsSink, NodeClaim, NodeClaimRenewal, NodeClaimRequest, NormalizedTransition, PendingGate, PendingGateHoldRequest, PendingGateReceipt, PendingGateReleaseRequest, PendingGateScope, PersistenceCapabilities, PurgeReport, PurgeScope, QueueControlAction, QueueControlReceipt, QueueControlRequest, RequiredCapability, RetentionMarks, RuntimeEvent, RuntimeEventSink, RuntimeEventType, StartRequest, StateCommit, StateDiff, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup, StateMutation, StateMutationSummary, StateOperation, StateScope, StateStorePort, SuccessfulExecutionRef, TransitionCommit, TransitionDelta, WorkflowRef, WorkflowRegistryDecision } from "./bridge-<chunk>.js";
import { AdminCommandState, AdminReceipt, AdminStatus, CredentialTokenScope, DurationMs, EffectiveConfig, EffectiveConfigEntry, FeatureDecisionDescriptor, FeatureDecisionSnapshot as FeatureDecisionSnapshot$1, FeatureDecisionType, HostAdminAcceptedTokenWindow, HostAdminClient, HostAdminClientOptions, HostAdminCommand, HostAdminDrainOptions, HostAdminEgressOriginRule, HostAdminEgressPolicy, HostAdminPauseOptions, HostAdminScope, HostAdminScopeOptions, HostAdminSessionRevocation, HostAdminWorkerListOptions, HostAdminWorkerPage, HostAdminWorkerSummary, HumanTaskView, MaybePromise, MigrationActivationSummary, MigrationBlocker, MigrationPlan, MigrationPlanStep, MigrationReceipt, MigrationVersionDigest, MigrationWaitSummary, PortCallContext, PortWireRequest, ResolvedFeatureDecision, RuntimeConfigRejection, RuntimeConfigSnapshot, TimestampMs, hostAdminScope } from "./index-<chunk>.js";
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
  readonly name: "host.ingress.quarantine.list";
  readonly permission: "ingress.reprocess";
  readonly stability: "experimental";
  readonly changeClass: "read_only";
  readonly rollback: "not_applicable";
  readonly auditPolicy: "best_effort";
  readonly nature: readonly ["remote"];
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
export { Activations, type AdapterBundle, type AdapterSource, type AdminCommandState, type AdminPermission, type AdminReceipt, type AdminRole, type AdminRoleName, type AdminStatus, type ApplicationFunctions, type BackfillScheduleOptions, BatchOperations, type BundledConnector, type BundledConnectorName, type CommandReceiptResult, type ComponentBootstrapOptions, type ControlAction, type ControlInfo, type ControlReceiptClaim, type ControlReceiptClaimOutcome, type ControlReceiptClaimRequest, type ControlReceiptCommit, type ControlReceiptIdentity, type ControlReceiptRecord, type CreateScheduleOptions, type CredentialTokenScope, Diagnostics, type DurationMs, type EffectiveConfig, type EffectiveConfigEntry, type EventEnvelope, type EventPublishOptions, type EventStreamOptions, Events, type ExecutionControlAction, type ExecutionEvent, type ExecutionEventPage, type ExecutionHandle, type ExecutionPage, type ExecutionQuery, type ExecutionRef, type ExecutionReference, type ExecutionResult, type ExecutionSnapshot, type ExecutionStatus, type ExecutionStatusSnapshot, type ExecutionStore, type ExecutionEvent$1 as ExecutionStoreEvent, type FeatureDecisionSnapshot as ExecutionStoreFeatureDecisionSnapshot, type PendingGate as ExecutionStorePendingGate, type PendingGateReceipt as ExecutionStorePendingGateReceipt, type ExecutionView, type ExecutionVisibilityCount, type ExecutionVisibilityCountRequest, type ExecutionVisibilityPage, type ExecutionVisibilityQuery, Executions, type FeatureDecisionDescriptor, type FeatureDecisionSnapshot$1 as FeatureDecisionSnapshot, type FeatureDecisionType, Flektor, type FlektorAdapters, type FlektorConnection, type FlektorCreateOptions, type FlektorOperatorDefinition, type HostAdapterSections, type HostAdminAcceptedTokenWindow, HostAdminClient, type HostAdminClientOptions, type HostAdminCommand, type HostAdminDrainOptions, type HostAdminEgressOriginRule, type HostAdminEgressPolicy, type HostAdminOperation, type HostAdminOptions, type HostAdminPauseOptions, type HostAdminScope, type HostAdminScopeOptions, type HostAdminSessionRevocation, type HostAdminWorkerListOptions, type HostAdminWorkerPage, type HostAdminWorkerSummary, type HostBusinessAuditOptions, type HostCacheOptions, type HostCapacityOptions, type HostCasRetryOptions, type HostCoordinationOptions, type HostDurabilityOptions, type HostHttpIngressOptions, type HostJobQueueOptions, type HostLimitsOptions, type HostListenerOptions, type HostObjectStorageOptions, type HostObservabilityOptions, type HostOptions, type HostProfileSelection, type HostQueueOptions, type HostRetentionOptions, type HostRuntimeOptions, type HostSchemaConnectorBinding, type HostSchemaHostEventSource, type HostSchemaRuntimeHost, type HostSchemaSecretRef, type HostSchemaWorker, type HostSecretsOptions, type HostSecurityOptions, type HostServerOptions, type HostSessionOptions, type HostWorkerOptions, type HumanTaskView, type HydratedState, type Int64Input, type InvocationReceipt, type Job, type JobConsumer, type JobControl, type JobControlContext, type JobDelivery, type JobQueue, type LogLevel, type LogRecord, type LogSink, type ManagedNativeProfile, type MaybePromise, type MessageOptions, type MetricRecord, type MetricsSink, type MigrationActivationSummary, MigrationApplyOptions, type MigrationBlocker, type MigrationPlan, type MigrationPlanStep, type MigrationReceipt, type MigrationVersionDigest, type MigrationWaitSummary, Migrations, type NodeClaim, type NodeClaimRenewal, type NodeClaimRequest, type NodeTestHandle, type NodeTestResult, type NormalizedTransition, type ObservabilityAdapters, type OperatorDefinition, type OperatorRegistration, type PendingGate$1 as PendingGate, type PendingGateHoldRequest, type PendingGateReceipt$1 as PendingGateReceipt, type PendingGateReleaseRequest, type PendingGateScope, type PendingStatus, type PersistenceAdapters, type PersistenceCapabilities, Plugins, type PortAdapter, type PortCallContext, type PortWireRequest as PortRequest, type PortStreamAdapter, type PromiseError, PromiseOperations, type PromiseOptions, type PromiseReceipt, type PromiseRef, type PromiseStatus, type PromiseView, type PurgeReport, type PurgeScope, type QueryConsistency, type QueryOptions, type QueryResult, type QueueAdapters, type QueueControlAction, type QueueControlReceipt, type QueueControlRequest, type RemoteAdapter, type ReplayExport, type RequiredCapability, type ResolvedFeatureDecision, type RetentionMarks, type RuntimeConfigRejection, type RuntimeConfigSnapshot, type RuntimeEvent, type RuntimeEventSink, type RuntimeEventType, type RuntimeProfileSelector, type ScheduleCommandOptions, type ScheduleExpression, type ScheduleOccurrenceOutcome, type ScheduleOccurrenceResult, type ScheduleOccurrenceSkipCode, type ScheduleOccurrenceSkipReason, type ScheduleOccurrencesReceipt, type ScheduleOverlap, type SchedulePage, type ScheduleRecord, type ScheduleRevisionOptions, type ScheduleSpec, type ScheduleStatus, type ScheduleTarget, type ScheduleWriteReceipt, type ScheduledWorkflow, Schedules, type SignalReceipt, type SourceBindingOptions, type StartNodeTestOptions, type StartOptions, type StartRequest, type StateCommit, type StateDiff, type StateEntry, type StateHydration, type StateKey, type StateKeyPage, type StateLookup, type StateMutation, type StateMutationSummary, type StateOperation, type StateScope, type StateStorePort, type SuccessfulExecutionRef, type TimelinePage, type TimelineQuery, type TimestampMs, type TransitionCommit, type TransitionDelta, type TriggerScheduleOptions, type UpdateReceipt, type UpdateResult, type UpdateScheduleOptions, type UpdateState, type ValidationReport, type WorkflowDefinition, type WorkflowDocumentDefinition, WorkflowRef, type WorkflowRegistration, type WorkflowRegistrationBatchItem, type WorkflowRegistrationBatchOptions, type WorkflowRegistryDecision, type WorkflowTarget, Workflows, hostAdminScope };