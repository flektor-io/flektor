//! Implements the control-service contract against the embedded runtime.

use std::process::id as ProcessId;
use std::time::Instant as StdTimeInstant;
use tokio::time::Instant as TokioTimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;
mod migration;

use super::batch_recovery::{BatchExecutionAuthority, BatchRateLimiter};
use super::node_test;
#[cfg(feature = "code")]
use crate::code::CodeWorkflowManifest;
#[cfg(feature = "code")]
use crate::code::host::CodeWorkflowArtifact;
use crate::contracts::ports::{
    AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY, AdminAuditEvent, AdminAuditEventInput,
    AdminAuditKind, AdminAuditPolicy, AuthorizationPermission, BatchControlAction,
    ControlReceiptClaim, ControlReceiptClaimOutcome, ControlReceiptClaimRequest,
    ControlReceiptCommit, ControlReceiptIdentity, ControlReceiptRecord, Effects,
    EngineMembershipQuery, EngineMembershipState, EventEnvelope, EventIngressRequest,
    EventIngressScope, ExecutionStore, HostDrainDisposition, HostDrainOutcome,
    MAX_ENGINE_LIST_LIMIT, MAX_REPLAY_PAGE_SIZE, MAX_SCHEDULE_PAGE_SIZE, MigrationReceiptRecord,
    SchedulePageRequest, ScheduleStatus, StateMigrationCommit, TransitionDelta, VerifiedIdentity,
    VisibilityQueryError,
};
use crate::core_runtime::internal::{EngineClusterMembershipStatus, panic_strategy_is_unwind};
use crate::domain::context::ControlReceiptContext;
use crate::domain::context::{ExecutionContext, NodeContext, ProductScope, ProfileSelector};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::runtime::{
    AdminCommandId, AdminScope, AdminSelector, AdminState, Idempotency, IdempotencyKey,
};
use crate::domain::state::{
    ExecutionView, FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, NodeClaim,
};
use crate::domain::utils::{CanonicalJson, Version};
#[cfg(feature = "code")]
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionDigest, DefinitionProvenance, ReceiptOutcome, WorkflowProgram,
};
use crate::domain::workflow::{
    MigrationPlan, MigrationPlanningError, MigrationReceipt, MigrationVersionDigest,
    RemoteReference, VersionSelector, WorkflowDocument, WorkflowRegistration,
};
use crate::domain::workflow::{SourceBinding, SourceBindingTarget};
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::plugin_status::HostPluginState;
use crate::engine_core::host::product::FlektorRuntime;
use crate::engine_core::host::status::{
    AdmissionStatus, HOST_STATUS_DEADLINE, HostStatus, HostStatusError, PackageCompositionState,
    StatusObservation,
};
use crate::engine_core::internal::WorkerLifecycle;
use crate::engine_core::internal::{
    AuthoringWorkflow, ControlScope, EffectiveConfigView, ExecutionControlRequest,
    ExecutionRef as CoreExecutionRef, RemoteControlAction, RestartAsNewSelector, RestartReceipt,
    RestartReceiptOutcome, StartOptions,
};
use crate::protocol_impl::control::{
    CONTROL_PROTOCOL, CONTROL_VERSION, ControlError, ControlErrorCode, ControlEventStream,
    ControlHost, ControlRequestContext, host_descriptor, pending_gate_receipt_message,
    pending_status_message,
};
#[cfg(feature = "code")]
use crate::protocol_impl::embedded_host::conversion::registration_response;
use crate::protocol_impl::embedded_host::conversion::{
    canonical_document_digest, control_scope, core_error, core_ref, detail, ensure_scope,
    execution_ref, registry_error, remote_resolution_error, runtime_core_error,
    runtime_core_error_for, summary, timeline_entry,
};
use crate::protocol_impl::embedded_host::{
    EmbeddedControlHost, EmbeddedWatchState, GraphRegistrationMetadata, RESULT_SUBSCRIPTION_WAIT,
    RemoteRegistrationMetadata, ReservationStart, result_session_key, result_session_key_for_view,
};
#[cfg(feature = "code")]
use crate::protocol_impl::flektor_code_v1::RegisterWorkflowRequest;
use crate::protocol_impl::flektor_control_v1 as pb;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const HOST_CAPACITY_PATHS: &[&str] = &[
    "allowPrivateNetworks",
    "errorResponseMaxBytes",
    "responseMaxBytes",
    "resultReservationMs",
];

const CONTROL_RECEIPT_LEASE_MS: u64 = 30_000;

mod execution;
mod ingress;
mod queries;
mod workflow;
mod workflow_api;
const DEFAULT_TIMELINE_PAGE_SIZE: usize = 50;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct TimelineCursor {
    version: u8,
    query_fingerprint: String,
    after_sequence: u64,
}

fn timeline_query_fingerprint(
    scope: &ControlScope,
    execution: &CoreExecutionRef,
    node_ids: &[String],
    event_kinds: &[String],
) -> Result<String, ControlError> {
    let query = serde_json::to_vec(&(
        &scope.organization,
        &scope.namespace,
        &scope.environment,
        &execution.execution_id,
        &execution.run_id,
        node_ids,
        event_kinds,
    ))
    .map_err(|_| ControlError::invalid("timeline cursor could not be encoded"))?;
    Ok(hex::encode(Sha256::digest(query)))
}

fn decode_timeline_cursor(
    token: &str,
    scope: &ControlScope,
    execution: &CoreExecutionRef,
    node_ids: &[String],
    event_kinds: &[String],
) -> Result<Option<u64>, ControlError> {
    if token.is_empty() {
        return Ok(None);
    }
    let invalid = || ControlError::invalid("timeline cursor is invalid for this request");
    if token.len() > 512 {
        return Err(invalid());
    }
    let bytes = hex::decode(token).map_err(|_| invalid())?;
    let cursor: TimelineCursor = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    let fingerprint = timeline_query_fingerprint(scope, execution, node_ids, event_kinds)?;
    if cursor.version != 1 || cursor.query_fingerprint != fingerprint {
        return Err(invalid());
    }
    Ok(Some(cursor.after_sequence))
}

fn encode_timeline_cursor(
    after_sequence: u64,
    scope: &ControlScope,
    execution: &CoreExecutionRef,
    node_ids: &[String],
    event_kinds: &[String],
) -> Result<String, ControlError> {
    let cursor = TimelineCursor {
        version: 1,
        query_fingerprint: timeline_query_fingerprint(scope, execution, node_ids, event_kinds)?,
        after_sequence,
    };
    serde_json::to_vec(&cursor)
        .map(hex::encode)
        .map_err(|_| ControlError::invalid("timeline cursor could not be encoded"))
}

struct PreparedMigration {
    store: Arc<dyn ExecutionStore>,
    node_context: NodeContext,
    view: ExecutionView,
    target: WorkflowRegistration,
    plan: MigrationPlan,
    claims: Vec<NodeClaim>,
}

struct MigrationAuditRequest<'a> {
    identity: &'a VerifiedIdentity,
    scope: &'a ProductScope,
    workflow_id: &'a str,
    command_id: &'a str,
    expected_revision: u64,
    kind: AdminAuditKind,
    state: AdminState,
    applied_revision: Option<u64>,
}

struct MigrationFingerprintInput<'a> {
    scope: &'a ProductScope,
    execution: &'a CoreExecutionRef,
    request: &'a pb::ApplyMigrationRequest,
    plan_expires_at: DateTime<Utc>,
}

struct ClaimedMigration<'a> {
    control_scope: &'a ControlScope,
    product_scope: &'a ProductScope,
    execution: &'a CoreExecutionRef,
    request: &'a pb::ApplyMigrationRequest,
    plan_expires_at: DateTime<Utc>,
    principal: String,
    store: &'a dyn ExecutionStore,
    claim: &'a ControlReceiptClaim,
}

pub(super) fn effective_config_response(
    view: &EffectiveConfigView,
    result_reservation_ms: u64,
    capacity_findings: &[Value],
    observation: &StatusObservation,
) -> pb::GetEffectiveConfigResponse {
    let mut entries = view
        .entries
        .iter()
        .filter(|entry| exportable_config_path(&entry.path))
        .map(|entry| pb::EffectiveConfigEntry {
            path: entry.path.clone(),
            value_json: json_text(&entry.value),
            origin: entry.origin.as_str().to_owned(),
            mutability: entry.mutability.to_owned(),
            pending_restart: entry.pending_restart,
            desired_value_json: entry
                .desired_value
                .as_ref()
                .map(json_text)
                .unwrap_or_default(),
            observation: Some(status_observation_message(observation)),
        })
        .collect::<Vec<_>>();
    let reservation = json!(result_reservation_ms);
    if exportable_host_option("resultReservationMs", &reservation) {
        entries.push(pb::EffectiveConfigEntry {
            path: "resultReservationMs".to_owned(),
            value_json: json_text(&reservation),
            origin: "option".to_owned(),
            mutability: "startupOnly".to_owned(),
            pending_restart: false,
            desired_value_json: String::new(),
            observation: Some(status_observation_message(observation)),
        });
    }
    entries.push(pb::EffectiveConfigEntry {
        path: "capacity.findings".to_owned(),
        value_json: json_text(&json!(capacity_findings)),
        origin: "startupCheck".to_owned(),
        mutability: "startupOnly".to_owned(),
        pending_restart: false,
        desired_value_json: String::new(),
        observation: Some(status_observation_message(observation)),
    });
    pb::GetEffectiveConfigResponse {
        revision: view.revision.clone(),
        fingerprint: view.fingerprint.clone(),
        entries,
        desired_revision: view.desired_revision.clone().unwrap_or_default(),
        reloads_applied: view.reloads_applied,
        reloads_rejected: view.reloads_rejected,
        last_error: String::new(),
        pending_restart_paths: view.pending_restart_paths.clone(),
        last_rejection: view
            .last_rejection
            .as_ref()
            .map(|rejection| pb::RuntimeConfigRejection {
                code: rejection.code.clone(),
                keys: rejection.keys.clone(),
            }),
        generated_at: Utc::now().to_rfc3339(),
        observation: Some(status_observation_message(observation)),
    }
}

fn status_observation_message(observation: &StatusObservation) -> pb::HostStatusObservation {
    pb::HostStatusObservation {
        observed_at: observation.observed_at.to_rfc3339(),
        source: observation.source.into(),
        max_age_ms: observation.max_age_ms,
    }
}

pub(super) fn host_status_response(
    status: HostStatus,
    schedules: pb::HostScheduleStatus,
    cluster: EngineClusterMembershipStatus,
    credit_stalled_streams: u64,
    credit_stalls_observation: &StatusObservation,
    last_drain: Option<HostDrainOutcome>,
) -> pb::GetHostStatusResponse {
    let config = status.config;
    let registry = status.registry;
    let worker = status.worker;
    let membership = status.membership;
    let readiness = status.readiness;
    let cluster_observation = if cluster.available {
        StatusObservation::live()
    } else {
        StatusObservation::process_local()
    };
    pb::GetHostStatusResponse {
        lifecycle: match status.lifecycle {
            HostLifecycleState::Built => "built",
            HostLifecycleState::Started => "started",
            HostLifecycleState::Draining => "draining",
            HostLifecycleState::Shutdown => "shutdown",
        }
        .into(),
        admission: match status.admission {
            AdmissionStatus::Open => "open",
            AdmissionStatus::Paused => "paused",
            AdmissionStatus::Unknown => "unknown",
        }
        .into(),
        retained_payloads: None,
        panic_strategy: if panic_strategy_is_unwind() {
            "unwind"
        } else {
            "abort"
        }
        .into(),
        config: Some(pb::HostConfigStatus {
            revision: config.revision,
            fingerprint: config.fingerprint,
            loaded_at: config
                .loaded_at
                .map_or_else(String::new, |value| value.to_rfc3339()),
            desired_revision: config.desired_revision.unwrap_or_default(),
            pending_restart_paths: config.pending_restart_paths,
            dynamic_paths: config.dynamic_paths,
            after_drain_paths: config.after_drain_paths,
            restart_paths: config.restart_paths,
            reloads_applied: config.reloads_applied,
            reloads_rejected: config.reloads_rejected,
            last_error_code: String::new(),
            last_error_field: String::new(),
            apply_failed_reloads: config.apply_failed_reloads,
            configuration_revision: config.configuration_revision,
            last_rejection: config
                .last_rejection
                .map(|rejection| pb::RuntimeConfigRejection {
                    code: rejection.code,
                    keys: rejection.keys,
                }),
            observation: Some(status_observation_message(&config.observation)),
        }),
        registry: Some(pb::HostRegistryStatus {
            catalog_fingerprint: registry.catalog_fingerprint,
            workflow_tags: registry
                .workflow_tags
                .into_iter()
                .map(|binding| pb::HostWorkflowTag {
                    registry_key: binding.registry_key,
                    tag: binding.tag,
                    version: binding.version,
                })
                .collect(),
            workflow_tags_truncated: registry.workflow_tags_truncated,
            workflow_usage: registry
                .workflow_usage
                .into_iter()
                .map(|usage| pb::HostWorkflowUsage {
                    workflow_id: usage.workflow_id,
                    version: usage.version,
                    active_executions: usage.active_executions,
                })
                .collect(),
            package_usage: registry
                .package_usage
                .into_iter()
                .map(|usage| pb::HostPackageUsage {
                    package_id: usage.package_id,
                    version: usage.version,
                    active_executions: usage.active_executions,
                })
                .collect(),
            usage_approximate: registry.usage_approximate,
            usage_truncated: registry.usage_truncated,
            observation: Some(status_observation_message(&registry.observation)),
            workflow_tags_observation: Some(status_observation_message(
                &registry.workflow_tags_observation,
            )),
            usage_observation: Some(status_observation_message(&registry.usage_observation)),
        }),
        worker: Some(pb::HostWorkerStatus {
            lifecycle: worker.lifecycle.map_or_else(
                || "not_started".into(),
                |lifecycle| {
                    match lifecycle {
                        WorkerLifecycle::Starting => "starting",
                        WorkerLifecycle::Running => "running",
                        WorkerLifecycle::Draining => "draining",
                        WorkerLifecycle::Stopped => "stopped",
                        WorkerLifecycle::Failed => "failed",
                    }
                    .into()
                },
            ),
            in_flight: worker.in_flight as u64,
            concurrency_effective: worker.concurrency_effective.unwrap_or_default() as u64,
            concurrency_available: worker.concurrency_effective.is_some(),
            active_workers: worker.active_workers,
            draining_workers: worker.draining_workers,
            stale_workers: worker.stale_workers,
            credit_stalled_streams,
            observation: Some(status_observation_message(&worker.observation)),
            placement_observation: Some(status_observation_message(&worker.placement_observation)),
            credit_stalls_observation: Some(status_observation_message(credit_stalls_observation)),
        }),
        membership: Some(pb::HostMembershipStatus {
            configured: membership.configured,
            state: membership.state.map_or_else(
                || {
                    if membership.configured {
                        "starting".into()
                    } else {
                        "unconfigured".into()
                    }
                },
                |state| {
                    match state {
                        EngineMembershipState::Starting => "starting",
                        EngineMembershipState::Active => "active",
                        EngineMembershipState::Draining => "draining",
                        EngineMembershipState::Terminated => "terminated",
                        EngineMembershipState::Stale => "stale",
                    }
                    .into()
                },
            ),
            epoch: membership.epoch.unwrap_or_default(),
            epoch_available: membership.epoch.is_some(),
            observation: Some(status_observation_message(&membership.observation)),
        }),
        readiness: Some(pb::HostReadinessStatus {
            ready: readiness.ready,
            reasons: readiness.reasons,
            listener_connections: readiness
                .listener_connections
                .into_iter()
                .map(|(listener, count)| (listener, u64::try_from(count).unwrap_or(u64::MAX)))
                .collect(),
            observation: Some(status_observation_message(&readiness.observation)),
        }),
        packages: status
            .packages
            .into_iter()
            .map(|package| pb::HostPackageStatus {
                package_id: package.package_id,
                version: package.version,
                state: match package.state {
                    PackageCompositionState::ComposedInProcess => "composed_in_process",
                }
                .into(),
            })
            .collect(),
        plugin_packages: status
            .plugin_packages
            .into_iter()
            .map(|package| pb::HostPluginPackageStatus {
                desired_identity: package.desired_identity.map(|identity| {
                    pb::HostPluginPackageIdentity {
                        package_id: identity.package_id,
                        version: identity.version,
                        target_triple: identity.target_triple,
                        artifact_sha256: identity.artifact_sha256,
                    }
                }),
                applied_identity: package.applied_identity.map(|identity| {
                    pb::HostPluginPackageIdentity {
                        package_id: identity.package_id,
                        version: identity.version,
                        target_triple: identity.target_triple,
                        artifact_sha256: identity.artifact_sha256,
                    }
                }),
                state: match package.state {
                    HostPluginState::Starting => "starting",
                    HostPluginState::Active => "active",
                    HostPluginState::Draining => "draining",
                    HostPluginState::Stopped => "stopped",
                    HostPluginState::Failed => "failed",
                    HostPluginState::Unknown => "unknown",
                }
                .into(),
                installed: package.installed,
                verified: package.verified,
                active: package.active,
                failed: package.failed,
                pin_count: package.pin_count,
                pins_available: package.pins_available,
            })
            .collect(),
        plugin_packages_truncated: status.plugin_packages_truncated,
        process_scoped_keys: status.process_scoped_keys,
        packages_truncated: status.packages_truncated,
        lifecycle_observation: Some(status_observation_message(&status.lifecycle_observation)),
        admission_observation: Some(status_observation_message(&status.admission_observation)),
        packages_observation: Some(status_observation_message(&status.packages_observation)),
        process_scoped_keys_observation: Some(status_observation_message(
            &status.process_scoped_keys_observation,
        )),
        plugin_packages_observation: Some(status_observation_message(
            &status.plugin_packages_observation,
        )),
        profile: None,
        schedules: Some(schedules),
        cluster: Some(pb::HostClusterStatus {
            membership_available: cluster.available,
            active_hosts: cluster.active_hosts,
            starting_hosts: cluster.starting_hosts,
            draining_hosts: cluster.draining_hosts,
            terminated_hosts: cluster.terminated_hosts,
            stale_hosts: cluster.stale_hosts,
            self_owner_fingerprint: cluster.self_owner_fingerprint.unwrap_or_default(),
            self_membership_state: cluster.self_state.unwrap_or_else(|| "unknown".into()),
            self_epoch: cluster.self_epoch.unwrap_or_default(),
            self_epoch_available: cluster.self_epoch.is_some(),
            hosts_truncated: cluster.hosts_truncated,
            stale_claims_recent: cluster.stale_claims_recent.unwrap_or_default(),
            stale_claims_recent_available: cluster.stale_claims_recent.is_some(),
            observation: Some(status_observation_message(&cluster_observation)),
        }),
        profile_observation: Some(status_observation_message(
            &StatusObservation::process_local(),
        )),
        generated_at: Utc::now().to_rfc3339(),
        last_drain: last_drain.map(|outcome| pb::HostDrainOutcomeStatus {
            outcome: match outcome.outcome {
                HostDrainDisposition::Completed => "completed",
                HostDrainDisposition::Forced => "forced",
            }
            .into(),
            deadline_ms: outcome.deadline_ms,
            pending: outcome.pending,
            aborted: outcome.aborted,
            finished_at: outcome.finished_at.to_rfc3339(),
            observation: Some(status_observation_message(&StatusObservation::live())),
        }),
        audit_mode: "none".into(),
    }
}

pub(super) fn exportable_host_option(path: &str, value: &Value) -> bool {
    exportable_config_path(path)
        && HOST_CAPACITY_PATHS.contains(&path)
        && (value.is_number() || value.is_boolean())
}

fn exportable_config_path(path: &str) -> bool {
    let normalized = path.to_ascii_lowercase();
    !normalized.contains("token")
        && !normalized.contains("credential")
        && !normalized.contains("egressorigin")
        && !normalized.contains("secret")
}

fn json_text(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_owned())
}

const CONTROL_RECEIPT_RENEW_INTERVAL: Duration = Duration::from_secs(10);
static NEXT_CONTROL_RECEIPT_OWNER: AtomicU64 = AtomicU64::new(1);

pub(super) fn validate_graph_audit_capabilities(
    runtime: &FlektorRuntime,
    document: &WorkflowDocument,
) -> Result<(), ControlError> {
    let registry = runtime.host().registry();
    for (_, node) in document.located_nodes() {
        let kind = node.execution_kind();
        let Some(descriptor) = registry
            .as_operator_registry()
            .descriptor_for(kind.as_ref())
        else {
            continue;
        };
        for capability in &descriptor.capabilities {
            if matches!(
                capability.as_str(),
                AUDIT_APPEND_CAPABILITY | AUDIT_QUERY_CAPABILITY
            ) && !runtime.has_capability(capability)
            {
                return Err(ControlError::capability_unavailable(capability));
            }
        }
    }
    Ok(())
}

#[async_trait]
impl ControlHost for EmbeddedControlHost {
    fn max_request_bytes(&self) -> usize {
        usize::try_from(self.server.max_request_bytes).unwrap_or(usize::MAX)
    }

    fn max_control_page_size(&self) -> u32 {
        self.control_page_size()
    }

    async fn info(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::ControlInfoResponse, ControlError> {
        self.dispatch_info(context, scope).await
    }

    async fn effective_config(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::GetEffectiveConfigResponse, ControlError> {
        self.dispatch_effective_config(context, scope).await
    }

    async fn host_status(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::GetHostStatusResponse, ControlError> {
        self.dispatch_host_status(context, scope).await
    }

    async fn list_executions(
        &self,
        context: ControlRequestContext,
        request: pb::ListExecutionsRequest,
    ) -> Result<pb::ListExecutionsResponse, ControlError> {
        self.dispatch_list_executions(context, request).await
    }

    async fn query_executions(
        &self,
        context: ControlRequestContext,
        request: pb::QueryExecutionsRequest,
    ) -> Result<pb::QueryExecutionsResponse, ControlError> {
        self.dispatch_query_executions(context, request).await
    }

    async fn count_executions(
        &self,
        context: ControlRequestContext,
        request: pb::CountExecutionsRequest,
    ) -> Result<pb::CountExecutionsResponse, ControlError> {
        self.dispatch_count_executions(context, request).await
    }

    async fn preview_batch(
        &self,
        context: ControlRequestContext,
        request: pb::PreviewBatchRequest,
    ) -> Result<pb::PreviewBatchResponse, ControlError> {
        self.preview_batch_request(context, request).await
    }

    async fn apply_batch(
        &self,
        context: ControlRequestContext,
        request: pb::ApplyBatchRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.apply_batch_request(context, request).await
    }

    async fn get_batch(
        &self,
        context: ControlRequestContext,
        request: pb::GetBatchRequest,
    ) -> Result<pb::GetBatchResponse, ControlError> {
        self.get_batch_request(context, request).await
    }

    async fn pause_batch(
        &self,
        context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.control_batch_recovery_request(context, request, BatchControlAction::Pause)
            .await
    }

    async fn resume_batch(
        &self,
        context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.control_batch_recovery_request(context, request, BatchControlAction::Resume)
            .await
    }

    async fn cancel_batch(
        &self,
        context: ControlRequestContext,
        request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        self.control_batch_recovery_request(context, request, BatchControlAction::Cancel)
            .await
    }

    async fn query_archive(
        &self,
        context: ControlRequestContext,
        request: pb::QueryArchiveRequest,
    ) -> Result<pb::QueryArchiveResponse, ControlError> {
        self.dispatch_query_archive(context, request).await
    }

    async fn get_archived_execution(
        &self,
        context: ControlRequestContext,
        request: pb::GetArchivedExecutionRequest,
    ) -> Result<pb::GetArchivedExecutionResponse, ControlError> {
        self.dispatch_get_archived_execution(context, request).await
    }

    async fn restore_archive(
        &self,
        context: ControlRequestContext,
        request: pb::RestoreArchiveRequest,
    ) -> Result<pb::RestoreArchiveResponse, ControlError> {
        self.dispatch_restore_archive(context, request).await
    }

    async fn invoke_archive(
        &self,
        context: ControlRequestContext,
        request: pb::ArchiveOperationRequest,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        self.dispatch_invoke_archive(context, request).await
    }

    async fn get_execution(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExecutionDetail, ControlError> {
        self.dispatch_get_execution(context, scope, execution).await
    }

    async fn get_pending_execution_status(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::PendingExecutionStatus, ControlError> {
        self.dispatch_get_pending_execution_status(context, scope, execution)
            .await
    }

    async fn hold_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::HoldPendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        self.dispatch_hold_pending_gate(context, request).await
    }

    async fn release_pending_gate(
        &self,
        context: ControlRequestContext,
        request: pb::ReleasePendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        self.dispatch_release_pending_gate(context, request).await
    }

    async fn list_timeline(
        &self,
        context: ControlRequestContext,
        request: pb::ListTimelineRequest,
    ) -> Result<pb::ListTimelineResponse, ControlError> {
        self.dispatch_list_timeline(context, request).await
    }

    async fn get_execution_trace(
        &self,
        context: ControlRequestContext,
        request: pb::GetExecutionTraceRequest,
    ) -> Result<pb::GetExecutionTraceResponse, ControlError> {
        self.dispatch_get_execution_trace(context, request).await
    }

    async fn set_capture(
        &self,
        context: ControlRequestContext,
        request: pb::SetCaptureRequest,
    ) -> Result<pb::SetCaptureResponse, ControlError> {
        self.dispatch_set_capture(context, request).await
    }

    async fn explain_readiness(
        &self,
        context: ControlRequestContext,
        request: pb::ExplainReadinessRequest,
    ) -> Result<pb::ExplainReadinessResponse, ControlError> {
        self.dispatch_explain_readiness(context, request).await
    }

    async fn watch_execution(
        &self,
        context: ControlRequestContext,
        request: pb::WatchExecutionRequest,
    ) -> Result<ControlEventStream, ControlError> {
        self.dispatch_watch_execution(context, request).await
    }

    async fn start_execution(
        &self,
        context: ControlRequestContext,
        request: pb::StartExecutionRequest,
    ) -> Result<pb::StartExecutionResponse, ControlError> {
        self.dispatch_start_execution(context, request).await
    }

    async fn take_execution_result(
        &self,
        context: ControlRequestContext,
        request: pb::TakeExecutionResultRequest,
    ) -> Result<pb::TakeExecutionResultResponse, ControlError> {
        self.dispatch_take_execution_result(context, request).await
    }

    async fn register_graph_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::RegisterGraphWorkflowRequest,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        self.dispatch_register_graph_workflow(context, request)
            .await
    }

    async fn unregister_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::UnregisterWorkflowRequest,
    ) -> Result<pb::UnregisterWorkflowResponse, ControlError> {
        self.dispatch_unregister_workflow(context, request).await
    }

    async fn plan_migration(
        &self,
        context: ControlRequestContext,
        request: pb::PlanMigrationRequest,
    ) -> Result<pb::MigrationPlan, ControlError> {
        self.dispatch_plan_migration(context, request).await
    }

    async fn apply_migration(
        &self,
        context: ControlRequestContext,
        request: pb::ApplyMigrationRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        self.handle_apply_migration(context, request).await
    }

    async fn repin_execution(
        &self,
        context: ControlRequestContext,
        request: pb::RepinExecutionRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        let scope = control_scope(request.scope)?;
        let identity = self
            .authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::ExecutionRepin,
                "repin_execution",
            )
            .await?;
        let execution = execution_ref(request.execution)?;
        if request.command_id.trim().is_empty()
            || request.reason.trim().is_empty()
            || request.expected_revision < 0
        {
            return Err(ControlError::invalid(
                "command_id, reason and a non-negative expected_revision are required",
            ));
        }
        let control_request = ExecutionControlRequest {
            scope,
            execution,
            command_id: request.command_id,
            expected_revision: request.expected_revision,
            reason: request.reason,
            action: RemoteControlAction::RepinExecution {
                expected_revision: request.expected_revision,
            },
        };
        self.submit_control_as_actor(&identity.principal.subject, control_request, None)
            .await
    }

    async fn get_migration_receipt(
        &self,
        context: ControlRequestContext,
        request: pb::GetMigrationReceiptRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        self.handle_get_migration_receipt(context, request).await
    }

    async fn validate_graph_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::ValidateGraphWorkflowRequest,
    ) -> Result<pb::ValidationReportResponse, ControlError> {
        self.dispatch_validate_graph_workflow(context, request)
            .await
    }

    async fn start_node_test(
        &self,
        context: ControlRequestContext,
        request: pb::StartNodeTestRequest,
    ) -> Result<pb::StartNodeTestResponse, ControlError> {
        node_test::start_node_test(self, context, request).await
    }

    async fn publish_event(
        &self,
        context: ControlRequestContext,
        request: pb::PublishEventRequest,
    ) -> Result<pb::PublishEventResponse, ControlError> {
        self.dispatch_publish_event(context, request).await
    }

    async fn register_source_binding(
        &self,
        context: ControlRequestContext,
        request: pb::RegisterSourceBindingRequest,
    ) -> Result<pb::RegisterSourceBindingResponse, ControlError> {
        self.dispatch_register_source_binding(context, request)
            .await
    }

    async fn send_signal(
        &self,
        context: ControlRequestContext,
        request: pb::SendSignalRequest,
    ) -> Result<pb::SignalReceipt, ControlError> {
        self.handle_send_signal(context, request).await
    }

    async fn settle_promise(
        &self,
        context: ControlRequestContext,
        request: pb::SettlePromiseRequest,
    ) -> Result<pb::SettlePromiseResponse, ControlError> {
        self.handle_settle_promise(context, request).await
    }

    async fn get_promise(
        &self,
        context: ControlRequestContext,
        request: pb::GetPromiseRequest,
    ) -> Result<pb::GetPromiseResponse, ControlError> {
        self.handle_get_promise(context, request).await
    }

    async fn invoke_artifact(
        &self,
        context: ControlRequestContext,
        request: pb::ArtifactRequest,
    ) -> Result<pb::ArtifactResponse, ControlError> {
        self.handle_invoke_artifact(context, request).await
    }

    async fn list_human_tasks(
        &self,
        context: ControlRequestContext,
        request: pb::ListHumanTasksRequest,
    ) -> Result<pb::ListHumanTasksResponse, ControlError> {
        self.handle_list_human_tasks(context, request).await
    }

    async fn create_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::CreateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_create_schedule(context, request).await
    }

    async fn get_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::GetScheduleRequest,
    ) -> Result<pb::ScheduleRecord, ControlError> {
        self.handle_get_schedule(context, request).await
    }

    async fn get_schedule_receipt(
        &self,
        context: ControlRequestContext,
        request: pb::GetScheduleReceiptRequest,
    ) -> Result<pb::GetScheduleReceiptResponse, ControlError> {
        self.handle_get_schedule_receipt(context, request).await
    }

    async fn list_schedules(
        &self,
        context: ControlRequestContext,
        request: pb::ListSchedulesRequest,
    ) -> Result<pb::ListSchedulesResponse, ControlError> {
        self.handle_list_schedules(context, request).await
    }

    async fn update_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::UpdateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_update_schedule(context, request).await
    }

    async fn pause_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_pause_schedule(context, request).await
    }

    async fn resume_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_resume_schedule(context, request).await
    }

    async fn delete_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        self.handle_delete_schedule(context, request).await
    }

    async fn trigger_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::TriggerScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        self.handle_trigger_schedule(context, request).await
    }

    async fn backfill_schedule(
        &self,
        context: ControlRequestContext,
        request: pb::BackfillScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        self.handle_backfill_schedule(context, request).await
    }

    async fn query_execution(
        &self,
        context: ControlRequestContext,
        request: pb::QueryExecutionRequest,
    ) -> Result<pb::QueryResponse, ControlError> {
        self.dispatch_query_execution(context, request).await
    }

    async fn submit_update(
        &self,
        context: ControlRequestContext,
        request: pb::SubmitUpdateRequest,
    ) -> Result<pb::UpdateReceipt, ControlError> {
        self.handle_submit_update(context, request).await
    }

    async fn get_update_result(
        &self,
        context: ControlRequestContext,
        request: pb::GetUpdateResultRequest,
    ) -> Result<pb::UpdateResultResponse, ControlError> {
        self.handle_get_update_result(context, request).await
    }

    async fn submit_control(
        &self,
        context: ControlRequestContext,
        request: ExecutionControlRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        let verified_identity = self
            .authorize_control_scope(
                &context,
                &request.scope,
                AuthorizationPermission::WorkflowControl,
                "submit_control",
            )
            .await?;
        self.submit_control_as_actor(&verified_identity.principal.subject, request, None)
            .await
    }

    async fn preview_restart(
        &self,
        context: ControlRequestContext,
        request: pb::PreviewRestartRequest,
    ) -> Result<pb::PreviewRestartResponse, ControlError> {
        self.dispatch_preview_restart(context, request).await
    }

    async fn restart_as_new(
        &self,
        context: ControlRequestContext,
        request: pb::RestartAsNewRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        self.dispatch_restart_as_new(context, request).await
    }

    async fn get_control_receipt(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
        command_id: String,
    ) -> Result<pb::CommandReceipt, ControlError> {
        self.dispatch_get_control_receipt(context, scope, execution, command_id)
            .await
    }

    async fn export_replay(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExportReplayResponse, ControlError> {
        self.dispatch_export_replay(context, scope, execution).await
    }
}

#[cfg(feature = "code")]
impl EmbeddedControlHost {
    #[doc(hidden)]
    pub async fn register_code_workflow_enabled(
        &self,
        context: ControlRequestContext,
        request: RegisterWorkflowRequest,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        let scope = control_scope(request.scope)?;
        self.authorize_control_scope(
            &context,
            &scope,
            AuthorizationPermission::WorkflowStart,
            "register_code_workflow_enabled",
        )
        .await?;
        if request.worker_id.trim().is_empty() {
            return Err(ControlError::invalid("worker_id is required"));
        }
        let source_ref = if request.source_ref_json.is_empty() {
            None
        } else {
            Some(
                serde_json::from_slice::<RemoteReference>(&request.source_ref_json).map_err(
                    |_error| {
                        ControlError::invalid(format!(
                            "source_ref_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    },
                )?,
            )
        };
        let (manifest, canonical_bytes, digest, resolved) = if request.source_ref_json.is_empty() {
            if request.artifact_json.is_empty() {
                let manifest: CodeWorkflowManifest = serde_json::from_slice(&request.manifest_json)
                    .map_err(|_error| {
                        ControlError::invalid(format!(
                            "manifest_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    })?;
                manifest.validate().map_err(core_error)?;
                let bytes = serde_json::to_vec(&manifest).map_err(|_error| {
                    ControlError::invalid(format!(
                        "manifest serialization failed: {error}",
                        error = "<redacted>"
                    ))
                })?;
                let digest = DefinitionDigest::from_canonical_bytes(&bytes).to_string();
                (manifest, bytes, digest, None)
            } else {
                let code_artifact: CodeWorkflowArtifact =
                    serde_json::from_slice(&request.artifact_json).map_err(|_error| {
                        ControlError::invalid(format!(
                            "artifact_json is invalid: {error}",
                            error = "<redacted>"
                        ))
                    })?;
                code_artifact.manifest().validate().map_err(core_error)?;
                if code_artifact.workflow_id() != request.workflow_id
                    || code_artifact.manifest().code_version != request.workflow_version
                    || code_artifact.entrypoint().trim().is_empty()
                {
                    return Err(ControlError::invalid(
                        "code artifact identity does not match its registration",
                    ));
                }
                let canonical = serde_json::to_vec(&code_artifact).map_err(|_error| {
                    ControlError::invalid(format!(
                        "artifact serialization failed: {error}",
                        error = "<redacted>"
                    ))
                })?;
                if canonical != request.artifact_json {
                    return Err(ControlError::invalid(
                        "code artifact JSON is not in canonical form",
                    ));
                }
                let digest = DefinitionDigest::from_canonical_bytes(&canonical).to_string();
                if request.digest != digest {
                    return Err(ControlError::invalid(
                        "code artifact digest does not match its canonical artifact",
                    ));
                }
                (code_artifact.into_manifest(), canonical, digest, None)
            }
        } else {
            if !request.artifact_json.is_empty() {
                return Err(ControlError::invalid(
                    "remote code registrations cannot include artifact_json",
                ));
            }
            let (manifest, digest, resolved) = self
                .resolve_remote_manifest(&scope, &request.source_ref_json)
                .await?;
            let canonical = serde_json::to_vec(&manifest).map_err(|_error| {
                ControlError::invalid(format!(
                    "manifest serialization failed: {error}",
                    error = "<redacted>"
                ))
            })?;
            (manifest, canonical, digest, Some(resolved))
        };
        if !request.digest.is_empty() && request.digest != digest {
            return Err(ControlError::invalid(
                "code artifact digest does not match the canonical manifest",
            ));
        }
        for capability in [AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY] {
            if manifest.capabilities.contains(capability)
                && !self.runtime.read().await.has_capability(capability)
            {
                return Err(ControlError::capability_unavailable(capability));
            }
        }
        let version = Version::parse(&request.workflow_version).map_err(core_error)?;
        let product_scope =
            ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
                .map_err(core_error)?;
        let source_ref = source_ref
            .map(|reference| reference.sanitized())
            .transpose()
            .map_err(remote_resolution_error)?;
        let provenance = match (source_ref.as_ref(), resolved.as_ref()) {
            (Some(reference), Some(resolved)) => DefinitionProvenance {
                source: "remote".into(),
                source_ref: Some(reference.source_ref.clone()),
                immutable_reference: Some(resolved.immutable_reference.clone()),
                resolved_revision: Some(resolved.resolved_revision.clone()),
                entrypoint: resolved.entrypoint.clone(),
                resolver: resolved.resolver.clone(),
                imported_by: Some("embedded-control-host".into()),
            },
            (None, None) => DefinitionProvenance::local(),
            _ => {
                return Err(ControlError::invalid(
                    "remote registration metadata is incomplete",
                ));
            }
        };
        let mut artifact = DefinitionArtifact::stage(canonical_bytes, provenance);
        if let Some(resolved) = resolved.as_ref() {
            artifact.signature = resolved.signature.clone();
        }
        let registration = WorkflowRegistration {
            scope: product_scope,
            definition_id: request.workflow_id.clone(),
            version,
            version_tag: None,
            source_ref,
            artifact,
            lifecycle: Default::default(),
            program: WorkflowProgram::Extension {
                owner_key: "code".into(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        let decision = handle
            .register_workflow(registration)
            .await
            .map_err(registry_error)?;
        Ok(registration_response(
            &decision.registration.definition_id,
            &decision.registration.version.to_string(),
            &decision.registration.artifact.digest.to_string(),
            decision.outcome == ReceiptOutcome::Deduplicated,
        ))
    }
}

impl EmbeddedControlHost {
    pub(super) async fn submit_control_for_batch_recovery(
        &self,
        authority: &BatchExecutionAuthority,
        request: ExecutionControlRequest,
        rate_limiter: Arc<BatchRateLimiter>,
    ) -> Result<pb::CommandReceipt, ControlError> {
        self.submit_control_as_actor(authority.subject(), request, Some(rate_limiter))
            .await
    }

    async fn submit_control_as_actor(
        &self,
        actor: &str,
        request: ExecutionControlRequest,
        rate_limiter: Option<Arc<BatchRateLimiter>>,
    ) -> Result<pb::CommandReceipt, ControlError> {
        request.validate().map_err(core_error)?;
        if let Some(receipt) = node_test::cancel_node_test(self, &request, actor).await? {
            return Ok(receipt);
        }
        let view = self.control_view(&request).await?;
        ensure_scope(&view, &request.scope)?;
        let identity = control_receipt_identity(
            &request.scope,
            &request.execution,
            request.command_id.clone(),
        )?;
        let fingerprint = control_request_fingerprint(&request)?;
        let store = self.control_receipt_store().await.ok_or_else(|| {
            ControlError::new(
                ControlErrorCode::Unavailable,
                "control receipt store is not configured",
            )
        })?;

        if let Some(record) = self.receipts.lock().await.get(&identity).cloned() {
            return self
                .duplicate_control_receipt(&identity, &fingerprint, record)
                .await;
        }

        let wait_started = StdTimeInstant::now();
        let mut claim = loop {
            let owner_id = format!(
                "{}-{}",
                ProcessId(),
                NEXT_CONTROL_RECEIPT_OWNER.fetch_add(1, Ordering::Relaxed)
            );
            match store
                .claim_scoped_control_receipt(ControlReceiptClaimRequest {
                    identity: identity.clone(),
                    fingerprint: fingerprint.clone(),
                    owner_id,
                    lease_ms: CONTROL_RECEIPT_LEASE_MS,
                })
                .await
                .map_err(core_error)?
            {
                ControlReceiptClaimOutcome::Claimed { claim } => break claim,
                ControlReceiptClaimOutcome::Existing { record } => {
                    return self
                        .duplicate_control_receipt(&identity, &fingerprint, record)
                        .await;
                }
                ControlReceiptClaimOutcome::Conflict {
                    fingerprint: existing,
                } => {
                    return Err(ControlError::new(
                        ControlErrorCode::Conflict,
                        format!("control command_id was already used with fingerprint {existing}"),
                    ));
                }
                ControlReceiptClaimOutcome::InProgress {
                    fingerprint: existing,
                    ..
                } => {
                    if existing != fingerprint {
                        return Err(ControlError::new(
                            ControlErrorCode::Conflict,
                            "control command_id was already used with a different request",
                        ));
                    }
                    if wait_started.elapsed() >= Duration::from_secs(30) {
                        return Err(ControlError::new(
                            ControlErrorCode::Unavailable,
                            "control command is still being applied by another host",
                        ));
                    }
                    TimeSleep(Duration::from_millis(10)).await;
                }
            }
        };

        let current = match self.control_view(&request).await {
            Ok(view) => view,
            Err(error) => {
                let _ = store.release_scoped_control_receipt_claim(&claim).await;
                return Err(error);
            }
        };
        if let Err(error) = ensure_scope(&current, &request.scope) {
            let _ = store.release_scoped_control_receipt_claim(&claim).await;
            return Err(error);
        }
        if current.revision != request.expected_revision {
            let _ = store.release_scoped_control_receipt_claim(&claim).await;
            return Err(ControlError::new(
                ControlErrorCode::Conflict,
                "execution revision does not match expected_revision",
            ));
        }
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        let atomic_receipt = control_action_has_atomic_transition(&request.action);
        let received_at = Utc::now();
        let receipt_context = if atomic_receipt {
            let receipt_template = pb::CommandReceipt {
                command_id: identity.command_id.clone(),
                status: pb::CommandStatus::Applied as i32,
                execution: Some(core_ref(&request.execution)),
                applied_revision: 0,
                actor: actor.to_owned(),
                reason: request.reason.clone(),
                received_at: received_at.to_rfc3339(),
                applied_at: String::new(),
                message: String::new(),
            }
            .encode_to_vec();
            Some(ControlReceiptContext {
                scope: claim.identity.scope.clone(),
                execution: claim.identity.execution.clone(),
                command_id: claim.identity.command_id.clone(),
                fingerprint: claim.fingerprint.clone(),
                expected_revision: request.expected_revision,
                owner_id: claim.owner_id.clone(),
                fence: claim.fence,
                expires_at: claim.expires_at,
                receipt_template,
            })
        } else {
            None
        };
        let action_request = request.clone();
        let history_operation = match &request.action {
            RemoteControlAction::ResetToPoint { .. } => Some("ResetToPoint"),
            RemoteControlAction::RestartAsNew { .. } => Some("RestartAsNew"),
            _ => None,
        };
        let action = async move {
            if let Some(rate_limiter) = rate_limiter {
                rate_limiter.acquire().await;
            }
            if let Some(receipt) = receipt_context {
                handle
                    .control_execution_with_receipt(action_request, receipt)
                    .await
            } else {
                handle.control_execution(action_request).await
            }
        };
        tokio::pin!(action);
        let mut next_renewal = TokioTimeInstant::now() + CONTROL_RECEIPT_RENEW_INTERVAL;
        let action_result = loop {
            tokio::select! {
                result = &mut action => break result.map_err(|error| {
                    match history_operation {
                        Some(operation) => runtime_core_error_for(error, operation),
                        None => runtime_core_error(error),
                    }
                }),
                _ = TimeSleepUntil(next_renewal) => {
                    match store
                        .renew_scoped_control_receipt_claim(&claim, CONTROL_RECEIPT_LEASE_MS)
                        .await
                    {
                        Ok(Some(renewed)) => claim = renewed,
                        Ok(None) => break Err(ControlError::new(
                            ControlErrorCode::Conflict,
                            "control receipt claim expired or was fenced by another owner",
                        )),
                        Err(error) => break Err(core_error(error)),
                    }
                    next_renewal = TokioTimeInstant::now() + CONTROL_RECEIPT_RENEW_INTERVAL;
                }
            }
        };
        let view = match action_result {
            Ok(view) => view,
            Err(error) if atomic_receipt => {
                if let Some(record) = store
                    .lookup_scoped_control_receipt(&identity)
                    .await
                    .map_err(core_error)?
                {
                    if record.fingerprint != fingerprint {
                        return Err(ControlError::new(
                            ControlErrorCode::Conflict,
                            "control receipt fingerprint changed during commit recovery",
                        ));
                    }
                    return self.receipt_from_record(&identity, record, false).await;
                }
                let _ = store.release_scoped_control_receipt_claim(&claim).await;
                return Err(error);
            }
            Err(error) => {
                let _ = store.release_scoped_control_receipt_claim(&claim).await;
                return Err(error);
            }
        };
        if view.status.is_terminal() {
            self.terminal_notifications
                .notify(&result_session_key_for_view(&view));
        }

        let committed_record = if atomic_receipt {
            store
                .lookup_scoped_control_receipt(&identity)
                .await
                .map_err(core_error)?
        } else {
            None
        };
        let receipt_matches_transition = committed_record.as_ref().is_some_and(|record| {
            record.applied_revision == Some(view.revision) && record.applied_at.is_some()
        });
        if atomic_receipt && view.revision != current.revision && !receipt_matches_transition {
            return Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "control transition committed without matching atomic receipt metadata",
            ));
        }
        let (receipt, record) = if let Some(record) = committed_record {
            if record.fingerprint != fingerprint {
                return Err(ControlError::new(
                    ControlErrorCode::Conflict,
                    "control receipt fingerprint changed during commit recovery",
                ));
            }
            let receipt = self
                .receipt_from_record(&identity, record.clone(), false)
                .await?;
            (receipt, record)
        } else {
            let receipt = pb::CommandReceipt {
                command_id: identity.command_id.clone(),
                status: pb::CommandStatus::Applied as i32,
                execution: Some(core_ref(&view.execution)),
                applied_revision: view.revision,
                actor: actor.to_owned(),
                reason: request.reason,
                received_at: received_at.to_rfc3339(),
                applied_at: Utc::now().to_rfc3339(),
                message: String::new(),
            };
            let record = ControlReceiptRecord {
                fingerprint,
                receipt: receipt.encode_to_vec(),
                applied_revision: None,
                applied_at: None,
            };
            store
                .persist_scoped_control_receipt(&claim, &record.receipt)
                .await
                .map_err(core_error)?;
            (receipt, record)
        };
        let mut receipts = self.receipts.lock().await;
        receipts.insert(identity, record);
        while receipts.len()
            > usize::try_from(self.sessions.max_control_receipts).unwrap_or(usize::MAX)
        {
            let Some(oldest) = receipts.keys().next().cloned() else {
                break;
            };
            receipts.remove(&oldest);
        }
        Ok(receipt)
    }

    async fn control_view(
        &self,
        request: &ExecutionControlRequest,
    ) -> Result<ExecutionView, ControlError> {
        if matches!(&request.action, RemoteControlAction::RepinExecution { .. }) {
            let handle = {
                let runtime = self.runtime.read().await;
                runtime.read_handle()
            };
            return handle
                .load_execution_for_repin(&request.execution, &request.scope)
                .await
                .map_err(core_error)?
                .ok_or_else(|| {
                    ControlError::new(ControlErrorCode::NotFound, "execution was not found")
                });
        }
        self.view(&request.execution).await
    }
}

fn control_receipt_identity(
    scope: &ControlScope,
    execution: &CoreExecutionRef,
    command_id: String,
) -> Result<ControlReceiptIdentity, ControlError> {
    let scope = ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
        .map_err(core_error)?;
    Ok(ControlReceiptIdentity {
        scope,
        execution: execution.clone(),
        command_id,
    })
}

fn control_action_has_atomic_transition(action: &RemoteControlAction) -> bool {
    matches!(
        action,
        RemoteControlAction::Pause
            | RemoteControlAction::Resume
            | RemoteControlAction::ResumeFromBreakpoint { .. }
            | RemoteControlAction::ResumeSaga
            | RemoteControlAction::RepinExecution { .. }
            | RemoteControlAction::Cancel
            | RemoteControlAction::Terminate
            | RemoteControlAction::RerunFrom { .. }
            | RemoteControlAction::WakeWait { .. }
            | RemoteControlAction::CompleteHumanTask { .. }
            | RemoteControlAction::RejectHumanTask { .. }
            | RemoteControlAction::CancelHumanTask { .. }
    )
}

fn control_request_fingerprint(request: &ExecutionControlRequest) -> Result<String, ControlError> {
    let action = serde_json::to_value(&request.action).map_err(|error| {
        ControlError::new(
            ControlErrorCode::Internal,
            format!("control command could not be fingerprinted: {error}"),
        )
    })?;
    let canonical = CanonicalJson::canonicalize(&json!({
        "schemaVersion": 1,
        "expectedRevision": request.expected_revision,
        "reason": request.reason,
        "action": action,
    }));
    let encoded = serde_json::to_vec(&canonical).map_err(|error| {
        ControlError::new(
            ControlErrorCode::Internal,
            format!("control command could not be fingerprinted: {error}"),
        )
    })?;
    let mut digest = Sha256::new();
    digest.update(b"flektor.control-command.fingerprint.v1\0");
    digest.update(encoded);
    Ok(hex::encode(digest.finalize()))
}

pub(super) fn restart_receipt(receipt: RestartReceipt) -> pb::RestartReceipt {
    let outcome = match receipt.outcome {
        RestartReceiptOutcome::Created => "created",
        RestartReceiptOutcome::Deduplicated => "deduplicated",
        RestartReceiptOutcome::Conflict => "conflict",
    };
    pb::RestartReceipt {
        source_execution: Some(core_ref(&receipt.source_execution)),
        new_execution: Some(core_ref(&receipt.new_execution)),
        outcome: outcome.into(),
        dedupe_key: receipt.dedupe_key,
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
