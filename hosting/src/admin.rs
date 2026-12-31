//! Host-side administrative authorization, receipts, audit, and admission operations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock};
use tokio::time::{Instant, sleep};
use uuid::Uuid;

#[cfg(feature = "secret-env")]
use crate::secrets::env::EnvSecretHandles;

use crate::contracts::configuration::RuntimeConfigSnapshot;
#[cfg(feature = "egress")]
use crate::contracts::ports::TenantEgressPolicySnapshot;
use crate::contracts::ports::{
    AcceptedTokens, AcceptedTokensError, AdminAuditEvent, AdminAuditEventInput, AdminAuditKind,
    AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort, AdminCommandClaim,
    AdminCommandClaimOutcome, AuthorizationPermission, DeploymentBuildCursor, DeploymentBuildPage,
    DeploymentBuildPageRequest, DeploymentMutationIdentity, DeploymentRegistryConnectorKey,
    DeploymentRegistryPort, EgressPolicy, EgressPolicyControlPort, EngineMembershipState,
    ExecutionScanCursor, ExecutionStore, HostAdminCommandsPort, HostAdminStorePort,
    MAX_EXECUTION_SCAN_PAGE_SIZE, MAX_QUARANTINE_LIST_PAGE_SIZE, PurgeScope, QuarantineListRequest,
    QuarantinePage, QuarantineReprocessPort, QuarantineReprocessRequest, QuarantineStorePort,
    RevocationList, RevokedSession, ScheduleStorePort, StateStorePort, TenantOperatorAllowSet,
    TenantOperatorGrant, VerifiedIdentity, WorkerSessionRevocationPort,
};
use crate::core_runtime::internal::{ControlScope, ExecutionControlRequest, RemoteControlAction};
use crate::domain::context::{
    ExecutionRef, MAX_WORKER_ID_BYTES, NodeContext, ProductScope, Scope, WorkerPage,
};
use crate::domain::deployment::{
    BuildState, DeploymentBuild, DeploymentId, RolloutPolicy, SetBuildStateRequest,
    SetRolloutPolicyRequest,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::{
    AcceptedTokenScope, AdminAuditMode, AdminCommand, AdminCommandBody, AdminCommandId,
    AdminCommandIdentity, AdminOperationKind, AdminReceipt, AdminReceiptDurability, AdminScope,
    AdminSelector, AdminState, AdminStatusSnapshot, AdmissionSelector, OffboardingArchivePolicy,
    OffboardingRunningPolicy, QuarantineState, RedactedAdminValue, RuntimeConfigRejection,
    SecretToken, TenantOffboardingCounts, TenantOffboardingPreview, TenantOffboardingReceipt,
    TenantOffboardingStage, TenantOffboardingStageReceipt, TenantQuotaLimits, TenantUsageSnapshot,
    TenantUsageWindow,
};
use crate::domain::state::{
    ExecutionView, NamespaceStateScope, StateKey, StateMutation, StateOperation, StateScope,
};
use crate::domain::utils::Component;
use crate::domain::workflow::{
    RegistryMutationContext, TagHistoryEntry, VersionSelector, WorkflowRegistryError,
    WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionsQuery,
};
use crate::engine_core::host::product::{FlektorRuntime, RuntimeConfigAdminOutcome};

/// Archive operations available to an audited organization offboarding command.
#[async_trait]
pub trait TenantArchiveControlPort: Send + Sync {
    async fn export_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<(), CoreError>;

    async fn has_archive(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<bool, CoreError>;

    async fn purge_archived_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<(), CoreError>;
}

/// Mutable organization secret allowlist policy used by tenant offboarding.
pub trait TenantSecretAllowlistControlPort: Send + Sync {
    fn is_configured(&self, organization_id: &str) -> Result<bool, CoreError>;
    fn remove_organization(&self, organization_id: &str) -> Result<bool, CoreError>;
}

#[cfg(feature = "secret-env")]
impl TenantSecretAllowlistControlPort for EnvSecretHandles {
    fn is_configured(&self, organization_id: &str) -> Result<bool, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        self.organization_allowlist_configured(organization_id)
            .map_err(|_| CoreError::AdminUnavailable)
    }

    fn remove_organization(&self, organization_id: &str) -> Result<bool, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        self.remove_organization_allowlist(organization_id)
            .map_err(|_| CoreError::AdminUnavailable)
    }
}

mod offboarding;

const ADMIN_COMMAND_LEASE_MS: u64 = 30_000;
const MAX_ADMIN_RECEIPTS: usize = 4_096;
const SESSION_REVOCATION_TTL: chrono::Duration = chrono::Duration::hours(24);

struct AdminOperationOutcome {
    revision: Option<u64>,
    state: Option<AdminState>,
    pending_restart_paths: Vec<String>,
    rejection: Option<RuntimeConfigRejection>,
}

impl AdminOperationOutcome {
    fn applied(revision: u64) -> Self {
        Self {
            revision: Some(revision),
            state: None,
            pending_restart_paths: Vec::new(),
            rejection: None,
        }
    }

    fn config(outcome: RuntimeConfigAdminOutcome) -> Self {
        let state = if outcome.rejection.is_some() {
            AdminState::Rejected
        } else if !outcome.pending_restart_paths.is_empty() {
            AdminState::PendingRestart
        } else if outcome.rolled_back {
            AdminState::RolledBack
        } else {
            AdminState::Applied
        };
        let pending_restart_paths = if state == AdminState::PendingRestart {
            outcome.pending_restart_paths
        } else {
            Vec::new()
        };
        Self {
            revision: outcome.revision,
            state: Some(state),
            pending_restart_paths,
            rejection: outcome.rejection,
        }
    }

    fn rejected(code: &str) -> Self {
        Self {
            revision: None,
            state: Some(AdminState::Rejected),
            pending_restart_paths: Vec::new(),
            rejection: Some(RuntimeConfigRejection::new(code, Vec::new())),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct AdminReceiptKey {
    scope: AdminScope,
    command_id: AdminCommandId,
}

enum AdminClaimOutcome {
    Claimed(AdminCommandClaim),
    Completed(AdminReceipt),
    Volatile,
}

impl AdminReceiptKey {
    fn from_identity(identity: &AdminCommandIdentity) -> Self {
        Self {
            scope: identity.scope.clone(),
            command_id: identity.command_id.clone(),
        }
    }
}

pub struct HostAdminCommands {
    runtime: Arc<RwLock<FlektorRuntime>>,
    authorizer: Arc<dyn AdminAuthorizerPort>,
    audit: Option<Arc<dyn AdminAuditPort>>,
    store: Option<Arc<dyn HostAdminStorePort>>,
    owner_id: String,
    accepted_tokens: Option<Arc<AcceptedTokens>>,
    engine_accepted_tokens: Option<Arc<AcceptedTokens>>,
    revocations: Option<Arc<RevocationList>>,
    session_revoker: Option<Arc<dyn WorkerSessionRevocationPort>>,
    egress_control: Option<Arc<dyn EgressPolicyControlPort>>,
    quarantine_reprocessor: Option<Arc<dyn QuarantineReprocessPort>>,
    schedule_store: Option<Arc<dyn ScheduleStorePort>>,
    archive_control: Option<Arc<dyn TenantArchiveControlPort>>,
    secret_allowlists: Option<Arc<dyn TenantSecretAllowlistControlPort>>,
    mutation_gate: Mutex<()>,
    volatile_receipts: Mutex<BTreeMap<AdminReceiptKey, AdminReceipt>>,
}

impl HostAdminCommands {
    pub fn new(
        runtime: Arc<RwLock<FlektorRuntime>>,
        authorizer: Arc<dyn AdminAuthorizerPort>,
        audit: Option<Arc<dyn AdminAuditPort>>,
        store: Option<Arc<dyn HostAdminStorePort>>,
    ) -> Self {
        Self {
            runtime,
            authorizer,
            audit,
            store,
            owner_id: Uuid::new_v4().to_string(),
            accepted_tokens: None,
            engine_accepted_tokens: None,
            revocations: None,
            session_revoker: None,
            egress_control: None,
            quarantine_reprocessor: None,
            schedule_store: None,
            archive_control: None,
            secret_allowlists: None,
            mutation_gate: Mutex::new(()),
            volatile_receipts: Mutex::new(BTreeMap::new()),
        }
    }

    fn offboarding_state_scope(organization_id: &str) -> Result<StateScope, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let scope = StateScope::Namespace(NamespaceStateScope {
            namespace: "flektor-admin".into(),
            environment: "offboarding".into(),
            name: organization_id.into(),
        });
        scope.validate()?;
        Ok(scope)
    }

    fn offboarding_state_key(name: &str) -> Result<StateKey, CoreError> {
        StateKey::user(name).map_err(|_| CoreError::InvalidCommand {
            reason: "organization offboarding state key is invalid".into(),
        })
    }

    async fn load_offboarding_value<T>(
        store: &dyn StateStorePort,
        organization_id: &str,
        key_name: &str,
    ) -> Result<Option<(T, i64)>, CoreError>
    where
        T: DeserializeOwned,
    {
        let scope = Self::offboarding_state_scope(organization_id)?;
        let key = Self::offboarding_state_key(key_name)?;
        let Some(entry) = store.get(&NodeContext::new(), &scope, &key).await? else {
            return Ok(None);
        };
        let value = serde_json::from_value(entry.value).map_err(|_| CoreError::Store {
            reason: "organization offboarding receipt is invalid".into(),
        })?;
        Ok(Some((value, entry.revision)))
    }

    async fn save_offboarding_value<T>(
        store: &dyn StateStorePort,
        organization_id: &str,
        key_name: &str,
        expected_revision: i64,
        value: &T,
    ) -> Result<i64, CoreError>
    where
        T: Serialize,
    {
        let scope = Self::offboarding_state_scope(organization_id)?;
        let key = Self::offboarding_state_key(key_name)?;
        let value = serde_json::to_value(value).map_err(|_| CoreError::Store {
            reason: "organization offboarding receipt encoding failed".into(),
        })?;
        let commit = store
            .apply(
                &NodeContext::new(),
                StateMutation {
                    scope,
                    operations: vec![StateOperation::Set {
                        key,
                        value,
                        expected_revision: Some(expected_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await?;
        Ok(commit.revision)
    }

    fn preview_state_key(preview_id: &str) -> Result<String, CoreError> {
        Component::validate(preview_id, "offboarding preview id")?;
        Ok(format!("tenant-offboarding-preview-{preview_id}"))
    }

    fn receipt_state_key(preview_id: &str) -> Result<String, CoreError> {
        Component::validate(preview_id, "offboarding preview id")?;
        Ok(format!("tenant-offboarding-receipt-{preview_id}"))
    }

    async fn offboarding_state_store(&self) -> Result<Arc<dyn StateStorePort>, CoreError> {
        self.runtime
            .read()
            .await
            .host()
            .ports()
            .state
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "StateStorePort".into(),
            })
    }

    async fn offboarding_counts(
        &self,
        organization_id: &str,
    ) -> Result<TenantOffboardingCounts, CoreError> {
        let (execution_store, flow_control, quota_defaults) =
            {
                let runtime = self.runtime.read().await;
                let store = runtime.host().store().cloned().ok_or_else(|| {
                    CoreError::AdapterNotConfigured {
                        adapter: "ExecutionStore".into(),
                    }
                })?;
                (
                    store,
                    runtime.host().ports().flow_control.clone(),
                    runtime.host().ports().tenant_quota_defaults.clone(),
                )
            };
        let registrations = execution_store
            .count_organization_registrations(organization_id)
            .await?;
        let schedules = match &self.schedule_store {
            Some(store) => store.count_organization_schedules(organization_id).await?,
            None => 0,
        };
        let quota_configured = if let Some(flow_control) = flow_control {
            flow_control
                .load_tenant_quota(&NodeContext::new(), organization_id, &quota_defaults)
                .await?
                .revision
                > 0
        } else {
            false
        };
        let secret_allowlist_configured = self
            .secret_allowlists
            .as_ref()
            .map(|control| control.is_configured(organization_id))
            .transpose()?
            .unwrap_or(false);
        let mut counts = TenantOffboardingCounts {
            workflows: u64::try_from(registrations.workflows)
                .map_err(|_| CoreError::ExecutionConflict)?,
            entities: u64::try_from(registrations.entities)
                .map_err(|_| CoreError::ExecutionConflict)?,
            source_bindings: u64::try_from(registrations.source_bindings)
                .map_err(|_| CoreError::ExecutionConflict)?,
            schedules: u64::try_from(schedules).map_err(|_| CoreError::ExecutionConflict)?,
            quota_configured,
            secret_allowlist_configured,
            ..TenantOffboardingCounts::default()
        };
        let context = NodeContext::new();
        let mut cursor: Option<ExecutionScanCursor> = None;
        loop {
            let page = execution_store
                .list_execution_scan_page(&context, cursor.as_ref(), MAX_EXECUTION_SCAN_PAGE_SIZE)
                .await?;
            for execution in page.executions {
                if execution.metadata.scope.organization_id == organization_id {
                    counts.executions = counts.executions.saturating_add(1);
                    if !execution.status.is_terminal() {
                        counts.active_executions = counts.active_executions.saturating_add(1);
                    }
                }
            }
            let Some(next_cursor) = page.next_cursor else {
                break;
            };
            if cursor.as_ref() == Some(&next_cursor) {
                return Err(CoreError::Store {
                    reason: "organization execution scan did not advance".into(),
                });
            }
            cursor = Some(next_cursor);
        }
        Ok(counts)
    }

    async fn offboarding_execution_store(&self) -> Result<Arc<dyn ExecutionStore>, CoreError> {
        self.runtime
            .read()
            .await
            .host()
            .store()
            .cloned()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionStore".into(),
            })
    }

    async fn record_offboarding_stage(
        state_store: &dyn StateStorePort,
        organization_id: &str,
        key: &str,
        receipt: &mut TenantOffboardingReceipt,
        revision: &mut i64,
        stage: TenantOffboardingStage,
        affected_records: u64,
    ) -> Result<(), CoreError> {
        if receipt.stages.iter().any(|entry| entry.stage == stage) {
            return Ok(());
        }
        receipt.stages.push(TenantOffboardingStageReceipt {
            stage,
            completed_at: Utc::now(),
            affected_records,
        });
        *revision =
            Self::save_offboarding_value(state_store, organization_id, key, *revision, receipt)
                .await?;
        Ok(())
    }

    async fn active_organization_executions(
        execution_store: &dyn ExecutionStore,
        organization_id: &str,
    ) -> Result<u64, CoreError> {
        let context = NodeContext::new();
        let mut cursor: Option<ExecutionScanCursor> = None;
        let mut count = 0u64;
        loop {
            let page = execution_store
                .list_execution_scan_page(&context, cursor.as_ref(), MAX_EXECUTION_SCAN_PAGE_SIZE)
                .await?;
            for execution in page.executions {
                if execution.metadata.scope.organization_id == organization_id
                    && !execution.status.is_terminal()
                {
                    count = count.saturating_add(1);
                }
            }
            let Some(next_cursor) = page.next_cursor else {
                break;
            };
            if cursor.as_ref() == Some(&next_cursor) {
                return Err(CoreError::Store {
                    reason: "organization execution scan did not advance".into(),
                });
            }
            cursor = Some(next_cursor);
        }
        Ok(count)
    }

    fn execution_control_scope(execution: &ExecutionView) -> ControlScope {
        ControlScope {
            organization: execution.metadata.scope.organization_id.clone(),
            namespace: if execution.metadata.namespace.is_empty() {
                execution.metadata.scope.project_id.clone()
            } else {
                execution.metadata.namespace.clone()
            },
            environment: if execution.metadata.environment.is_empty() {
                execution.metadata.scope.environment.clone()
            } else {
                execution.metadata.environment.clone()
            },
        }
    }

    fn offboarding_command_id(
        preview_id: &str,
        operation: &str,
        execution: &ExecutionRef,
    ) -> String {
        let digest = Sha256::digest(
            [
                preview_id.as_bytes(),
                operation.as_bytes(),
                execution.execution_id.as_bytes(),
                execution.run_id.as_bytes(),
            ]
            .concat(),
        );
        format!("offboard-{preview_id}-{}", hex::encode(&digest[..16]))
    }

    async fn wait_for_organization_executions(
        &self,
        organization_id: &str,
        preview_id: &str,
        policy: OffboardingRunningPolicy,
        wait_timeout_ms: Option<u64>,
        execution_store: &dyn ExecutionStore,
    ) -> Result<(), CoreError> {
        let deadline =
            wait_timeout_ms.map(|timeout| Instant::now() + Duration::from_millis(timeout));
        loop {
            let mut cursor: Option<ExecutionScanCursor> = None;
            loop {
                let page = execution_store
                    .list_execution_scan_page(
                        &NodeContext::new(),
                        cursor.as_ref(),
                        MAX_EXECUTION_SCAN_PAGE_SIZE,
                    )
                    .await?;
                for execution in page.executions {
                    if execution.metadata.scope.organization_id != organization_id
                        || execution.status.is_terminal()
                        || policy == OffboardingRunningPolicy::Wait
                    {
                        continue;
                    }
                    let control_scope = Self::execution_control_scope(&execution);
                    control_scope.validate()?;
                    let execution_ref = execution.execution.clone();
                    let command_id = Self::offboarding_command_id(
                        preview_id,
                        &format!("cancel-{}", execution.revision),
                        &execution_ref,
                    );
                    let request = ExecutionControlRequest {
                        scope: control_scope,
                        execution: execution_ref,
                        command_id,
                        expected_revision: execution.revision,
                        reason: "organization offboarding".into(),
                        action: RemoteControlAction::Cancel,
                    };
                    let result = self.runtime.read().await.control_execution(request).await;
                    if let Err(error) = result
                        && !matches!(
                            error,
                            CoreError::ExecutionConflict | CoreError::ExecutionNotFound
                        )
                    {
                        return Err(error);
                    }
                }
                let Some(next_cursor) = page.next_cursor else {
                    break;
                };
                if cursor.as_ref() == Some(&next_cursor) {
                    return Err(CoreError::Store {
                        reason: "organization execution scan did not advance".into(),
                    });
                }
                cursor = Some(next_cursor);
            }

            if Self::active_organization_executions(execution_store, organization_id).await? == 0 {
                return Ok(());
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(CoreError::ExecutionConflict);
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    pub fn with_accepted_tokens(mut self, accepted_tokens: Arc<AcceptedTokens>) -> Self {
        self.accepted_tokens = Some(accepted_tokens);
        self
    }

    pub fn with_engine_accepted_tokens(mut self, accepted_tokens: Arc<AcceptedTokens>) -> Self {
        self.engine_accepted_tokens = Some(accepted_tokens);
        self
    }

    pub fn with_session_revocation(
        mut self,
        revocations: Arc<RevocationList>,
        revoker: Arc<dyn WorkerSessionRevocationPort>,
    ) -> Self {
        self.revocations = Some(revocations);
        self.session_revoker = Some(revoker);
        self
    }

    pub fn with_egress_control(mut self, egress_control: Arc<dyn EgressPolicyControlPort>) -> Self {
        self.egress_control = Some(egress_control);
        self
    }

    pub fn with_quarantine_reprocessor(
        mut self,
        reprocessor: Arc<dyn QuarantineReprocessPort>,
    ) -> Self {
        self.quarantine_reprocessor = Some(reprocessor);
        self
    }

    pub fn with_schedule_store(
        mut self,
        schedule_store: Option<Arc<dyn ScheduleStorePort>>,
    ) -> Self {
        self.schedule_store = schedule_store;
        self
    }

    pub fn with_archive_control(
        mut self,
        archive_control: Option<Arc<dyn TenantArchiveControlPort>>,
    ) -> Self {
        self.archive_control = archive_control;
        self
    }

    pub fn with_secret_allowlists(
        mut self,
        secret_allowlists: Option<Arc<dyn TenantSecretAllowlistControlPort>>,
    ) -> Self {
        self.secret_allowlists = secret_allowlists;
        self
    }

    fn encode_worker_page_token(selector: &AdminSelector, worker_id: &str) -> String {
        let scope = selector.canonical_key();
        format!("{}:{scope}:{worker_id}", scope.len())
    }

    fn decode_worker_page_token(
        selector: &AdminSelector,
        token: &str,
    ) -> Result<String, CoreError> {
        let invalid = || CoreError::InvalidCommand {
            reason: "worker page token is invalid".into(),
        };
        if token.is_empty() || token.len() > 1_024 || token.chars().any(char::is_control) {
            return Err(invalid());
        }
        let (scope_length, token_body) = token.split_once(':').ok_or_else(invalid)?;
        let scope_length = scope_length.parse::<usize>().map_err(|_| invalid())?;
        let scope = token_body.get(..scope_length).ok_or_else(invalid)?;
        if scope != selector.canonical_key() {
            return Err(invalid());
        }
        let worker_id = token_body
            .get(scope_length..)
            .and_then(|rest| rest.strip_prefix(':'))
            .filter(|worker_id| !worker_id.is_empty() && worker_id.len() <= MAX_WORKER_ID_BYTES)
            .ok_or_else(invalid)?;
        Ok(worker_id.to_owned())
    }

    fn permission(operation: AdminOperationKind) -> AuthorizationPermission {
        match operation {
            AdminOperationKind::Status => AuthorizationPermission::HostStatusRead,
            AdminOperationKind::ListWorkers => AuthorizationPermission::HostStatusRead,
            AdminOperationKind::PauseAdmission | AdminOperationKind::ResumeAdmission => {
                AuthorizationPermission::HostAdmissionControl
            }
            AdminOperationKind::SetTenantQuota => AuthorizationPermission::HostQuotaConfigure,
            AdminOperationKind::TenantUsageRead => AuthorizationPermission::HostStatusRead,
            AdminOperationKind::TenantOperatorAllowSetRead
            | AdminOperationKind::TenantEgressPolicyRead => AuthorizationPermission::HostStatusRead,
            AdminOperationKind::SetTenantOperatorAllowSet => {
                AuthorizationPermission::PluginActivate
            }
            AdminOperationKind::TenantOffboardingPreview
            | AdminOperationKind::TenantOffboardingReceiptRead
            | AdminOperationKind::OffboardOrganization => {
                AuthorizationPermission::HostOrganizationOffboard
            }
            AdminOperationKind::DrainHost => AuthorizationPermission::HostDrain,
            AdminOperationKind::ListWorkflowVersions => {
                AuthorizationPermission::RegistryVersionsRead
            }
            AdminOperationKind::MoveWorkflowTag => AuthorizationPermission::RegistryTagMove,
            AdminOperationKind::DisableWorkflowVersion
            | AdminOperationKind::EnableWorkflowVersion => {
                AuthorizationPermission::RegistryVersionDisable
            }
            AdminOperationKind::ApplyConfig | AdminOperationKind::RollbackConfig => {
                AuthorizationPermission::ConfigApply
            }
            AdminOperationKind::SetAcceptedTokens => AuthorizationPermission::CredentialRotate,
            AdminOperationKind::RevokeSession => AuthorizationPermission::CredentialRotate,
            AdminOperationKind::ApplyEgressPolicy => AuthorizationPermission::EgressControl,
            AdminOperationKind::ReprocessQuarantined | AdminOperationKind::ListQuarantined => {
                AuthorizationPermission::IngressReprocess
            }
            AdminOperationKind::DeploymentRead => AuthorizationPermission::DeploymentRead,
            AdminOperationKind::SetRolloutPolicy | AdminOperationKind::SetBuildState => {
                AuthorizationPermission::DeploymentRollout
            }
        }
    }

    fn validate_deployment_scope(
        selector: &AdminSelector,
        scope: &ProductScope,
        workflow_id: Option<&str>,
    ) -> Result<(), CoreError> {
        scope.validate()?;
        match selector {
            AdminSelector::Host => Ok(()),
            AdminSelector::Tenant { tenant_id } if tenant_id == &scope.organization_id => Ok(()),
            AdminSelector::Workflow {
                scope: selected_scope,
                workflow_id: selected_workflow,
            } if selected_scope == scope
                && workflow_id.is_none_or(|workflow| workflow == selected_workflow) =>
            {
                Ok(())
            }
            _ => Err(CoreError::InvalidCommand {
                reason: "deployment scope is outside the selected admin scope".into(),
            }),
        }
    }

    fn deployment_registry(
        runtime: &FlektorRuntime,
    ) -> Result<Arc<dyn DeploymentRegistryPort>, CoreError> {
        runtime
            .host()
            .ports()
            .connector::<DeploymentRegistryConnectorKey>()
            .map_err(|_| CoreError::DeploymentRegistryUnavailable)
    }

    fn audit_policy(operation: AdminOperationKind) -> AdminAuditPolicy {
        match operation.audit_mode() {
            AdminAuditMode::Required => AdminAuditPolicy::Required,
            AdminAuditMode::BestEffort => AdminAuditPolicy::BestEffort,
        }
    }

    async fn record_audit(
        &self,
        event: AdminAuditEvent,
        policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        let Some(audit) = &self.audit else {
            if policy == AdminAuditPolicy::Required {
                return Err(CoreError::AdminAuditUnavailable);
            }
            tracing::warn!(
                event = "host_admin_audit_unavailable",
                policy = "best_effort"
            );
            return Ok(());
        };
        match audit.record(event, policy).await {
            Ok(()) => Ok(()),
            Err(_) if policy == AdminAuditPolicy::BestEffort => {
                tracing::warn!(event = "host_admin_audit_failed", policy = "best_effort");
                Ok(())
            }
            Err(_) => Err(CoreError::AdminAuditUnavailable),
        }
    }

    async fn audit_offboarding_read(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        operation: AdminOperationKind,
        command_id: AdminCommandId,
        kind: AdminAuditKind,
        state: AdminState,
    ) -> Result<(), CoreError> {
        let event = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind,
                scope: selector.admin_scope(),
                command_id,
                permission: Self::permission(operation),
                selector: selector.clone(),
                expected_revision: None,
                applied_revision: (state == AdminState::Applied).then_some(0),
                state,
            },
        )?;
        self.record_audit(event, AdminAuditPolicy::Required).await
    }

    async fn audit_policy_read(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        operation: AdminOperationKind,
        command_id: AdminCommandId,
        kind: AdminAuditKind,
        revision: Option<u64>,
    ) -> Result<(), CoreError> {
        let state = if kind == AdminAuditKind::Result {
            AdminState::Applied
        } else {
            AdminState::Requested
        };
        if state == AdminState::Applied && revision.is_none() {
            return Err(CoreError::AdminUnavailable);
        }
        let event = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind,
                scope: selector.admin_scope(),
                command_id,
                permission: Self::permission(operation),
                selector: selector.clone(),
                expected_revision: None,
                applied_revision: revision,
                state,
            },
        )?;
        self.record_audit(event, Self::audit_policy(operation))
            .await
    }

    async fn audit_denial(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        operation: AdminOperationKind,
        command_id: AdminCommandId,
        expected_revision: Option<u64>,
    ) -> Result<(), CoreError> {
        let event = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind: AdminAuditKind::Denied,
                scope: selector.admin_scope(),
                command_id,
                permission: Self::permission(operation),
                selector: selector.clone(),
                expected_revision,
                applied_revision: None,
                state: AdminState::Rejected,
            },
        )?;
        self.record_audit(event, Self::audit_policy(operation))
            .await
    }

    async fn authorize(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        operation: AdminOperationKind,
        command_id: AdminCommandId,
        expected_revision: Option<u64>,
    ) -> Result<(), CoreError> {
        selector.validate()?;
        if let Err(error) = self
            .authorizer
            .authorize(identity, Self::permission(operation), selector)
            .await
        {
            self.audit_denial(identity, selector, operation, command_id, expected_revision)
                .await?;
            return Err(error);
        }
        Ok(())
    }

    async fn claim(
        &self,
        identity: AdminCommandIdentity,
        operation: AdminOperationKind,
    ) -> Result<AdminClaimOutcome, CoreError> {
        let Some(store) = &self.store else {
            return Ok(AdminClaimOutcome::Volatile);
        };
        let permits_volatile_fallback = matches!(
            operation,
            AdminOperationKind::PauseAdmission | AdminOperationKind::DrainHost
        );
        match store
            .claim_admin_command(
                identity.clone(),
                self.owner_id.clone(),
                ADMIN_COMMAND_LEASE_MS,
            )
            .await
        {
            Ok(AdminCommandClaimOutcome::Claimed(claim)) => Ok(AdminClaimOutcome::Claimed(claim)),
            Ok(AdminCommandClaimOutcome::Completed(receipt)) => {
                Self::check_fingerprint(receipt, &identity).map(AdminClaimOutcome::Completed)
            }
            Ok(AdminCommandClaimOutcome::InProgress { retry_after_ms }) => {
                Err(CoreError::AdminRateLimited {
                    retry_after_ms: Some(retry_after_ms),
                })
            }
            Err(CoreError::AdminCommandConflict) => Err(CoreError::AdminCommandConflict),
            Err(CoreError::AdminRateLimited { retry_after_ms }) => {
                Err(CoreError::AdminRateLimited { retry_after_ms })
            }
            Err(CoreError::AdapterNotConfigured { .. }) if permits_volatile_fallback => {
                Ok(AdminClaimOutcome::Volatile)
            }
            Err(_) if permits_volatile_fallback => {
                tracing::warn!(event = "host_admin_durable_authority_unavailable");
                Ok(AdminClaimOutcome::Volatile)
            }
            Err(_) => Err(CoreError::AdminUnavailable),
        }
    }

    async fn find_cached_receipt(
        &self,
        identity: &AdminCommandIdentity,
    ) -> Result<Option<AdminReceipt>, CoreError> {
        if let Some(store) = &self.store {
            match store
                .load_admin_command(&identity.scope, &identity.command_id)
                .await
            {
                Ok(Some(receipt)) => return Self::check_fingerprint(receipt, identity).map(Some),
                Ok(None) | Err(CoreError::AdapterNotConfigured { .. }) => {}
                Err(_) => {}
            }
        }
        let key = AdminReceiptKey::from_identity(identity);
        let receipts = self.volatile_receipts.lock().await;
        receipts
            .get(&key)
            .cloned()
            .map(|receipt| Self::check_fingerprint(receipt, identity))
            .transpose()
    }

    fn check_fingerprint(
        receipt: AdminReceipt,
        identity: &AdminCommandIdentity,
    ) -> Result<AdminReceipt, CoreError> {
        receipt.validate()?;
        if receipt.fingerprint != identity.fingerprint {
            return Err(CoreError::AdminCommandConflict);
        }
        Ok(receipt)
    }

    async fn apply_operation(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        identity: &VerifiedIdentity,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdminOperationOutcome, CoreError> {
        match &command.body {
            AdminCommandBody::OffboardOrganization { .. } => {
                self.offboard_organization(selector, command, identity, claim)
                    .await
            }
            AdminCommandBody::SetTenantQuota { limits } => {
                self.apply_tenant_quota(selector, command, limits).await
            }
            AdminCommandBody::SetTenantOperatorAllowSet { operators } => {
                self.apply_tenant_operator_allow_set(selector, command, operators)
                    .await
            }
            AdminCommandBody::SetRolloutPolicy {
                scope,
                workflow_id,
                policy,
            } => {
                self.apply_rollout_policy(selector, command, scope, workflow_id, policy)
                    .await
            }
            AdminCommandBody::SetBuildState {
                deployment,
                build_id,
                state,
            } => {
                self.apply_build_state(selector, command, deployment, build_id, *state)
                    .await
            }
            AdminCommandBody::ReprocessQuarantined {
                quarantine_ids,
                expected_state,
            } => {
                self.reprocess_quarantined(
                    selector,
                    command,
                    identity,
                    quarantine_ids,
                    *expected_state,
                )
                .await
            }
            AdminCommandBody::RevokeSession {
                worker_id,
                session_id,
            } => {
                self.revoke_worker_session(selector, command, worker_id, session_id)
                    .await
            }
            AdminCommandBody::ApplyEgressPolicy { policy } => {
                self.apply_egress_policy(selector, command, policy).await
            }
            AdminCommandBody::SetAcceptedTokens {
                scope,
                current,
                next,
                next_not_after,
            } => {
                self.rotate_accepted_tokens(
                    selector,
                    command,
                    scope,
                    current,
                    next.as_ref(),
                    *next_not_after,
                )
                .await
            }
            AdminCommandBody::MoveWorkflowTag { .. }
            | AdminCommandBody::DisableWorkflowVersion { .. }
            | AdminCommandBody::EnableWorkflowVersion { .. } => self
                .apply_workflow_operation(selector, command, identity)
                .await
                .map(AdminOperationOutcome::applied),
            AdminCommandBody::ApplyConfig { .. } | AdminCommandBody::RollbackConfig { .. } => {
                self.apply_config_operation(selector, command).await
            }
            _ => {
                self.apply_admission_operation(selector, command, claim)
                    .await
            }
        }
    }

    async fn apply_tenant_quota(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        limits: &TenantQuotaLimits,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "tenant quota changes require a tenant selector".into(),
            });
        };
        let expected_revision = Self::expected_admin_revision(command)?;
        let flow_control = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().flow_control.clone()
        }
        .ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "FlowControlStorePort.tenant_quotas".into(),
        })?;
        let revision = flow_control
            .configure_tenant_quota(&NodeContext::new(), tenant_id, expected_revision, limits)
            .await?;
        Ok(AdminOperationOutcome::applied(revision))
    }

    async fn apply_tenant_operator_allow_set(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        operators: &serde_json::Value,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "operator allow-set changes require a tenant selector".into(),
            });
        };
        let operators = serde_json::from_value::<Vec<TenantOperatorGrant>>(operators.clone())
            .map_err(|_| CoreError::InvalidCommand {
                reason: "tenant operator allow-set is invalid".into(),
            })?;
        let unique = operators.iter().cloned().collect::<BTreeSet<_>>();
        if unique.len() != operators.len() {
            return Err(CoreError::InvalidCommand {
                reason: "tenant operator allow-set contains duplicate entries".into(),
            });
        }
        let expected_revision = Self::expected_admin_revision(command)?;
        let authorization = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().tenant_operator_authorization.clone()
        }
        .ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "TenantOperatorAuthorizationPort".into(),
        })?;
        let updated = authorization
            .compare_and_set_allow_set(tenant_id, expected_revision, unique)
            .await?;
        Ok(AdminOperationOutcome::applied(updated.revision))
    }

    async fn apply_rollout_policy(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        scope: &ProductScope,
        workflow_id: &str,
        policy: &RolloutPolicy,
    ) -> Result<AdminOperationOutcome, CoreError> {
        Self::validate_deployment_scope(selector, scope, Some(workflow_id))?;
        let expected_revision = Self::expected_admin_revision(command)?;
        let (registry, mutation_identity) = {
            let runtime = self.runtime.read().await;
            let mutation_identity: DeploymentMutationIdentity = runtime
                .deployment_mutation_identity()
                .await
                .ok_or(CoreError::InvalidFencing)?;
            (Self::deployment_registry(&runtime)?, mutation_identity)
        };
        let result = registry
            .set_rollout_policy(
                &NodeContext::new(),
                &SetRolloutPolicyRequest {
                    scope: scope.clone(),
                    workflow_id: workflow_id.to_owned(),
                    expected_revision,
                    command_id: command.command_id.as_str().to_owned(),
                    policy: policy.clone(),
                },
                &mutation_identity,
            )
            .await?;
        Ok(AdminOperationOutcome::applied(result.revision))
    }

    async fn apply_build_state(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        deployment: &DeploymentId,
        build_id: &str,
        state: BuildState,
    ) -> Result<AdminOperationOutcome, CoreError> {
        Self::validate_deployment_scope(selector, &deployment.scope, None)?;
        let expected_revision = Self::expected_admin_revision(command)?;
        let (registry, mutation_identity) = {
            let runtime = self.runtime.read().await;
            let mutation_identity: DeploymentMutationIdentity = runtime
                .deployment_mutation_identity()
                .await
                .ok_or(CoreError::InvalidFencing)?;
            (Self::deployment_registry(&runtime)?, mutation_identity)
        };
        let result = registry
            .set_build_state(
                &NodeContext::new(),
                &SetBuildStateRequest {
                    deployment: deployment.clone(),
                    build_id: build_id.to_owned(),
                    state,
                    expected_revision,
                    command_id: command.command_id.as_str().to_owned(),
                },
                &mutation_identity,
            )
            .await?;
        Ok(AdminOperationOutcome::applied(result.revision))
    }

    async fn reprocess_quarantined(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        identity: &VerifiedIdentity,
        quarantine_ids: &[String],
        expected_state: QuarantineState,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "quarantine reprocessing requires a tenant selector".into(),
            });
        };
        let reprocessor: Arc<dyn QuarantineReprocessPort> = match &self.quarantine_reprocessor {
            Some(reprocessor) => Arc::clone(reprocessor),
            None => self.quarantine_store().await?,
        };
        let expected_revision = Self::expected_admin_revision(command)?;
        let receipt = reprocessor
            .reprocess(QuarantineReprocessRequest {
                tenant_id: tenant_id.clone(),
                quarantine_ids: quarantine_ids.to_vec(),
                command_id: command.command_id.clone(),
                expected_state,
                expected_revision,
                actor: identity.principal.clone(),
            })
            .await?;
        Ok(AdminOperationOutcome::applied(receipt.revision))
    }

    /// Returns the quarantine that the Host composed from the `quarantine` module.
    async fn quarantine_store(&self) -> Result<Arc<dyn QuarantineStorePort>, CoreError> {
        let runtime = self.runtime.read().await;
        runtime
            .host()
            .ports()
            .quarantine
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "quarantine module".into(),
            })
    }

    async fn revoke_worker_session(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        worker_id: &str,
        session_id: &str,
    ) -> Result<AdminOperationOutcome, CoreError> {
        if !matches!(selector, AdminSelector::Host) {
            return Err(CoreError::InvalidCommand {
                reason: "worker session revocation requires the host selector".into(),
            });
        }
        let expected_revision = Self::expected_admin_revision(command)?;
        let revocations = self
            .revocations
            .as_ref()
            .ok_or(CoreError::AdminUnavailable)?;
        let revoker = self
            .session_revoker
            .as_ref()
            .ok_or(CoreError::AdminUnavailable)?;
        let now = Utc::now();
        let entry = RevokedSession::new(
            worker_id.to_owned(),
            session_id.to_owned(),
            now + SESSION_REVOCATION_TTL,
        )
        .map_err(|_| CoreError::InvalidCommand {
            reason: "worker session revocation is invalid".into(),
        })?;
        let next_revision = if let Some(store) = &self.store {
            store
                .record_revoked_session(&entry, expected_revision)
                .await?
        } else {
            expected_revision
                .checked_add(1)
                .ok_or(CoreError::AdminUnavailable)?
        };
        let applied_revision = revocations
            .revoke(entry, expected_revision, now)
            .map_err(|_| CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: revocations.revision(),
            })?;
        if next_revision != applied_revision {
            return Err(CoreError::AdminUnavailable);
        }
        revoker.invalidate_session(worker_id, session_id).await?;
        Ok(AdminOperationOutcome::applied(applied_revision))
    }

    async fn apply_egress_policy(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        policy: &RedactedAdminValue,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let expected_revision = Self::expected_admin_revision(command)?;
        let policy =
            serde_json::from_value::<EgressPolicy>(policy.as_value().clone()).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "egress policy is invalid".into(),
                }
            })?;
        match selector {
            AdminSelector::Host => {
                let outcome = self
                    .egress_control
                    .as_ref()
                    .ok_or(CoreError::AdminUnavailable)?
                    .apply_policy(policy, expected_revision)
                    .await?;
                Ok(AdminOperationOutcome::applied(outcome.revision))
            }
            #[cfg(feature = "egress")]
            AdminSelector::Tenant { tenant_id } => {
                let control = self
                    .egress_control
                    .as_ref()
                    .ok_or(CoreError::AdminUnavailable)?;
                control.validate_policy(&policy).await?;
                let tenant_policy = {
                    let runtime = self.runtime.read().await;
                    runtime.host().ports().tenant_egress_policy.clone()
                }
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "TenantEgressPolicyPort".into(),
                })?;
                let updated = tenant_policy
                    .compare_and_set_policy(tenant_id, expected_revision, policy)
                    .await?;
                Ok(AdminOperationOutcome::applied(updated.revision))
            }
            _ => Err(CoreError::InvalidCommand {
                reason: "egress policy updates require the host or tenant selector".into(),
            }),
        }
    }

    fn expected_admin_revision(command: &AdminCommand<AdminCommandBody>) -> Result<u64, CoreError> {
        command
            .expected_revision
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "admin mutation requires an expected revision".into(),
            })
    }

    async fn rotate_accepted_tokens(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        scope: &AcceptedTokenScope,
        current: &SecretToken,
        next: Option<&SecretToken>,
        next_not_after: Option<chrono::DateTime<Utc>>,
    ) -> Result<AdminOperationOutcome, CoreError> {
        if !matches!(selector, AdminSelector::Host) {
            return Err(CoreError::InvalidCommand {
                reason: "credential rotation requires the host selector".into(),
            });
        }
        let accepted_tokens = match scope {
            AcceptedTokenScope::Admin => self.accepted_tokens.as_ref(),
            AcceptedTokenScope::Engine => self.engine_accepted_tokens.as_ref(),
        }
        .ok_or(CoreError::AdminUnavailable)?;
        let expected_revision = Self::expected_admin_revision(command)?;
        let revision = accepted_tokens
            .replace_if_revision(
                current.as_secret_str().to_owned(),
                next.map(|token| token.as_secret_str().to_owned()),
                next_not_after,
                Some(expected_revision),
                Utc::now(),
            )
            .map_err(|error| match error {
                AcceptedTokensError::RevisionConflict { expected, actual } => {
                    CoreError::AdminRevisionConflict { expected, actual }
                }
                AcceptedTokensError::LockUnavailable | AcceptedTokensError::RevisionOverflow => {
                    CoreError::AdminUnavailable
                }
                _ => CoreError::InvalidCommand {
                    reason: "accepted token window is invalid".into(),
                },
            })?;
        Ok(AdminOperationOutcome::applied(revision))
    }

    async fn apply_config_operation(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
    ) -> Result<AdminOperationOutcome, CoreError> {
        if !matches!(selector, AdminSelector::Host) {
            return Err(CoreError::InvalidCommand {
                reason: "runtime configuration operations require the host selector".into(),
            });
        }
        let expected_revision = Self::expected_admin_revision(command)?;
        let runtime = self.runtime.write().await;
        let host_status = runtime
            .read_handle()
            .host_status()
            .await
            .map_err(|_| CoreError::AdminUnavailable)?;
        if host_status.membership.state != Some(EngineMembershipState::Active) {
            return Err(CoreError::AdminUnavailable);
        }
        match &command.body {
            AdminCommandBody::ApplyConfig { snapshot } => {
                let snapshot: RuntimeConfigSnapshot = match serde_json::from_value(snapshot.clone())
                {
                    Ok(snapshot) => snapshot,
                    Err(_) => return Ok(AdminOperationOutcome::rejected("INVALID")),
                };
                runtime
                    .apply_admin_config(snapshot, expected_revision)
                    .await
                    .map(AdminOperationOutcome::config)
            }
            AdminCommandBody::RollbackConfig { revision } => runtime
                .rollback_admin_config(revision, expected_revision)
                .await
                .map(AdminOperationOutcome::config),
            _ => Err(CoreError::InvalidCommand {
                reason: "runtime configuration operation is invalid".into(),
            }),
        }
    }

    async fn apply_admission_operation(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdminOperationOutcome, CoreError> {
        let expected_revision = Self::expected_admin_revision(command)?;
        let admission_selector = Self::admission_selector(selector, &command.body)?;
        let mut runtime = self.runtime.write().await;
        let host_status = runtime
            .read_handle()
            .host_status()
            .await
            .map_err(|_| CoreError::AdminUnavailable)?;
        if host_status.membership.state != Some(EngineMembershipState::Active) {
            return Err(CoreError::AdminUnavailable);
        }
        match &command.body {
            AdminCommandBody::PauseAdmission { max_duration_ms } => runtime
                .pause_admission_with_admin_identity(
                    admission_selector,
                    &command.reason,
                    max_duration_ms.map(Duration::from_millis),
                    Some(expected_revision),
                    claim,
                )
                .await
                .map(|state| AdminOperationOutcome::applied(state.revision())),
            AdminCommandBody::ResumeAdmission => runtime
                .resume_admission_with_admin_identity(
                    &admission_selector,
                    Some(expected_revision),
                    claim,
                )
                .await
                .map(|state| AdminOperationOutcome::applied(state.revision())),
            AdminCommandBody::DrainHost { deadline_ms } => {
                let current = runtime.admission_state(&AdmissionSelector::Host).await?;
                let applied_revision = current
                    .revision()
                    .checked_add(u64::from(!current.is_paused()))
                    .ok_or(CoreError::AdminUnavailable)?;
                runtime
                    .drain_with_admin_identity(
                        Duration::from_millis(*deadline_ms),
                        &command.reason,
                        Some(expected_revision),
                        claim,
                    )
                    .await
                    .map(|_| AdminOperationOutcome::applied(applied_revision))
            }
            _ => Err(CoreError::InvalidCommand {
                reason: "admin operation does not support the selected scope".into(),
            }),
        }
    }

    async fn apply_workflow_operation(
        &self,
        selector: &AdminSelector,
        command: &AdminCommand<AdminCommandBody>,
        identity: &VerifiedIdentity,
    ) -> Result<u64, CoreError> {
        let (scope, workflow_id) = match selector {
            AdminSelector::Workflow { scope, workflow_id } => (scope.clone(), workflow_id.clone()),
            _ => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow registry operations require a workflow selector".into(),
                });
            }
        };
        let registry = {
            let runtime = self.runtime.read().await;
            let read_handle = runtime.read_handle();
            if read_handle
                .host_status()
                .await
                .map_err(|_| CoreError::AdminUnavailable)?
                .membership
                .state
                != Some(EngineMembershipState::Active)
            {
                return Err(CoreError::AdminUnavailable);
            }
            runtime
                .workflow_registry()
                .ok_or(CoreError::AdminUnavailable)?
        };
        let expected_revision =
            command
                .expected_revision
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "admin mutation requires an expected revision".into(),
                })?;
        let context = RegistryMutationContext {
            actor: identity.principal.subject.clone(),
            reason: command.reason.clone(),
            command_id: command.command_id.as_str().to_owned(),
            at: Utc::now(),
        };
        match &command.body {
            AdminCommandBody::MoveWorkflowTag {
                tag,
                target_version,
            } => {
                let target = registry
                    .lookup(&scope, &workflow_id, target_version)
                    .await
                    .map_err(WorkflowRegistryError::into_core_error)?
                    .ok_or_else(|| CoreError::CommandNotFound {
                        identifier: "workflow version".into(),
                    })?;
                self.runtime
                    .write()
                    .await
                    .validate_workflow_promotion(&target)?;
                let expected_version = registry
                    .lookup_selector(&scope, &workflow_id, VersionSelector::Tag(tag.clone()))
                    .await
                    .map_err(WorkflowRegistryError::into_core_error)?
                    .map(|registration| registration.version);
                registry
                    .update_tag(
                        &scope,
                        WorkflowTagMutation {
                            workflow_id,
                            tag: tag.clone(),
                            expected_version,
                            target_version: *target_version,
                            expected_revision,
                            context,
                        },
                    )
                    .await
                    .map(|update| update.revision)
                    .map_err(WorkflowRegistryError::into_core_error)
            }
            AdminCommandBody::DisableWorkflowVersion { version }
            | AdminCommandBody::EnableWorkflowVersion { version } => registry
                .set_version_disabled(
                    &scope,
                    WorkflowVersionMutation {
                        workflow_id,
                        version: *version,
                        disabled: matches!(
                            &command.body,
                            AdminCommandBody::DisableWorkflowVersion { .. }
                        ),
                        expected_revision,
                        context,
                    },
                )
                .await
                .map(|update| update.revision)
                .map_err(WorkflowRegistryError::into_core_error),
            _ => Err(CoreError::InvalidCommand {
                reason: "admin operation does not support the selected scope".into(),
            }),
        }
    }

    fn admission_selector(
        selector: &AdminSelector,
        operation: &AdminCommandBody,
    ) -> Result<AdmissionSelector, CoreError> {
        match (selector, operation) {
            (AdminSelector::Host, _) => Ok(AdmissionSelector::Host),
            (
                AdminSelector::Tenant { tenant_id },
                AdminCommandBody::PauseAdmission { .. } | AdminCommandBody::ResumeAdmission,
            ) => Ok(AdmissionSelector::Organization {
                organization_id: tenant_id.clone(),
            }),
            (
                AdminSelector::Workflow { scope, workflow_id },
                AdminCommandBody::PauseAdmission { .. } | AdminCommandBody::ResumeAdmission,
            ) => Ok(AdmissionSelector::Workflow {
                scope: scope.clone(),
                workflow_id: workflow_id.clone(),
            }),
            _ => Err(CoreError::InvalidCommand {
                reason: "admin operation does not support the selected scope".into(),
            }),
        }
    }

    async fn store_receipt(
        &self,
        claim: Option<&AdminCommandClaim>,
        mut receipt: AdminReceipt,
    ) -> Result<AdminReceipt, CoreError> {
        let Some((store, claim)) = self.store.as_ref().zip(claim) else {
            return Ok(receipt);
        };
        receipt.durability = AdminReceiptDurability::Durable;
        if store.complete_admin_command(claim, &receipt).await.is_err() {
            return Err(CoreError::AdminUnavailable);
        }
        Ok(receipt)
    }

    async fn remember_volatile(&self, receipt: AdminReceipt) -> Result<(), CoreError> {
        if receipt.durability == AdminReceiptDurability::Durable {
            return Ok(());
        }
        let key = AdminReceiptKey {
            scope: receipt.scope.clone(),
            command_id: receipt.command_id.clone(),
        };
        let mut receipts = self.volatile_receipts.lock().await;
        if !receipts.contains_key(&key) && receipts.len() >= MAX_ADMIN_RECEIPTS {
            return Err(CoreError::AdminUnavailable);
        }
        receipts.insert(key, receipt);
        Ok(())
    }
}

#[async_trait]
impl HostAdminCommandsPort for HostAdminCommands {
    async fn tenant_operator_allow_set(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
    ) -> Result<TenantOperatorAllowSet, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "operator allow-set reads require a tenant selector".into(),
            });
        };
        let command_id = AdminCommandId::new(format!("read-{}", Uuid::new_v4()))?;
        let operation = AdminOperationKind::TenantOperatorAllowSetRead;
        self.authorize(identity, selector, operation, command_id.clone(), None)
            .await?;
        self.audit_policy_read(
            identity,
            selector,
            operation,
            command_id.clone(),
            AdminAuditKind::Requested,
            None,
        )
        .await?;
        let authorization = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().tenant_operator_authorization.clone()
        }
        .ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "TenantOperatorAuthorizationPort".into(),
        })?;
        let result = authorization.load_allow_set(tenant_id).await?;
        self.audit_policy_read(
            identity,
            selector,
            operation,
            command_id,
            AdminAuditKind::Result,
            Some(result.revision),
        )
        .await?;
        Ok(result.as_ref().clone())
    }

    #[cfg(feature = "egress")]
    async fn tenant_egress_policy(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
    ) -> Result<TenantEgressPolicySnapshot, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "egress policy reads require a tenant selector".into(),
            });
        };
        let command_id = AdminCommandId::new(format!("read-{}", Uuid::new_v4()))?;
        let operation = AdminOperationKind::TenantEgressPolicyRead;
        self.authorize(identity, selector, operation, command_id.clone(), None)
            .await?;
        self.audit_policy_read(
            identity,
            selector,
            operation,
            command_id.clone(),
            AdminAuditKind::Requested,
            None,
        )
        .await?;
        let tenant_policy = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().tenant_egress_policy.clone()
        }
        .ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "TenantEgressPolicyPort".into(),
        })?;
        let result = tenant_policy.load_policy(tenant_id).await?;
        self.audit_policy_read(
            identity,
            selector,
            operation,
            command_id,
            AdminAuditKind::Result,
            Some(result.revision),
        )
        .await?;
        Ok(result.as_ref().clone())
    }

    async fn preview_organization_offboarding(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        running_policy: OffboardingRunningPolicy,
        archive_policy: OffboardingArchivePolicy,
    ) -> Result<TenantOffboardingPreview, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "organization offboarding requires a tenant selector".into(),
            });
        };
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingPreview,
            command_id.clone(),
            None,
        )
        .await?;
        self.audit_offboarding_read(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingPreview,
            command_id.clone(),
            AdminAuditKind::Requested,
            AdminState::Requested,
        )
        .await?;
        let counts = self.offboarding_counts(tenant_id).await?;
        let generated_at = Utc::now();
        let expires_at = generated_at + ChronoDuration::minutes(15);
        let preview_id = format!("off-{}", Uuid::new_v4().simple());
        let digest = Self::offboarding_preview_digest(
            tenant_id,
            generated_at,
            expires_at,
            running_policy,
            archive_policy,
            &counts,
        )?;
        let preview = TenantOffboardingPreview {
            organization_id: tenant_id.clone(),
            preview_id,
            digest,
            generated_at,
            expires_at,
            running_policy,
            archive_policy,
            counts,
        };
        preview.validate()?;
        let state_store = self.offboarding_state_store().await?;
        let key = Self::preview_state_key(&preview.preview_id)?;
        Self::save_offboarding_value(&*state_store, tenant_id, &key, 0, &preview).await?;
        self.audit_offboarding_read(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingPreview,
            command_id,
            AdminAuditKind::Result,
            AdminState::Applied,
        )
        .await?;
        Ok(preview)
    }

    async fn organization_offboarding_receipt(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        preview_id: &str,
    ) -> Result<TenantOffboardingReceipt, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "organization offboarding requires a tenant selector".into(),
            });
        };
        Component::validate(preview_id, "offboarding preview id")?;
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingReceiptRead,
            command_id.clone(),
            None,
        )
        .await?;
        self.audit_offboarding_read(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingReceiptRead,
            command_id.clone(),
            AdminAuditKind::Requested,
            AdminState::Requested,
        )
        .await?;
        let state_store = self.offboarding_state_store().await?;
        let key = Self::receipt_state_key(preview_id)?;
        let Some((receipt, _)) = Self::load_offboarding_value::<TenantOffboardingReceipt>(
            &*state_store,
            tenant_id,
            &key,
        )
        .await?
        else {
            return Err(CoreError::ExecutionNotFound);
        };
        if receipt.organization_id != *tenant_id || receipt.preview_id != preview_id {
            return Err(CoreError::ScopeNotFound);
        }
        self.audit_offboarding_read(
            identity,
            selector,
            AdminOperationKind::TenantOffboardingReceiptRead,
            command_id,
            AdminAuditKind::Result,
            AdminState::Applied,
        )
        .await?;
        Ok(receipt)
    }

    async fn usage(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        window: TenantUsageWindow,
    ) -> Result<TenantUsageSnapshot, CoreError> {
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "tenant usage requires a tenant selector".into(),
            });
        };
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::TenantUsageRead,
            command_id,
            None,
        )
        .await?;
        let runtime = self.runtime.read().await;
        let flow_control = runtime.host().ports().flow_control.clone().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort.tenant_usage".into(),
            }
        })?;
        flow_control
            .get_tenant_usage(
                &NodeContext::new(),
                tenant_id,
                window,
                &runtime.host().ports().tenant_quota_defaults,
                Utc::now(),
            )
            .await
    }

    async fn status(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
    ) -> Result<AdminStatusSnapshot, CoreError> {
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::Status,
            command_id.clone(),
            None,
        )
        .await?;
        let admission_selector = Self::admission_selector(
            selector,
            &AdminCommandBody::PauseAdmission {
                max_duration_ms: None,
            },
        )?;
        let runtime = self.runtime.read().await;
        let admission = runtime.admission_state(&admission_selector).await?;
        let status = runtime
            .read_handle()
            .host_status()
            .await
            .map_err(|_| CoreError::AdminUnavailable)?;
        let token_status = self
            .accepted_tokens
            .as_ref()
            .map(|tokens| tokens.status(Utc::now()))
            .transpose()
            .map_err(|_| CoreError::AdminUnavailable)?;
        let engine_token_status = self
            .engine_accepted_tokens
            .as_ref()
            .map(|tokens| tokens.status(Utc::now()))
            .transpose()
            .map_err(|_| CoreError::AdminUnavailable)?;
        let egress_policy_revision = self
            .egress_control
            .as_ref()
            .map(|control| control.revision())
            .transpose()?
            .unwrap_or(0);
        let organization_id = match selector {
            AdminSelector::Host => None,
            AdminSelector::Tenant { tenant_id } => Some(tenant_id.as_str()),
            AdminSelector::Workflow { scope, .. } => Some(scope.organization_id.as_str()),
        };
        let tenant_operator_allow_set_revision = if let Some(organization_id) = organization_id {
            match &runtime.host().ports().tenant_operator_authorization {
                Some(authorization) => {
                    authorization
                        .load_allow_set(organization_id)
                        .await?
                        .revision
                }
                None => 0,
            }
        } else {
            0
        };
        #[cfg(feature = "egress")]
        let tenant_egress_policy_revision = if let Some(organization_id) = organization_id {
            match &runtime.host().ports().tenant_egress_policy {
                Some(tenant_policy) => {
                    let snapshot = tenant_policy.load_policy(organization_id).await?;
                    if snapshot.inherits_host_default {
                        egress_policy_revision
                    } else {
                        snapshot.revision
                    }
                }
                None => 0,
            }
        } else {
            0
        };
        #[cfg(not(feature = "egress"))]
        let tenant_egress_policy_revision = 0;
        let mut deployment_builds = if let Ok(registry) = runtime
            .host()
            .ports()
            .connector::<DeploymentRegistryConnectorKey>(
        ) {
            registry
                .list_all_builds(&NodeContext::new(), organization_id, 100)
                .await?
        } else {
            Vec::new()
        };
        if let AdminSelector::Workflow { scope, workflow_id } = selector {
            deployment_builds.retain(|build| {
                build.deployment.scope == *scope
                    && build
                        .workflows
                        .iter()
                        .any(|workflow| workflow.workflow_id == *workflow_id)
            });
        }
        Ok(AdminStatusSnapshot {
            admission_paused: admission.is_paused(),
            admission_revision: admission.revision(),
            in_flight: u64::try_from(status.worker.in_flight).unwrap_or(u64::MAX),
            membership_active: status.membership.state == Some(EngineMembershipState::Active),
            accepted_tokens_revision: token_status.map_or(0, |status| status.revision),
            token_overlap_active: token_status.is_some_and(|status| status.overlap_active),
            next_token_not_after: token_status.and_then(|status| status.next_not_after),
            engine_accepted_tokens_revision: engine_token_status
                .map_or(0, |status| status.revision),
            engine_token_overlap_active: engine_token_status
                .is_some_and(|status| status.overlap_active),
            engine_next_token_not_after: engine_token_status
                .and_then(|status| status.next_not_after),
            session_revocations_revision: self
                .revocations
                .as_ref()
                .map_or(0, |revocations| revocations.revision()),
            egress_policy_revision,
            tenant_egress_policy_revision,
            tenant_operator_allow_set_revision,
            deployment_builds,
        })
    }

    async fn list_workers(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        page_size: u32,
        page_token: Option<&str>,
    ) -> Result<WorkerPage, CoreError> {
        selector.validate()?;
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::ListWorkers,
            command_id,
            None,
        )
        .await?;
        let cursor = page_token
            .map(|token| Self::decode_worker_page_token(selector, token))
            .transpose()?;
        let read_handle = { self.runtime.read().await.read_handle() };
        let mut workers = read_handle.workers().await?;
        match selector {
            AdminSelector::Host => {}
            AdminSelector::Tenant { tenant_id } => {
                let scope = Scope::new(tenant_id.clone())?;
                workers.retain(|worker| worker.scopes.contains(&scope));
            }
            AdminSelector::Workflow { .. } => {
                return Err(CoreError::InvalidCommand {
                    reason: "worker listing requires the host or tenant selector".into(),
                });
            }
        }
        workers.sort_by(|left, right| left.worker_id.cmp(&right.worker_id));
        let start = cursor.map_or(0, |after| {
            workers.partition_point(|worker| worker.worker_id.as_str() <= after.as_str())
        });
        let limit = usize::try_from(page_size)
            .unwrap_or(usize::MAX)
            .clamp(1, 100);
        let mut remaining = workers.into_iter().skip(start);
        let items = remaining.by_ref().take(limit).collect::<Vec<_>>();
        let next_page_token = remaining.next().and_then(|_| {
            items
                .last()
                .map(|worker| Self::encode_worker_page_token(selector, &worker.worker_id))
        });
        let mut page = WorkerPage::new(items, next_page_token);
        let organization_id = match selector {
            AdminSelector::Host => None,
            AdminSelector::Tenant { tenant_id } => Some(tenant_id.as_str()),
            AdminSelector::Workflow { .. } => None,
        };
        let deployment_registry = {
            let runtime = self.runtime.read().await;
            runtime
                .host()
                .ports()
                .connector::<DeploymentRegistryConnectorKey>()
                .ok()
        };
        if let Some(deployment_registry) = deployment_registry {
            let mut builds = deployment_registry
                .list_all_builds(&NodeContext::new(), organization_id, 100)
                .await?;
            if let AdminSelector::Workflow { scope, workflow_id } = selector {
                builds.retain(|build| {
                    build.deployment.scope == *scope
                        && build
                            .workflows
                            .iter()
                            .any(|workflow| workflow.workflow_id == *workflow_id)
                });
            }
            page.deployment_builds = builds;
        }
        Ok(page)
    }

    async fn list_quarantined(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        state: Option<QuarantineState>,
        page_size: u32,
        page_token: Option<&str>,
    ) -> Result<QuarantinePage, CoreError> {
        selector.validate()?;
        let AdminSelector::Tenant { tenant_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "quarantine listing requires a tenant selector".into(),
            });
        };
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::ListQuarantined,
            command_id,
            None,
        )
        .await?;
        self.quarantine_store()
            .await?
            .list(QuarantineListRequest {
                tenant_id: tenant_id.clone(),
                state,
                page_size: page_size.clamp(1, MAX_QUARANTINE_LIST_PAGE_SIZE),
                after: page_token.map(ToOwned::to_owned),
            })
            .await
    }

    async fn list_deployments(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        scope: &ProductScope,
        limit: usize,
        page_token: Option<&str>,
    ) -> Result<DeploymentBuildPage, CoreError> {
        Self::validate_deployment_scope(
            selector,
            scope,
            match selector {
                AdminSelector::Workflow { workflow_id, .. } => Some(workflow_id),
                _ => None,
            },
        )?;
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::DeploymentRead,
            command_id,
            None,
        )
        .await?;
        let registry = {
            let runtime = self.runtime.read().await;
            Self::deployment_registry(&runtime)?
        };
        let page_size = limit.clamp(1, 100);
        let mut cursor = page_token.map(ToOwned::to_owned);
        let mut builds = Vec::with_capacity(page_size + 1);
        loop {
            let page = registry
                .list_builds_page(
                    &NodeContext::new(),
                    &DeploymentBuildPageRequest {
                        scope: scope.clone(),
                        page_size: 100,
                        page_token: cursor,
                    },
                )
                .await?;
            for build in page.builds {
                let matches_selector = match selector {
                    AdminSelector::Workflow { workflow_id, .. } => build
                        .workflows
                        .iter()
                        .any(|workflow| workflow.workflow_id == *workflow_id),
                    _ => true,
                };
                if matches_selector {
                    builds.push(build);
                    if builds.len() > page_size {
                        let last_returned = &builds[page_size - 1];
                        let next_page_token = DeploymentBuildCursor::after(scope, last_returned)
                            .encode()
                            .map(Some)?;
                        builds.truncate(page_size);
                        return Ok(DeploymentBuildPage {
                            builds,
                            next_page_token,
                        });
                    }
                }
            }
            cursor = page.next_page_token;
            if cursor.is_none() {
                return Ok(DeploymentBuildPage {
                    builds,
                    next_page_token: None,
                });
            }
        }
    }

    async fn get_deployment(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Self::validate_deployment_scope(
            selector,
            &deployment.scope,
            match selector {
                AdminSelector::Workflow { workflow_id, .. } => Some(workflow_id),
                _ => None,
            },
        )?;
        deployment.validate()?;
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::DeploymentRead,
            command_id,
            None,
        )
        .await?;
        let registry = {
            let runtime = self.runtime.read().await;
            Self::deployment_registry(&runtime)?
        };
        let mut builds = registry.get_builds(&NodeContext::new(), deployment).await?;
        if let AdminSelector::Workflow { workflow_id, .. } = selector {
            builds.retain(|build| {
                build
                    .workflows
                    .iter()
                    .any(|workflow| workflow.workflow_id == *workflow_id)
            });
        }
        Ok(builds)
    }

    async fn list_workflow_versions(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        mut query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::ListWorkflowVersions,
            command_id,
            None,
        )
        .await?;
        let AdminSelector::Workflow { scope, workflow_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "workflow version listing requires a workflow selector".into(),
            });
        };
        query.workflow_id.clone_from(workflow_id);
        let registry = self
            .runtime
            .read()
            .await
            .workflow_registry()
            .ok_or(CoreError::AdminUnavailable)?;
        registry
            .list_versions(scope, query)
            .await
            .map_err(WorkflowRegistryError::into_core_error)
    }

    async fn workflow_tag_history(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        let command_id = AdminCommandId::new(format!("read_{}", Uuid::new_v4()))?;
        self.authorize(
            identity,
            selector,
            AdminOperationKind::ListWorkflowVersions,
            command_id,
            None,
        )
        .await?;
        let AdminSelector::Workflow { scope, workflow_id } = selector else {
            return Err(CoreError::InvalidCommand {
                reason: "workflow tag history requires a workflow selector".into(),
            });
        };
        let registry = self
            .runtime
            .read()
            .await
            .workflow_registry()
            .ok_or(CoreError::AdminUnavailable)?;
        registry
            .tag_history(scope, workflow_id, tag)
            .await
            .map_err(WorkflowRegistryError::into_core_error)
    }

    async fn execute(
        &self,
        identity: &VerifiedIdentity,
        selector: &AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, CoreError> {
        command.validate_mutation()?;
        selector.validate()?;
        let operation = command.body.kind();
        self.authorize(
            identity,
            selector,
            operation,
            command.command_id.clone(),
            command.expected_revision,
        )
        .await?;
        let scope = selector.admin_scope();
        let command_identity = command.identity(scope.clone())?;
        let _mutation = self.mutation_gate.lock().await;
        if let Some(receipt) = self.find_cached_receipt(&command_identity).await? {
            return Ok(receipt);
        }
        let claim = match self.claim(command_identity.clone(), operation).await? {
            AdminClaimOutcome::Claimed(claim) => Some(claim),
            AdminClaimOutcome::Completed(receipt) => return Ok(receipt),
            AdminClaimOutcome::Volatile => None,
        };
        if claim.is_none() && self.volatile_receipts.lock().await.len() >= MAX_ADMIN_RECEIPTS {
            return Err(CoreError::AdminUnavailable);
        }
        let policy = Self::audit_policy(operation);
        let requested = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind: AdminAuditKind::Requested,
                scope: scope.clone(),
                command_id: command.command_id.clone(),
                permission: Self::permission(operation),
                selector: selector.clone(),
                expected_revision: command.expected_revision,
                applied_revision: None,
                state: AdminState::Requested,
            },
        )?;
        self.record_audit(requested, policy).await?;
        let applying = AdminState::Requested
            .transition(AdminState::Validated)?
            .transition(AdminState::Accepted)?
            .transition(AdminState::Applying)?;
        let recovered_revision = claim.as_ref().and_then(|claim| claim.applied_revision);
        let operation_result = match recovered_revision {
            Some(revision) => match &command.body {
                AdminCommandBody::DrainHost { deadline_ms } => self
                    .runtime
                    .write()
                    .await
                    .resume_admin_drain(Duration::from_millis(*deadline_ms))
                    .await
                    .map(|_| AdminOperationOutcome::applied(revision)),
                _ => Ok(AdminOperationOutcome::applied(revision)),
            },
            None => {
                self.apply_operation(selector, &command, identity, claim.as_ref())
                    .await
            }
        };
        let is_config_operation = matches!(
            &command.body,
            AdminCommandBody::ApplyConfig { .. } | AdminCommandBody::RollbackConfig { .. }
        );
        let (state, applied_revision, pending_restart_paths, rejection, operation_error) =
            match operation_result {
                Ok(outcome) => (
                    applying.transition(outcome.state.unwrap_or(AdminState::Applied))?,
                    outcome.revision,
                    outcome.pending_restart_paths,
                    outcome.rejection,
                    None,
                ),
                Err(error)
                    if is_config_operation
                        && matches!(
                            &error,
                            CoreError::AdminRevisionConflict { .. }
                                | CoreError::InvalidCommand { .. }
                        ) =>
                {
                    let code = if matches!(&error, CoreError::AdminRevisionConflict { .. }) {
                        "REVISION_CONFLICT"
                    } else {
                        "INVALID"
                    };
                    (
                        applying.transition(AdminState::Rejected)?,
                        None,
                        Vec::new(),
                        Some(RuntimeConfigRejection::new(code, Vec::new())),
                        None,
                    )
                }
                Err(error) => (
                    applying.transition(AdminState::Failed)?,
                    None,
                    Vec::new(),
                    None,
                    Some(error),
                ),
            };
        let receipt = AdminReceipt {
            scope: scope.clone(),
            command_id: command.command_id.clone(),
            fingerprint: command_identity.fingerprint.clone(),
            state,
            expected_revision: command.expected_revision,
            applied_revision,
            pending_restart_paths,
            rejection,
            durability: AdminReceiptDurability::Volatile,
            actor: identity.principal.clone(),
        };
        let receipt = self.store_receipt(claim.as_ref(), receipt).await?;
        receipt.validate()?;
        self.remember_volatile(receipt.clone()).await?;
        let result = AdminAuditEvent::from_identity(
            identity,
            AdminAuditEventInput {
                kind: AdminAuditKind::Result,
                scope,
                command_id: command.command_id,
                permission: Self::permission(operation),
                selector: selector.clone(),
                expected_revision: command.expected_revision,
                applied_revision,
                state,
            },
        )?;
        self.record_audit(result, policy).await?;
        match operation_error {
            Some(error) => Err(error),
            None => Ok(receipt),
        }
    }

    async fn receipt(
        &self,
        identity: &VerifiedIdentity,
        scope: &AdminScope,
        command_id: &AdminCommandId,
    ) -> Result<AdminReceipt, CoreError> {
        command_id.validate()?;
        let selector = match scope {
            AdminScope::Host => AdminSelector::Host,
            AdminScope::Tenant { tenant_id } => AdminSelector::Tenant {
                tenant_id: tenant_id.clone(),
            },
            AdminScope::Workflow { scope, workflow_id } => AdminSelector::Workflow {
                scope: scope.clone(),
                workflow_id: workflow_id.clone(),
            },
        };
        self.authorize(
            identity,
            &selector,
            AdminOperationKind::Status,
            command_id.clone(),
            None,
        )
        .await?;
        let key = AdminReceiptKey {
            scope: scope.clone(),
            command_id: command_id.clone(),
        };
        if let Some(store) = &self.store {
            match store.load_admin_command(scope, command_id).await {
                Ok(Some(receipt)) => {
                    receipt.validate()?;
                    return Ok(receipt);
                }
                Ok(None) | Err(CoreError::AdapterNotConfigured { .. }) => {}
                Err(_) => {}
            }
        }
        let receipt = self
            .volatile_receipts
            .lock()
            .await
            .get(&key)
            .cloned()
            .ok_or_else(|| CoreError::CommandNotFound {
                identifier: "admin receipt".into(),
            })?;
        receipt.validate()?;
        Ok(receipt)
    }
}

#[cfg(test)]
#[path = "admin_tests.rs"]
mod tests;
