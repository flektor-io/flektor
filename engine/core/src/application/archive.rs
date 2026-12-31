use std::mem::take as MemTake;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::OwnedSemaphorePermit as SyncOwnedSemaphorePermit;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use flektor_contracts::domain::context::PrincipalKind;
use flektor_contracts::domain::state::{DEFAULT_ARCHIVE_CHUNK_BYTES, ScopeRetentionPolicy};
use flektor_contracts::domain::{
    context::{DefinitionHash, ExecutionRef, NodeContext, ProductScope},
    error::CoreError,
    state::{ArchiveRetentionConfig, ExecutionView, RetentionPolicy},
    utils::{ENGINE_SEMANTICS_VERSION, Version},
};
use flektor_contracts::ports::{
    ARCHIVE_MANIFEST_FORMAT, ARCHIVE_MANIFEST_VERSION, ARCHIVE_OBJECT_MAX_BYTES,
    ARCHIVE_PAYLOAD_REDACTION_VERSION, ARTIFACT_MAX_BYTES, ARTIFACT_MAX_PARTS,
    ARTIFACT_SCHEMA_VERSION, ArchiveBlockReason, ArchiveClaim, ArchiveClaimRequest,
    ArchiveEventRedactor, ArchiveHoldReceipt, ArchiveHoldRequest, ArchiveLease, ArchiveManifest,
    ArchiveObject, ArchivePolicyWrite, ArchivePurgeReceipt, ArchivePurgeRequest, ArchiveStoreError,
    ArchiveStorePort, ArchivedExecution, ArtifactManifest, ArtifactOwner, ArtifactPartition,
    ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactStorePort,
    ArtifactWriteMetadata, AuditActor, AuditAppendContext, AuditDurability, AuditEventInput,
    AuditExecutionRef, AuditResource, AuditStorePort, AuthorizationDecision,
    AuthorizationDenyReason, AuthorizationPermission, AuthorizationPort, AuthorizationRequest,
    AuthorizationResource, ExecutionStore, PurgeBlocker, ResourceLifecycle,
    SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT, ScopeRetentionPolicyReceipt,
    ScopeRetentionPolicyState,
};
#[cfg(feature = "metrics")]
use flektor_contracts::telemetry::names;
#[cfg(feature = "metrics")]
use metrics::counter;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;
use uuid::Uuid;

const MAX_ARCHIVE_CONCURRENCY: usize = 256;
const MAX_ARCHIVE_CONCURRENCY_PER_SCOPE: u16 = 64;
const MAX_ARCHIVE_RATE_PER_MINUTE: u16 = 10_000;
const ARCHIVE_PAGE_SIZE: usize = 64;
const MAX_ARCHIVE_OBJECTS: usize = 10_000;
const ARCHIVE_CHUNK_SCHEMA: &[u8] = b"flektor.archive/v1/event-chunk";
const ARCHIVE_MANIFEST_SCHEMA: &[u8] = b"flektor.archive/v1/manifest";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveOptions {
    pub enabled: bool,
    pub archive_after: Option<Duration>,
    pub chunk_bytes: usize,
    pub max_archive_bytes: u64,
    pub max_concurrent_exports: usize,
    pub max_concurrent_exports_per_scope: u16,
    pub max_exports_per_scope_per_minute: u16,
    pub lease_duration: Duration,
    pub verification_window: Duration,
}

impl Default for ArchiveOptions {
    fn default() -> Self {
        Self {
            enabled: false,
            archive_after: None,
            chunk_bytes: DEFAULT_ARCHIVE_CHUNK_BYTES,
            max_archive_bytes: ARTIFACT_MAX_BYTES,
            max_concurrent_exports: 16,
            max_concurrent_exports_per_scope: 4,
            max_exports_per_scope_per_minute: 60,
            lease_duration: Duration::from_secs(120),
            verification_window: Duration::from_secs(3600),
        }
    }
}

impl From<&ArchiveRetentionConfig> for ArchiveOptions {
    fn from(config: &ArchiveRetentionConfig) -> Self {
        Self {
            enabled: config.enabled,
            archive_after: (config.archive_after_s > 0)
                .then(|| Duration::from_secs(config.archive_after_s)),
            chunk_bytes: config.chunk_bytes,
            max_archive_bytes: config.max_bytes,
            max_concurrent_exports: usize::from(config.max_concurrent),
            max_concurrent_exports_per_scope: config.max_concurrent_per_scope,
            max_exports_per_scope_per_minute: config.exports_per_scope_per_minute,
            lease_duration: Duration::from_secs(120),
            verification_window: Duration::from_secs(3600),
        }
    }
}

impl ArchiveOptions {
    pub fn validate(&self) -> Result<(), ArchiveExportError> {
        if !(1..=ARCHIVE_OBJECT_MAX_BYTES as usize).contains(&self.chunk_bytes)
            || self.max_archive_bytes == 0
            || self.max_archive_bytes > ARTIFACT_MAX_BYTES
            || self.max_concurrent_exports == 0
            || self.max_concurrent_exports > MAX_ARCHIVE_CONCURRENCY
            || self.max_concurrent_exports_per_scope == 0
            || self.max_concurrent_exports_per_scope > MAX_ARCHIVE_CONCURRENCY_PER_SCOPE
            || self.max_exports_per_scope_per_minute == 0
            || self.max_exports_per_scope_per_minute > MAX_ARCHIVE_RATE_PER_MINUTE
            || self
                .archive_after
                .is_some_and(|delay| delay > Duration::from_secs(365 * 24 * 60 * 60))
            || self.lease_duration.is_zero()
            || self.lease_duration > Duration::from_secs(300)
            || self.verification_window.is_zero()
            || self.verification_window > Duration::from_secs(365 * 24 * 60 * 60)
        {
            return Err(ArchiveExportError::InvalidConfiguration);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration as TimeDuration;
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use async_trait::async_trait;
    use flektor_contracts::domain::context::{
        ExecutionRef, NodeContext, Principal, PrincipalKind, ProductScope,
    };
    use flektor_contracts::domain::error::FlektorError;
    use flektor_contracts::ports::{
        AuthorizationDecision, AuthorizationDenyReason, AuthorizationPermission, AuthorizationPort,
        AuthorizationRequest,
    };

    use super::{
        ArchiveExportAuthorizer, ArchiveExportError, ArchiveExportLifecycle, ArchiveOptions,
        ArchiveRetentionConfig,
    };

    struct AuthorizationRecorder {
        decision: AuthorizationDecision,
        requests: Arc<Mutex<Vec<AuthorizationRequest>>>,
    }

    #[async_trait]
    impl AuthorizationPort for AuthorizationRecorder {
        async fn authorize(
            &self,
            request: AuthorizationRequest,
        ) -> Result<AuthorizationDecision, FlektorError> {
            self.requests
                .lock()
                .expect("authorization request mutex")
                .push(request);
            Ok(self.decision.clone())
        }
    }

    fn context() -> NodeContext {
        let mut context = NodeContext::new();
        context.execution.execution = ExecutionRef::new("execution", "run").expect("execution");
        context.execution.scope = ProductScope::new("org", "project", "test").expect("scope");
        context.execution.principal = Principal {
            subject: "operator".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        };
        context.execution.invocation_id = "invocation".into();
        context
    }

    #[test]
    fn archive_options_are_explicitly_disabled_by_default() {
        // Arrange
        let options = ArchiveOptions::default();

        // Act
        let result = options.validate();

        // Assert
        assert!(!options.enabled);
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn archive_export_lifecycle_quiesces_new_work_and_drains_active_exports() {
        // Arrange
        let lifecycle = ArchiveExportLifecycle::new(1).expect("archive lifecycle");
        let active_export = lifecycle.enter().expect("active export permit");

        // Act
        lifecycle.quiesce();
        let rejected = lifecycle.enter();
        drop(active_export);
        let drained = lifecycle.drain(Duration::from_secs(1)).await;

        // Assert
        assert!(matches!(rejected, Err(ArchiveExportError::ShuttingDown)));
        assert!(drained.is_ok());
    }

    #[test]
    fn archive_options_follow_the_bounded_runtime_configuration() {
        // Arrange
        let config = ArchiveRetentionConfig {
            enabled: true,
            archive_after_s: 3600,
            chunk_bytes: 5 * 1024 * 1024,
            max_bytes: 256 * 1024 * 1024,
            max_concurrent: 8,
            max_concurrent_per_scope: 2,
            exports_per_scope_per_minute: 12,
        };

        // Act
        let options = ArchiveOptions::from(&config);
        let result = options.validate();

        // Assert
        assert!(result.is_ok());
        assert!(options.enabled);
        assert_eq!(options.archive_after, Some(TimeDuration::from_secs(3600)));
        assert_eq!(options.chunk_bytes, 5 * 1024 * 1024);
        assert_eq!(options.max_archive_bytes, 256 * 1024 * 1024);
        assert_eq!(options.max_concurrent_exports, 8);
        assert_eq!(options.max_concurrent_exports_per_scope, 2);
        assert_eq!(options.max_exports_per_scope_per_minute, 12);
    }

    #[test]
    fn archive_options_reject_unbounded_per_scope_concurrency() {
        // Arrange
        let options = ArchiveOptions {
            max_concurrent_exports_per_scope: 65,
            ..ArchiveOptions::default()
        };

        // Act
        let result = options.validate();

        // Assert
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn archive_export_authorization_uses_scoped_workflow_read_permission() {
        // Arrange
        let requests = Arc::new(Mutex::new(Vec::new()));
        let provider = AuthorizationRecorder {
            decision: AuthorizationDecision::Allow {
                decision_id: "decision".into(),
                policy_revision: "revision".into(),
                granting_permission: AuthorizationPermission::WorkflowRead,
            },
            requests: Arc::clone(&requests),
        };
        let authorizer = ArchiveExportAuthorizer::new(Arc::new(provider));
        let context = context();
        let execution = context.execution.execution.clone();

        // Act
        let result = authorizer.authorize(&context, &execution).await;

        // Assert
        assert!(result.is_ok());
        let request = requests.lock().expect("authorization request mutex")[0].clone();
        assert_eq!(request.principal, context.execution.principal);
        assert_eq!(request.scope, context.execution.scope);
        assert_eq!(request.permission, AuthorizationPermission::WorkflowRead);
        assert_eq!(request.resource.kind, "execution");
        assert_eq!(request.resource.id, "execution");
        assert_eq!(request.correlation_id, "invocation");
    }

    #[tokio::test]
    async fn archive_export_authorization_rejects_a_denied_scope() {
        // Arrange
        let provider = AuthorizationRecorder {
            decision: AuthorizationDecision::Deny {
                decision_id: "decision".into(),
                reason: AuthorizationDenyReason::PermissionDenied,
            },
            requests: Arc::new(Mutex::new(Vec::new())),
        };
        let authorizer = ArchiveExportAuthorizer::new(Arc::new(provider));
        let context = context();
        let execution = context.execution.execution.clone();

        // Act
        let result = authorizer.authorize(&context, &execution).await;

        // Assert
        assert!(matches!(
            result,
            Err(ArchiveExportError::AuthorizationDenied)
        ));
    }
}

#[derive(Debug, Error)]
pub enum ArchiveExportError {
    #[error("archive export is disabled")]
    Disabled,
    #[error("archive export configuration is invalid")]
    InvalidConfiguration,
    #[error("archive export context does not match the requested execution")]
    InvalidContext,
    #[error("archive retention delay has not elapsed")]
    RetentionDelay,
    #[error("archive request is blocked")]
    Blocked(ArchiveBlockReason),
    #[error("archive export quota is exhausted; retry later")]
    RetryableQuota,
    #[error("scope retention policy changed during archive export; retry later")]
    RetryablePolicy,
    #[error("another archive export holds the lease; retry later")]
    RetryableLease,
    #[error("archive contents are invalid or exceed configured limits")]
    InvalidArchive,
    #[error("archive export is not authorized")]
    AuthorizationDenied,
    #[error("archive exporter is draining")]
    ShuttingDown,
    #[error("archive authorization is unavailable")]
    AuthorizationUnavailable,
    #[error("archive scope was not found")]
    ScopeNotFound,
    #[error("archive dependency operation failed")]
    Dependency,
}

impl From<CoreError> for ArchiveExportError {
    fn from(_error: CoreError) -> Self {
        Self::Dependency
    }
}

impl From<ArchiveStoreError> for ArchiveExportError {
    fn from(error: ArchiveStoreError) -> Self {
        match error {
            ArchiveStoreError::Blocked(reason) => Self::Blocked(reason),
            ArchiveStoreError::QuotaExceeded => Self::RetryableQuota,
            ArchiveStoreError::LeaseBusy => Self::RetryableLease,
            ArchiveStoreError::StalePolicy => Self::RetryablePolicy,
            _ => Self::Dependency,
        }
    }
}

pub(crate) struct ArchiveExportAuthorizer {
    authorization: Arc<dyn AuthorizationPort>,
}

impl ArchiveExportAuthorizer {
    pub(crate) fn new(authorization: Arc<dyn AuthorizationPort>) -> Self {
        Self { authorization }
    }

    pub(crate) async fn authorize(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<(), ArchiveExportError> {
        self.authorize_with(context, execution, AuthorizationPermission::WorkflowRead)
            .await
    }

    pub(crate) async fn authorize_with(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        permission: AuthorizationPermission,
    ) -> Result<(), ArchiveExportError> {
        self.authorize_resource(
            context,
            AuthorizationResource::new("execution", execution.execution_id.to_string())
                .map_err(|_| ArchiveExportError::AuthorizationUnavailable)?,
            permission,
            &execution.execution_id,
        )
        .await
    }

    pub(crate) async fn authorize_scope(
        &self,
        context: &NodeContext,
        permission: AuthorizationPermission,
    ) -> Result<(), ArchiveExportError> {
        let scope_id = format!(
            "scope_{}",
            hex::encode(Sha256::digest(context.execution.scope.canonical_key()))
        );
        self.authorize_resource(
            context,
            AuthorizationResource::new("archive_scope", scope_id.clone())
                .map_err(|_| ArchiveExportError::AuthorizationUnavailable)?,
            permission,
            &scope_id,
        )
        .await
    }

    async fn authorize_resource(
        &self,
        context: &NodeContext,
        resource: AuthorizationResource,
        permission: AuthorizationPermission,
        fallback_correlation_id: &str,
    ) -> Result<(), ArchiveExportError> {
        let correlation_id = if context.execution.invocation_id.trim().is_empty() {
            fallback_correlation_id.to_owned()
        } else {
            context.execution.invocation_id.clone()
        };
        let request = AuthorizationRequest {
            principal: context.execution.principal.clone(),
            scope: context.execution.scope.clone(),
            permission,
            resource,
            correlation_id,
        };
        request
            .validate()
            .map_err(|_| ArchiveExportError::AuthorizationUnavailable)?;
        let decision = self
            .authorization
            .authorize(request)
            .await
            .map_err(|_| ArchiveExportError::AuthorizationUnavailable)?;
        decision
            .validate_for(permission)
            .map_err(|_| ArchiveExportError::AuthorizationUnavailable)?;
        match decision {
            AuthorizationDecision::Allow { .. } => Ok(()),
            AuthorizationDecision::Deny { reason, .. } => match reason {
                AuthorizationDenyReason::PermissionDenied => {
                    Err(ArchiveExportError::AuthorizationDenied)
                }
                AuthorizationDenyReason::ScopeNotFound => Err(ArchiveExportError::ScopeNotFound),
                AuthorizationDenyReason::Unavailable | AuthorizationDenyReason::InvalidRequest => {
                    Err(ArchiveExportError::AuthorizationUnavailable)
                }
            },
        }
    }
}

pub struct ArchiveExporter {
    execution_store: Arc<dyn ExecutionStore>,
    archive_store: Arc<dyn ArchiveStorePort>,
    artifacts: Arc<dyn ArtifactStorePort>,
    event_redactor: Arc<dyn ArchiveEventRedactor>,
    authorizer: ArchiveExportAuthorizer,
    host_retention: RetentionPolicy,
    options: ArchiveOptions,
    artifact_part_bytes: usize,
    lifecycle: ArchiveExportLifecycle,
}

/// Infrastructure and policy ports required to export archived executions.
pub struct ArchiveExporterDependencies {
    pub execution_store: Arc<dyn ExecutionStore>,
    pub archive_store: Arc<dyn ArchiveStorePort>,
    pub artifacts: Arc<dyn ArtifactStorePort>,
    pub authorization: Arc<dyn AuthorizationPort>,
    pub event_redactor: Arc<dyn ArchiveEventRedactor>,
}

struct ArchiveExportLifecycle {
    slots: Arc<Semaphore>,
    accepting: AtomicBool,
    slot_count: u32,
}

impl ArchiveExportLifecycle {
    fn new(slot_count: usize) -> Result<Self, ArchiveExportError> {
        let slot_count_u32 =
            u32::try_from(slot_count).map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        if slot_count_u32 == 0 {
            return Err(ArchiveExportError::InvalidConfiguration);
        }
        Ok(Self {
            slots: Arc::new(Semaphore::new(slot_count)),
            accepting: AtomicBool::new(true),
            slot_count: slot_count_u32,
        })
    }

    fn enter(&self) -> Result<SyncOwnedSemaphorePermit, ArchiveExportError> {
        if !self.accepting.load(Ordering::Acquire) {
            return Err(ArchiveExportError::ShuttingDown);
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ArchiveExportError::RetryableQuota)?;
        if !self.accepting.load(Ordering::Acquire) {
            return Err(ArchiveExportError::ShuttingDown);
        }
        Ok(permit)
    }

    fn start(&self) {
        self.accepting.store(true, Ordering::Release);
    }

    fn quiesce(&self) {
        self.accepting.store(false, Ordering::Release);
    }

    async fn drain(&self, deadline: Duration) -> Result<(), CoreError> {
        let _drained = TimeTimeout(
            deadline,
            self.slots.clone().acquire_many_owned(self.slot_count),
        )
        .await
        .map_err(|_| CoreError::Message {
            message: "archive exporter did not drain before its deadline".into(),
        })?
        .map_err(|_| CoreError::Message {
            message: "archive exporter is unavailable".into(),
        })?;
        Ok(())
    }
}

#[async_trait]
impl ResourceLifecycle for ArchiveExporter {
    fn start(&self) -> Result<(), CoreError> {
        self.lifecycle.start();
        Ok(())
    }

    fn name(&self) -> &str {
        "archive-exporter"
    }

    fn quiesce(&self) {
        self.lifecycle.quiesce();
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.lifecycle.quiesce();
        self.lifecycle.drain(deadline).await
    }
}

struct ObjectUpload {
    reference: ArtifactRef,
    digest: String,
    byte_size: u64,
}

impl ArchiveExporter {
    pub fn new(
        dependencies: ArchiveExporterDependencies,
        host_retention: RetentionPolicy,
        options: ArchiveOptions,
        artifact_part_bytes: usize,
    ) -> Result<Self, ArchiveExportError> {
        options.validate()?;
        let ArchiveExporterDependencies {
            execution_store,
            archive_store,
            artifacts,
            authorization,
            event_redactor,
        } = dependencies;
        if artifact_part_bytes == 0
            || artifact_part_bytes > ARCHIVE_OBJECT_MAX_BYTES as usize
            || event_redactor.version() != ARCHIVE_PAYLOAD_REDACTION_VERSION
        {
            return Err(ArchiveExportError::InvalidConfiguration);
        }
        let host_retention = host_retention
            .normalize()
            .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        Ok(Self {
            execution_store,
            archive_store,
            artifacts,
            event_redactor,
            authorizer: ArchiveExportAuthorizer::new(authorization),
            host_retention,
            lifecycle: ArchiveExportLifecycle::new(options.max_concurrent_exports)?,
            options,
            artifact_part_bytes,
        })
    }

    pub async fn export(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecution, ArchiveExportError> {
        if !self.options.enabled {
            return Err(ArchiveExportError::Disabled);
        }
        let _permit = self.lifecycle.enter()?;
        let scope = &context.execution.scope;
        if context.execution.execution != *execution
            || scope.validate().is_err()
            || execution.validate().is_err()
        {
            return Err(ArchiveExportError::InvalidContext);
        }
        self.authorizer.authorize(context, execution).await?;
        let now = context.now();
        let view = self.execution_store.load(context, execution).await?.ok_or(
            ArchiveExportError::Blocked(ArchiveBlockReason::ExecutionNotFound),
        )?;
        let (policy, policy_revision) = self.resolve_policy(scope, &view, now).await?;
        let owner_id = Uuid::new_v4().to_string();
        let claim = self
            .archive_store
            .claim_archive(ArchiveClaimRequest {
                scope,
                execution,
                owner_id: &owner_id,
                lease_duration: self.options.lease_duration,
                max_concurrent_per_scope: self.options.max_concurrent_exports_per_scope,
                max_exports_per_minute: self.options.max_exports_per_scope_per_minute,
                expected_policy_revision: policy_revision,
                now,
            })
            .await?;
        #[cfg(feature = "metrics")]
        let is_new_export = matches!(&claim, ArchiveClaim::Lease(_));
        let result = match claim {
            ArchiveClaim::Archived(archived) => Ok(*archived),
            ArchiveClaim::Lease(lease) => self.export_lease(context, &view, &lease, &policy).await,
        };
        match &result {
            #[cfg(feature = "metrics")]
            Ok(archived) => {
                counter!(names::ARCHIVE_EXPORTS_TOTAL, "outcome" => "completed").increment(1);
                if is_new_export {
                    counter!(names::ARCHIVE_BYTES_TOTAL).increment(
                        archived
                            .manifest
                            .objects
                            .iter()
                            .map(|object| object.bytes)
                            .sum::<u64>()
                            .saturating_add(archived.manifest_artifact.byte_size),
                    );
                }
            }
            #[cfg(not(feature = "metrics"))]
            Ok(_) => {}
            #[cfg(feature = "metrics")]
            Err(ArchiveExportError::Blocked(_)) => {
                counter!(names::ARCHIVE_EXPORTS_TOTAL, "outcome" => "blocked").increment(1);
                counter!(names::ARCHIVE_FAILURES_TOTAL).increment(1);
            }
            #[cfg(not(feature = "metrics"))]
            Err(_) => {}
            #[cfg(feature = "metrics")]
            Err(_) => {
                counter!(names::ARCHIVE_EXPORTS_TOTAL, "outcome" => "failed").increment(1);
                counter!(names::ARCHIVE_FAILURES_TOTAL).increment(1);
            }
        }
        result
    }

    async fn resolve_policy(
        &self,
        scope: &ProductScope,
        view: &ExecutionView,
        now: DateTime<Utc>,
    ) -> Result<(ScopeRetentionPolicy, u64), ArchiveExportError> {
        if !view.status.is_terminal() {
            return Err(ArchiveExportError::Blocked(
                ArchiveBlockReason::ExecutionNotTerminal,
            ));
        }
        let state = self.archive_store.scope_policy(scope).await?;
        let policy_revision = state.as_ref().map_or(0, |record| record.revision);
        let policy = state
            .map_or_else(
                || ScopeRetentionPolicy {
                    scope: scope.clone(),
                    base: self.host_retention.clone(),
                    archive_after: self.options.archive_after,
                    archive_keep: None,
                    receipts: None,
                    index: None,
                    artifacts: None,
                },
                |record| record.policy,
            )
            .normalize()
            .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        let finished_at = view.finished_at.ok_or(ArchiveExportError::InvalidArchive)?;
        if let Some(archive_after) = policy.archive_after.or(self.options.archive_after) {
            let delay = ChronoDuration::from_std(archive_after)
                .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
            if finished_at
                .checked_add_signed(delay)
                .is_none_or(|eligible_at| eligible_at > now)
            {
                return Err(ArchiveExportError::RetentionDelay);
            }
        }
        Ok((policy, policy_revision))
    }

    async fn export_lease(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
        lease: &ArchiveLease,
        policy: &ScopeRetentionPolicy,
    ) -> Result<ArchivedExecution, ArchiveExportError> {
        let mut pinned = Vec::new();
        let result = self
            .export_lease_inner(context, view, lease, policy, &mut pinned)
            .await;
        if result.is_err() {
            let owner = ArtifactOwner::new("archive", lease.archive_id.clone())?;
            for reference in pinned {
                let _ = self
                    .artifacts
                    .release(context, &reference, owner.clone())
                    .await;
            }
            let _ = self
                .archive_store
                .release_archive_lease(lease, context.now())
                .await;
        }
        result
    }

    async fn export_lease_inner(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
        lease: &ArchiveLease,
        policy: &ScopeRetentionPolicy,
        pinned: &mut Vec<ArtifactRef>,
    ) -> Result<ArchivedExecution, ArchiveExportError> {
        let artifact_scope = Self::artifact_scope(&lease.scope)?;
        let owner = ArtifactOwner::new("archive", lease.archive_id.clone())?;
        let expires_at = Self::archive_expiry(lease, policy)?;
        let mut objects = Vec::new();
        let mut buffer = Vec::with_capacity(self.options.chunk_bytes);
        let mut buffer_start = None;
        let mut buffer_end = None;
        let mut total_bytes = 0u64;
        let mut cursor = None;
        let mut expected_sequence = lease.first_sequence;
        loop {
            if context.cancellation.is_cancelled() {
                return Err(ArchiveExportError::Dependency);
            }
            let page = self
                .execution_store
                .replay_events_page(context, &lease.execution, cursor, ARCHIVE_PAGE_SIZE)
                .await?;
            if page.available_from != Some(lease.first_sequence) {
                return Err(ArchiveExportError::Blocked(
                    ArchiveBlockReason::IncompleteJournal,
                ));
            }
            if page.events.is_empty() {
                break;
            }
            for event in page.events {
                if event.sequence != expected_sequence {
                    return Err(ArchiveExportError::Blocked(
                        ArchiveBlockReason::IncompleteJournal,
                    ));
                }
                let redacted_event = self
                    .event_redactor
                    .redact(&event)
                    .map_err(|_| ArchiveExportError::InvalidArchive)?;
                let mut bytes = serde_json::to_vec(&redacted_event)
                    .map_err(|_| ArchiveExportError::InvalidArchive)?;
                bytes.push(b'\n');
                if bytes.len() > self.options.chunk_bytes {
                    return Err(ArchiveExportError::InvalidArchive);
                }
                if buffer.len().saturating_add(bytes.len()) > self.options.chunk_bytes {
                    let sequence = buffer_end.ok_or(ArchiveExportError::InvalidArchive)?;
                    let upload = self
                        .upload_object(
                            context,
                            &artifact_scope,
                            &lease.archive_id,
                            u32::try_from(objects.len())
                                .map_err(|_| ArchiveExportError::InvalidArchive)?,
                            MemTake(&mut buffer),
                            expires_at.as_deref(),
                        )
                        .await?;
                    total_bytes = total_bytes
                        .checked_add(upload.byte_size)
                        .filter(|total| *total <= self.options.max_archive_bytes)
                        .ok_or(ArchiveExportError::InvalidArchive)?;
                    self.artifacts
                        .pin(context, &upload.reference, owner.clone())
                        .await?;
                    pinned.push(upload.reference.clone());
                    objects.push(ArchiveObject {
                        ordinal: u32::try_from(objects.len())
                            .map_err(|_| ArchiveExportError::InvalidArchive)?,
                        artifact: upload.reference,
                        bytes: upload.byte_size,
                        sha256: upload.digest,
                        first_sequence: buffer_start
                            .take()
                            .ok_or(ArchiveExportError::InvalidArchive)?,
                        last_sequence: sequence,
                    });
                }
                if buffer_start.is_none() {
                    buffer_start = Some(event.sequence);
                }
                buffer_end = Some(event.sequence);
                buffer.extend_from_slice(&bytes);
                expected_sequence = expected_sequence
                    .checked_add(1)
                    .ok_or(ArchiveExportError::InvalidArchive)?;
                if objects.len() >= MAX_ARCHIVE_OBJECTS {
                    return Err(ArchiveExportError::InvalidArchive);
                }
            }
            cursor = page.next_sequence;
            if expected_sequence > lease.last_sequence {
                break;
            }
        }
        if expected_sequence != lease.last_sequence.saturating_add(1) {
            return Err(ArchiveExportError::Blocked(
                ArchiveBlockReason::IncompleteJournal,
            ));
        }
        if !buffer.is_empty() {
            let upload = self
                .upload_object(
                    context,
                    &artifact_scope,
                    &lease.archive_id,
                    u32::try_from(objects.len()).map_err(|_| ArchiveExportError::InvalidArchive)?,
                    buffer,
                    expires_at.as_deref(),
                )
                .await?;
            total_bytes = total_bytes
                .checked_add(upload.byte_size)
                .filter(|total| *total <= self.options.max_archive_bytes)
                .ok_or(ArchiveExportError::InvalidArchive)?;
            self.artifacts
                .pin(context, &upload.reference, owner.clone())
                .await?;
            pinned.push(upload.reference.clone());
            objects.push(ArchiveObject {
                ordinal: u32::try_from(objects.len())
                    .map_err(|_| ArchiveExportError::InvalidArchive)?,
                artifact: upload.reference,
                bytes: upload.byte_size,
                sha256: upload.digest,
                first_sequence: buffer_start.ok_or(ArchiveExportError::InvalidArchive)?,
                last_sequence: buffer_end.ok_or(ArchiveExportError::InvalidArchive)?,
            });
        }
        let mut manifest =
            Self::archive_manifest(view, lease, objects, self.event_redactor.version())?;
        manifest
            .seal()
            .map_err(|_| ArchiveExportError::InvalidArchive)?;
        let manifest_bytes =
            serde_json::to_vec(&manifest).map_err(|_| ArchiveExportError::InvalidArchive)?;
        let manifest_byte_size =
            u64::try_from(manifest_bytes.len()).map_err(|_| ArchiveExportError::InvalidArchive)?;
        if total_bytes
            .checked_add(manifest_byte_size)
            .is_none_or(|total| total > self.options.max_archive_bytes)
        {
            return Err(ArchiveExportError::InvalidArchive);
        }
        let manifest_object = self
            .upload_object(
                context,
                &artifact_scope,
                &lease.archive_id,
                u32::MAX,
                manifest_bytes,
                expires_at.as_deref(),
            )
            .await?;
        self.artifacts
            .pin(context, &manifest_object.reference, owner)
            .await?;
        pinned.push(manifest_object.reference.clone());
        if manifest_object.byte_size != manifest_byte_size {
            return Err(ArchiveExportError::InvalidArchive);
        }
        let result = self
            .archive_store
            .record_archive(
                lease,
                manifest,
                manifest_object.reference,
                policy.archive_keep,
                context.now(),
            )
            .await?;
        Ok(result)
    }

    async fn upload_object(
        &self,
        context: &NodeContext,
        scope: &ArtifactScope,
        archive_id: &str,
        ordinal: u32,
        bytes: Vec<u8>,
        expires_at: Option<&str>,
    ) -> Result<ObjectUpload, ArchiveExportError> {
        if bytes.is_empty() || bytes.len() as u64 > ARCHIVE_OBJECT_MAX_BYTES {
            return Err(ArchiveExportError::InvalidArchive);
        }
        let byte_size =
            u64::try_from(bytes.len()).map_err(|_| ArchiveExportError::InvalidArchive)?;
        let digest = ArtifactScope::content_hash(&bytes);
        let schema_fingerprint = if ordinal == u32::MAX {
            ArtifactScope::content_hash(ARCHIVE_MANIFEST_SCHEMA)
        } else {
            ArtifactScope::content_hash(ARCHIVE_CHUNK_SCHEMA)
        };
        let producer = ArtifactProducer {
            workflow_id: context.execution.workflow_id.clone(),
            version: context.execution.version.clone(),
            execution_id: context.execution.execution.execution_id.to_string(),
            node_id: "archive".into(),
            attempt: 0,
        };
        let retention = ArtifactRetention {
            class: "archive".into(),
            expires_at: expires_at.map(str::to_owned),
        };
        let idempotency_key = if ordinal == u32::MAX {
            format!("{archive_id}:manifest")
        } else {
            format!("{archive_id}:chunk:{ordinal}")
        };
        let part_count = bytes.len().div_ceil(self.artifact_part_bytes);
        if part_count > ARTIFACT_MAX_PARTS {
            return Err(ArchiveExportError::InvalidArchive);
        }
        let metadata = ArtifactWriteMetadata {
            scope: scope.clone(),
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: schema_fingerprint.clone(),
            producer,
            retention,
            idempotency_key,
            max_bytes: byte_size,
            max_parts: u32::try_from(part_count).map_err(|_| ArchiveExportError::InvalidArchive)?,
        };
        let handle = self.artifacts.begin_write(context, metadata).await?;
        let mut partitions = Vec::with_capacity(part_count);
        for part in bytes.chunks(self.artifact_part_bytes) {
            let artifact_part = match self
                .artifacts
                .write_part(context, &handle, part.to_vec())
                .await
            {
                Ok(part) => part,
                Err(error) => {
                    let _ = self.artifacts.cancel_write(context, &handle).await;
                    return Err(error.into());
                }
            };
            partitions.push(ArtifactPartition {
                digest: artifact_part.digest,
                byte_size: artifact_part.byte_size,
                format: SNAPSHOT_JSON_FORMAT.into(),
                statistics: BTreeMap::new(),
            });
        }
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint,
            partitions,
        };
        let reference = self
            .artifacts
            .finish_write(context, &handle, manifest)
            .await?;
        self.artifacts
            .verify_content_digest(context, &reference, &digest)
            .await?;
        Ok(ObjectUpload {
            reference,
            digest,
            byte_size,
        })
    }

    fn archive_manifest(
        view: &ExecutionView,
        lease: &ArchiveLease,
        objects: Vec<ArchiveObject>,
        redaction_version: u16,
    ) -> Result<ArchiveManifest, ArchiveExportError> {
        let definition_digest = if view.definition_hash.starts_with("sha256:") {
            view.definition_hash.clone()
        } else if view.definition_hash.len() == 64
            && view
                .definition_hash
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            DefinitionHash::new(format!("sha256:{}", view.definition_hash))
                .map_err(|_| ArchiveExportError::InvalidArchive)?
        } else {
            return Err(ArchiveExportError::InvalidArchive);
        };
        if objects.is_empty() || objects.len() > MAX_ARCHIVE_OBJECTS {
            return Err(ArchiveExportError::InvalidArchive);
        }
        let manifest = ArchiveManifest {
            format: ARCHIVE_MANIFEST_FORMAT.into(),
            version: ARCHIVE_MANIFEST_VERSION,
            archive_id: lease.archive_id.clone(),
            scope: lease.scope.clone(),
            execution: lease.execution.clone(),
            terminal_status: view.status,
            definition_id: view.metadata.workflow_id.clone(),
            definition_version: view.metadata.version.clone(),
            definition_digest: definition_digest.to_string(),
            redaction_version: Some(redaction_version),
            journal_start: lease.first_sequence,
            journal_end: lease.last_sequence,
            schema_version: view.schema_version,
            engine_version: Version::parse(env!("CARGO_PKG_VERSION"))
                .map_err(|_| ArchiveExportError::InvalidConfiguration)?,
            engine_semantics: view.engine_semantics,
            created_at: lease.created_at,
            objects,
            checksum: String::new(),
        };
        Ok(manifest)
    }

    pub(crate) fn artifact_scope(
        scope: &ProductScope,
    ) -> Result<ArtifactScope, ArchiveExportError> {
        let encoded = serde_json::to_vec(scope).map_err(|_| ArchiveExportError::InvalidArchive)?;
        let digest = Sha256::digest(encoded);
        ArtifactScope::new(format!("scope_{}", hex::encode(digest)), "archives-v1")
            .map_err(Into::into)
    }

    fn archive_expiry(
        lease: &ArchiveLease,
        policy: &ScopeRetentionPolicy,
    ) -> Result<Option<String>, ArchiveExportError> {
        let Some(archive_keep) = policy.archive_keep else {
            return Ok(None);
        };
        let delta = ChronoDuration::from_std(archive_keep)
            .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        lease
            .created_at
            .checked_add_signed(delta)
            .map(|expiry| Some(expiry.to_rfc3339_opts(SecondsFormat::Millis, true)))
            .ok_or(ArchiveExportError::InvalidConfiguration)
    }
}

#[derive(Debug, Error)]
pub enum ArchivePurgeError {
    #[error("archive purge request is invalid")]
    InvalidRequest,
    #[error("archive history was not found")]
    NotFound,
    #[error("archive manifest version is incompatible")]
    Incompatible,
    #[error("archive contents failed integrity verification")]
    Corrupt,
    #[error("archive purge is blocked")]
    Blocked(Vec<PurgeBlocker>),
    #[error("archive command conflicts with a previous request")]
    CommandConflict,
    #[error("archive operation is not authorized")]
    AuthorizationDenied,
    #[error("archive authorization is unavailable")]
    AuthorizationUnavailable,
    #[error("archive audit is unavailable")]
    AuditUnavailable,
    #[error("archive storage or artifact operation failed")]
    Dependency,
}

impl From<ArchiveStoreError> for ArchivePurgeError {
    fn from(error: ArchiveStoreError) -> Self {
        match error {
            ArchiveStoreError::NotFound => Self::NotFound,
            ArchiveStoreError::CommandConflict | ArchiveStoreError::RevisionConflict => {
                Self::CommandConflict
            }
            ArchiveStoreError::InvalidRequest | ArchiveStoreError::VerificationExpired => {
                Self::InvalidRequest
            }
            _ => Self::Dependency,
        }
    }
}

impl From<ArchiveExportError> for ArchivePurgeError {
    fn from(error: ArchiveExportError) -> Self {
        match error {
            ArchiveExportError::AuthorizationDenied => Self::AuthorizationDenied,
            ArchiveExportError::ScopeNotFound => Self::NotFound,
            ArchiveExportError::AuthorizationUnavailable => Self::AuthorizationUnavailable,
            _ => Self::Dependency,
        }
    }
}

pub struct PurgeGuard {
    archives: Arc<dyn ArchiveStorePort>,
}

impl PurgeGuard {
    #[must_use]
    pub fn new(archives: Arc<dyn ArchiveStorePort>) -> Self {
        Self { archives }
    }

    pub async fn check(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<PurgeBlocker>, ArchivePurgeError> {
        if context.execution.execution != *execution || execution.validate().is_err() {
            return Err(ArchivePurgeError::InvalidRequest);
        }
        self.archives
            .purge_blockers(&context.execution.scope, execution, context.now())
            .await
            .map_err(Into::into)
    }
}

pub struct ArchivePurger {
    archives: Arc<dyn ArchiveStorePort>,
    artifacts: Arc<dyn ArtifactStorePort>,
    guard: PurgeGuard,
    authorizer: ArchiveExportAuthorizer,
    audit: ArchiveOperationAudit,
    verification_window: Duration,
}

impl ArchivePurger {
    pub fn new(
        archives: Arc<dyn ArchiveStorePort>,
        artifacts: Arc<dyn ArtifactStorePort>,
        authorization: Arc<dyn AuthorizationPort>,
        audit: Arc<dyn AuditStorePort>,
        verification_window: Duration,
    ) -> Result<Self, ArchivePurgeError> {
        if verification_window.is_zero()
            || verification_window > Duration::from_secs(365 * 24 * 60 * 60)
        {
            return Err(ArchivePurgeError::InvalidRequest);
        }
        Ok(Self {
            guard: PurgeGuard::new(Arc::clone(&archives)),
            authorizer: ArchiveExportAuthorizer::new(authorization),
            archives,
            artifacts,
            verification_window,
            audit: ArchiveOperationAudit::new(audit)?,
        })
    }

    pub async fn purge(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: String,
    ) -> Result<ArchivePurgeReceipt, ArchivePurgeError> {
        if context.execution.execution != *execution
            || command_id.trim().is_empty()
            || command_id.len() > 256
        {
            return Err(ArchivePurgeError::InvalidRequest);
        }
        self.authorizer
            .authorize_with(context, execution, AuthorizationPermission::WorkflowControl)
            .await
            .map_err(ArchivePurgeError::from)?;
        let archived = self
            .archives
            .archived_execution(&context.execution.scope, execution)
            .await?
            .ok_or(ArchivePurgeError::NotFound)?;
        self.verify_archive(context, &archived).await?;
        let verified_at = context.now();
        let result = self
            .archives
            .purge_archived(ArchivePurgeRequest {
                scope: context.execution.scope.clone(),
                execution: execution.clone(),
                command_id: command_id.clone(),
                manifest_digest: archived.manifest_digest,
                verified_at,
                verified_within: self.verification_window,
                now: context.now(),
            })
            .await?;
        match result {
            Ok(receipt) => {
                self.audit
                    .record(
                        context,
                        &command_id,
                        "purge",
                        "applied",
                        Some(execution),
                        receipt.purged_at,
                    )
                    .await?;
                #[cfg(feature = "metrics")]
                counter!(names::ARCHIVE_PURGES_TOTAL, "outcome" => "completed").increment(1);
                Ok(receipt)
            }
            Err(blockers) => {
                self.audit
                    .record(
                        context,
                        &command_id,
                        "purge",
                        "blocked",
                        Some(execution),
                        context.now(),
                    )
                    .await?;
                #[cfg(feature = "metrics")]
                {
                    counter!(names::ARCHIVE_PURGES_TOTAL, "outcome" => "blocked").increment(1);
                    for blocker in &blockers {
                        let label = match blocker {
                            PurgeBlocker::OutboxUnconfirmed => "outbox_unconfirmed",
                            PurgeBlocker::ActivationRequired => "activation_required",
                            PurgeBlocker::ReceiptRequired => "receipt_required",
                            PurgeBlocker::LiveReference => "live_reference",
                            PurgeBlocker::ReplayPending => "replay_pending",
                            PurgeBlocker::ReadInProgress => "read_in_progress",
                            PurgeBlocker::Hold => "hold",
                        };
                        counter!(names::ARCHIVE_PURGE_BLOCKERS_TOTAL, "blocker" => label)
                            .increment(1);
                    }
                }
                Err(ArchivePurgeError::Blocked(blockers))
            }
        }
    }

    pub async fn blockers(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<PurgeBlocker>, ArchivePurgeError> {
        self.authorizer
            .authorize_with(context, execution, AuthorizationPermission::WorkflowControl)
            .await
            .map_err(ArchivePurgeError::from)?;
        self.guard.check(context, execution).await
    }

    async fn verify_archive(
        &self,
        context: &NodeContext,
        archived: &ArchivedExecution,
    ) -> Result<(), ArchivePurgeError> {
        if archived.manifest.version != ARCHIVE_MANIFEST_VERSION
            || archived.manifest.redaction_version != Some(ARCHIVE_PAYLOAD_REDACTION_VERSION)
            || archived.manifest.engine_semantics != ENGINE_SEMANTICS_VERSION
        {
            return Err(ArchivePurgeError::Incompatible);
        }
        if archived.manifest.validate().is_err()
            || archived.manifest.checksum != archived.manifest_digest
            || archived.manifest.scope != context.execution.scope
            || archived.manifest.execution != context.execution.execution
        {
            return Err(ArchivePurgeError::Corrupt);
        }
        let artifact_scope = ArchiveExporter::artifact_scope(&context.execution.scope)
            .map_err(|_| ArchivePurgeError::InvalidRequest)?;
        if archived.manifest_artifact.scope != artifact_scope
            || archived
                .manifest
                .objects
                .iter()
                .any(|object| object.artifact.scope != artifact_scope)
        {
            return Err(ArchivePurgeError::Corrupt);
        }
        let manifest_bytes =
            serde_json::to_vec(&archived.manifest).map_err(|_| ArchivePurgeError::Corrupt)?;
        let manifest_object_digest = ArtifactScope::content_hash(&manifest_bytes);
        self.artifacts
            .verify_content_digest(
                context,
                &archived.manifest_artifact,
                &manifest_object_digest,
            )
            .await
            .map_err(|_| ArchivePurgeError::Corrupt)?;
        for object in &archived.manifest.objects {
            self.artifacts
                .verify_content_digest(context, &object.artifact, &object.sha256)
                .await
                .map_err(|_| ArchivePurgeError::Corrupt)?;
        }
        Ok(())
    }
}

pub struct ArchiveHoldManager {
    archives: Arc<dyn ArchiveStorePort>,
    authorizer: ArchiveExportAuthorizer,
    audit: ArchiveOperationAudit,
}

impl ArchiveHoldManager {
    pub fn new(
        archives: Arc<dyn ArchiveStorePort>,
        authorization: Arc<dyn AuthorizationPort>,
        audit: Arc<dyn AuditStorePort>,
    ) -> Result<Self, ArchivePurgeError> {
        Ok(Self {
            archives,
            authorizer: ArchiveExportAuthorizer::new(authorization),
            audit: ArchiveOperationAudit::new(audit)?,
        })
    }

    pub async fn set_hold(
        &self,
        context: &NodeContext,
        execution: Option<ExecutionRef>,
        command_id: String,
        held: bool,
        reason: String,
    ) -> Result<ArchiveHoldReceipt, ArchivePurgeError> {
        if command_id.trim().is_empty()
            || command_id.len() > 256
            || reason.len() > 512
            || (held && reason.trim().is_empty())
            || execution
                .as_ref()
                .is_some_and(|value| value.validate().is_err())
        {
            return Err(ArchivePurgeError::InvalidRequest);
        }
        let authorization_execution = execution.as_ref().unwrap_or(&context.execution.execution);
        self.authorizer
            .authorize_with(
                context,
                authorization_execution,
                AuthorizationPermission::RetentionHold,
            )
            .await
            .map_err(ArchivePurgeError::from)?;
        let receipt = self
            .archives
            .set_retention_hold(ArchiveHoldRequest {
                scope: context.execution.scope.clone(),
                execution: execution.clone(),
                command_id: command_id.clone(),
                held,
                reason,
                now: context.now(),
            })
            .await?;
        self.audit
            .record(
                context,
                &command_id,
                "hold",
                if held { "held" } else { "released" },
                execution.as_ref(),
                receipt.recorded_at,
            )
            .await?;
        Ok(receipt)
    }
}

/// Reads and writes the retention policy that a scope applies to its archive exports.
pub struct ArchivePolicyManager {
    archives: Arc<dyn ArchiveStorePort>,
    authorizer: ArchiveExportAuthorizer,
    audit: ArchiveOperationAudit,
}

impl ArchivePolicyManager {
    pub fn new(
        archives: Arc<dyn ArchiveStorePort>,
        authorization: Arc<dyn AuthorizationPort>,
        audit: Arc<dyn AuditStorePort>,
    ) -> Result<Self, ArchivePurgeError> {
        Ok(Self {
            archives,
            authorizer: ArchiveExportAuthorizer::new(authorization),
            audit: ArchiveOperationAudit::new(audit)?,
        })
    }

    /// Returns the policy of the scope of `context`, or `None` when the scope uses the Host one.
    pub async fn policy(
        &self,
        context: &NodeContext,
    ) -> Result<Option<ScopeRetentionPolicyState>, ArchivePurgeError> {
        self.authorizer
            .authorize_scope(context, AuthorizationPermission::WorkflowRead)
            .await
            .map_err(ArchivePurgeError::from)?;
        Ok(self.archives.scope_policy(&context.execution.scope).await?)
    }

    /// Replaces the policy of the scope of `context` when `expected_revision` is the current one.
    pub async fn set_policy(
        &self,
        context: &NodeContext,
        write: ArchivePolicyWrite,
    ) -> Result<ScopeRetentionPolicyReceipt, ArchivePurgeError> {
        if write.policy.scope != context.execution.scope {
            return Err(ArchivePurgeError::InvalidRequest);
        }
        self.authorizer
            .authorize_scope(context, AuthorizationPermission::RetentionHold)
            .await
            .map_err(ArchivePurgeError::from)?;
        let command_id = write.command_id.clone();
        let now = context.now();
        let receipt = self.archives.write_scope_policy(write, now).await?;
        self.audit
            .record(context, &command_id, "policy", "written", None, now)
            .await?;
        Ok(receipt)
    }
}

pub(crate) struct ArchiveOperationAudit {
    store: Arc<dyn AuditStorePort>,
}

impl ArchiveOperationAudit {
    pub(crate) fn new(store: Arc<dyn AuditStorePort>) -> Result<Self, ArchivePurgeError> {
        if store.durability() != AuditDurability::Durable {
            return Err(ArchivePurgeError::AuditUnavailable);
        }
        Ok(Self { store })
    }

    pub(crate) async fn record(
        &self,
        context: &NodeContext,
        command_id: &str,
        operation: &str,
        result: &str,
        execution: Option<&ExecutionRef>,
        occurred_at: DateTime<Utc>,
    ) -> Result<(), ArchivePurgeError> {
        let principal = &context.execution.principal;
        let actor_type = match &principal.kind {
            PrincipalKind::System => "system",
            PrincipalKind::User => "user",
            PrincipalKind::Service => "service",
            PrincipalKind::Delegated => "delegated",
        };
        let event_key = format!(
            "archive:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&(
                    &context.execution.scope,
                    command_id,
                    operation,
                    result,
                    occurred_at,
                ))
                .map_err(|_| ArchivePurgeError::AuditUnavailable)?,
            ))
        );
        let resource_id = format!(
            "archive:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&(&context.execution.scope, execution))
                    .map_err(|_| ArchivePurgeError::AuditUnavailable)?,
            ))
        );
        let execution_ref = execution.map(|execution| AuditExecutionRef {
            execution_id: execution.execution_id.to_string(),
            run_id: execution.run_id.to_string(),
        });
        let occurred_at = occurred_at.to_rfc3339();
        let audit_context = AuditAppendContext {
            tenant_id: context.execution.scope.organization_id.clone(),
            producer_id: "flektor.archive".into(),
            actor: AuditActor {
                r#type: actor_type.into(),
                id: principal.subject.clone(),
            },
        };
        let input = AuditEventInput {
            event_key,
            event_type: format!("archive.{operation}"),
            occurred_at,
            execution_ref,
            node_id: None,
            resource: AuditResource {
                r#type: "archive".into(),
                id: resource_id,
            },
            action: operation.into(),
            result: result.into(),
            attributes: serde_json::json!({
                "commandId": command_id,
            }),
        };
        self.store
            .append(audit_context, input)
            .await
            .map_err(|_| ArchivePurgeError::AuditUnavailable)?;
        Ok(())
    }
}
