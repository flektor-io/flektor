use std::{sync::Arc, time::Duration};

use crate::objects_s3::{MIN_S3_PART_SIZE, S3ArtifactStore};
use crate::storage_postgres_implementation::{
    ArchivedExecution, PostgresArchiveStore, PostgresStorage,
};
use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext},
    state::RetentionPolicy,
};
use flektor_contracts::ports::{
    ArchiveHoldReceipt, ArchivePolicyWrite, ArchivePurgeReceipt, ArchiveStorePort,
    ArtifactStorePort, AuditStorePort, AuthorizationPort, ExecutionStore, PurgeBlocker,
    ResourceLifecycle, ScopeRetentionPolicyReceipt, ScopeRetentionPolicyState,
};
use flektor_core::application::archive::{
    ArchiveExportError, ArchiveExporter, ArchiveExporterDependencies, ArchiveHoldManager,
    ArchiveOptions, ArchivePolicyManager, ArchivePurgeError, ArchivePurger,
};
use flektor_core::application::archive_reader::{
    ArchiveQueryResult, ArchiveReadError, ArchiveReadQuery, ArchiveReader, ArchiveRestoreResult,
    ArchivedExecutionDetail,
};
use flektor_runtime::internal::RuntimeArchiveEventRedactor;

/// S3-backed archive exporter composed at the Host layer.
pub struct S3ArchiveExporter {
    inner: ArchiveExporter,
    purger: ArchivePurger,
    holds: ArchiveHoldManager,
    reader: ArchiveReader,
    policies: ArchivePolicyManager,
    host_retention: RetentionPolicy,
}

impl S3ArchiveExporter {
    /// Creates an exporter that verifies S3 objects before committing archived visibility.
    pub fn new(
        storage: PostgresStorage,
        artifacts: S3ArtifactStore,
        authorization: Arc<dyn AuthorizationPort>,
        audit: Arc<dyn AuditStorePort>,
        host_retention: RetentionPolicy,
        options: ArchiveOptions,
    ) -> Result<Self, ArchiveExportError> {
        options.validate()?;
        if options.enabled && !artifacts.supports_server_side_encryption() {
            return Err(ArchiveExportError::InvalidConfiguration);
        }
        let execution_store: Arc<dyn ExecutionStore> = Arc::new(storage.clone());
        let archive_store: Arc<dyn ArchiveStorePort> = Arc::new(
            PostgresArchiveStore::new(storage)
                .map_err(|_| ArchiveExportError::InvalidConfiguration)?,
        );
        let artifact_store: Arc<dyn ArtifactStorePort> = Arc::new(artifacts);
        let purger = ArchivePurger::new(
            Arc::clone(&archive_store),
            Arc::clone(&artifact_store),
            Arc::clone(&authorization),
            Arc::clone(&audit),
            options.verification_window,
        )
        .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        let reader = ArchiveReader::new(
            Arc::clone(&archive_store),
            Arc::clone(&artifact_store),
            Arc::clone(&authorization),
            Arc::clone(&audit),
        )
        .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        let holds = ArchiveHoldManager::new(
            Arc::clone(&archive_store),
            Arc::clone(&authorization),
            Arc::clone(&audit),
        )
        .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        let policies = ArchivePolicyManager::new(
            Arc::clone(&archive_store),
            Arc::clone(&authorization),
            audit,
        )
        .map_err(|_| ArchiveExportError::InvalidConfiguration)?;
        let inner = ArchiveExporter::new(
            ArchiveExporterDependencies {
                execution_store,
                archive_store: Arc::clone(&archive_store),
                artifacts: Arc::clone(&artifact_store),
                authorization,
                event_redactor: Arc::new(RuntimeArchiveEventRedactor),
            },
            host_retention.clone(),
            options,
            MIN_S3_PART_SIZE,
        )?;
        Ok(Self {
            inner,
            purger,
            holds,
            reader,
            policies,
            host_retention,
        })
    }

    /// Returns the retention windows that apply to the scopes without their own policy.
    pub(crate) fn host_retention(&self) -> &RetentionPolicy {
        &self.host_retention
    }

    /// Returns the retention policy that the scope of `context` wrote.
    pub async fn retention_policy(
        &self,
        context: &NodeContext,
    ) -> Result<Option<ScopeRetentionPolicyState>, ArchivePurgeError> {
        self.policies.policy(context).await
    }

    /// Writes the retention policy of the scope of `context`.
    pub async fn set_retention_policy(
        &self,
        context: &NodeContext,
        write: ArchivePolicyWrite,
    ) -> Result<ScopeRetentionPolicyReceipt, ArchivePurgeError> {
        self.policies.set_policy(context, write).await
    }

    /// Exports one explicitly selected terminal execution.
    pub async fn export(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecution, ArchiveExportError> {
        self.inner.export(context, execution).await
    }

    pub async fn purge(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: String,
    ) -> Result<ArchivePurgeReceipt, ArchivePurgeError> {
        self.purger.purge(context, execution, command_id).await
    }

    pub async fn purge_blockers(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<PurgeBlocker>, ArchivePurgeError> {
        self.purger.blockers(context, execution).await
    }

    pub async fn set_retention_hold(
        &self,
        context: &NodeContext,
        execution: Option<ExecutionRef>,
        command_id: String,
        held: bool,
        reason: String,
    ) -> Result<ArchiveHoldReceipt, ArchivePurgeError> {
        self.holds
            .set_hold(context, execution, command_id, held, reason)
            .await
    }

    pub async fn query_archives(
        &self,
        context: &NodeContext,
        query: ArchiveReadQuery,
    ) -> Result<ArchiveQueryResult, ArchiveReadError> {
        self.reader.query(context, query).await
    }

    pub async fn get_archived_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ArchivedExecutionDetail, ArchiveReadError> {
        self.reader.get(context, execution).await
    }

    pub async fn restore_archived_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        command_id: String,
    ) -> Result<ArchiveRestoreResult, ArchiveReadError> {
        self.reader.restore(context, execution, command_id).await
    }
}

#[async_trait]
impl ResourceLifecycle for S3ArchiveExporter {
    fn start(&self) -> Result<(), CoreError> {
        self.inner.start()
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn quiesce(&self) {
        self.inner.quiesce();
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.inner.shutdown(deadline).await
    }
}
