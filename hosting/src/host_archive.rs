//! The execution archive that a Host composes from its database, its bucket, and its audit.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use flektor_contracts::domain::error::{CoreError, FlektorError};
use flektor_contracts::domain::state::RetentionPolicy;
use flektor_contracts::ports::{
    AuditStorePort, AuthorizationDecision, AuthorizationDenyReason, AuthorizationPort,
    AuthorizationRequest,
};
use flektor_core::application::archive::{ArchiveExportError, ArchiveOptions};

use crate::host::AdapterBundle;
use crate::objects_s3::S3ArtifactStore;
use crate::s3_archive::S3ArchiveExporter;
use crate::storage_postgres_implementation::PostgresStorage;

/// The authorization of the archive operations, which the control service of the Host provides.
///
/// The archive is composed before the control service, which owns the credentials of the callers.
/// Every request is denied until the control service attaches its policy.
#[derive(Default)]
pub(crate) struct ArchiveAuthorization {
    policy: OnceLock<Arc<dyn AuthorizationPort>>,
}

#[async_trait]
impl AuthorizationPort for ArchiveAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        match self.policy.get() {
            Some(policy) => policy.authorize(request).await,
            None => Ok(AuthorizationDecision::Deny {
                decision_id: "archive-unattached".into(),
                reason: AuthorizationDenyReason::Unavailable,
            }),
        }
    }
}

/// The execution archive of a Host.
#[derive(Clone)]
pub struct HostArchive {
    exporter: Arc<S3ArchiveExporter>,
    authorization: Arc<ArchiveAuthorization>,
}

impl HostArchive {
    /// Adds the archive of `storage` to the adapters of a Host.
    ///
    /// Exports run only when `retention.archive` enables them; the other operations read and
    /// manage the archives that the database already holds.
    pub fn compose(
        adapters: AdapterBundle,
        storage: PostgresStorage,
        artifacts: S3ArtifactStore,
        audit: Arc<dyn AuditStorePort>,
        retention: RetentionPolicy,
    ) -> Result<AdapterBundle, CoreError> {
        let authorization = Arc::new(ArchiveAuthorization::default());
        let options = ArchiveOptions::from(&retention.archive);
        let exporter = S3ArchiveExporter::new(
            storage,
            artifacts,
            authorization.clone(),
            audit,
            retention,
            options,
        )
        .map_err(|error| CoreError::InvalidCommand {
            reason: match error {
                ArchiveExportError::InvalidConfiguration => {
                    "the execution archive needs objectStorage.serverSideEncryption, valid \
                     retention.archive limits, and durable business audit"
                        .into()
                }
                error => error.to_string(),
            },
        })?;
        let exporter = Arc::new(exporter);
        Ok(adapters.resource(exporter.clone()).archive(Self {
            exporter,
            authorization,
        }))
    }

    /// Returns the archive operations.
    pub fn exporter(&self) -> Arc<S3ArchiveExporter> {
        Arc::clone(&self.exporter)
    }

    /// Sets who decides the archive requests. Only the first call has an effect.
    #[cfg(feature = "protocol")]
    pub(crate) fn authorize_with(&self, policy: Arc<dyn AuthorizationPort>) {
        let _ = self.authorization.policy.set(policy);
    }
}
