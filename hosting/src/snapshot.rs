use crate::objects_s3::S3SnapshotStore;
use async_trait::async_trait;
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{ImportPolicy, ImportReport, SnapshotFilter, SnapshotReference};
use flektor_runtime::adapters::snapshot::SnapshotArtifactStore;

/// Durable snapshot artifact composition backed by the S3 provider and its PostgreSQL index.
pub struct S3SnapshotArtifactStore {
    snapshots: S3SnapshotStore,
}

impl S3SnapshotArtifactStore {
    #[must_use]
    pub fn new(snapshots: S3SnapshotStore) -> Self {
        Self { snapshots }
    }
}

#[async_trait]
impl SnapshotArtifactStore for S3SnapshotArtifactStore {
    async fn save(&self, reference: SnapshotReference) -> Result<(), CoreError> {
        self.snapshots.save(&NodeContext::new(), &reference).await
    }

    async fn list(&self, filter: &SnapshotFilter) -> Result<Vec<SnapshotReference>, CoreError> {
        self.snapshots.list(&NodeContext::new(), filter).await
    }

    async fn contains(&self, snapshot_id: &str) -> Result<bool, CoreError> {
        self.snapshots
            .contains(&NodeContext::new(), snapshot_id)
            .await
    }

    async fn import_snapshot(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError> {
        self.snapshots
            .import_snapshot(context, reference, policy)
            .await
    }

    async fn verify_snapshot(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
    ) -> Result<(), CoreError> {
        let stored = self
            .snapshots
            .load(context, &reference.manifest.snapshot_id)
            .await?
            .ok_or_else(|| CoreError::SnapshotIncomplete {
                reason: "snapshot object is missing".into(),
            })?;
        if stored != *reference {
            return Err(CoreError::SnapshotIncomplete {
                reason: "snapshot object does not match its reference".into(),
            });
        }
        Ok(())
    }
}
