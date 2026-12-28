//! Validated result models returned by host-side data-plane capabilities.

use crate::host_support::data_plane::capability::{
    CdcLoadMetadata, CdcWindowCapabilityRequest, QualityCapabilityRequest,
};
use crate::host_support::data_plane::etl::BatchIdentity;
use crate::host_support::data_plane::host_backend::validate_digest;
use crate::host_support::ports::{DATA_PLANE_ERRORS, LoadReceipt};
use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ArtifactRef;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QualityResult {
    pub artifact: ArtifactRef,
    pub schema_fingerprint: String,
    pub row_count: u64,
    pub valid_rows: u64,
    pub invalid_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine_artifact: Option<ArtifactRef>,
    pub report_digest: String,
}

impl QualityResult {
    pub(super) fn validate(&self, request: &QualityCapabilityRequest) -> Result<(), CoreError> {
        self.artifact.validate()?;
        if self.schema_fingerprint != self.artifact.schema_fingerprint {
            return Err(DATA_PLANE_ERRORS.classified(
                "SCHEMA_FINGERPRINT_MISMATCH",
                "QUALITY result schema fingerprint does not match its artifact",
                false,
                true,
            ));
        }
        if self.valid_rows.checked_add(self.invalid_rows) != Some(self.row_count) {
            return Err(CoreError::Message {
                message: "QUALITY row counts do not add up to rowCount".into(),
            });
        }
        validate_digest(&self.report_digest, "QUALITY report digest")?;
        if let Some(artifact) = &self.quarantine_artifact {
            artifact.validate()?;
        }
        if request.quarantine.is_some()
            && self.invalid_rows > 0
            && self.quarantine_artifact.is_none()
        {
            return Err(CoreError::Message {
                message:
                    "QUALITY quarantine requires a quarantine artifact when invalid rows exist"
                        .into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcWindowResult {
    pub artifact: ArtifactRef,
    pub batch: BatchIdentity,
    pub batch_key: String,
    pub cdc: CdcLoadMetadata,
}

impl CdcWindowResult {
    pub(super) fn validate(&self, request: &CdcWindowCapabilityRequest) -> Result<(), CoreError> {
        self.artifact.validate()?;
        self.batch.validate()?;
        let expected_batch_key = self.batch.batch_key()?;
        if self.batch_key != expected_batch_key {
            return Err(DATA_PLANE_ERRORS.classified(
                "BATCH_KEY_CONTENT_MISMATCH",
                "CDC window batch key does not match its batch identity",
                false,
                true,
            ));
        }
        if self.cdc.subscription_id != request.subscription_id
            || self.cdc.pipeline_id != request.pipeline_id
            || self.cdc.shard != request.shard
            || self.cdc.epoch <= 0
            || self.cdc.expected_state_revision < 0
            || self.cdc.end_position.is_null()
        {
            return Err(DATA_PLANE_ERRORS.classified(
                "CDC_WINDOW_IDENTITY_MISMATCH",
                "CDC window output does not belong to the requested lease",
                false,
                true,
            ));
        }
        if self.batch.pipeline_id != request.pipeline_id
            || self.batch.logical_partition != request.shard
            || self.batch.end_position
                != serde_json::from_value(self.cdc.end_position.clone()).map_err(|_| {
                    CoreError::Message {
                        message: "CDC endPosition is not a valid source position".into(),
                    }
                })?
        {
            return Err(DATA_PLANE_ERRORS.classified(
                "CDC_WINDOW_POSITION_MISMATCH",
                "CDC window end position does not match the batch",
                false,
                true,
            ));
        }
        Ok(())
    }
}

#[async_trait]
pub trait DataPlaneQualityPort: Send + Sync {
    async fn evaluate(
        &self,
        context: &NodeContext,
        request: QualityCapabilityRequest,
    ) -> Result<QualityResult, CoreError>;
}

#[async_trait]
pub trait DataPlaneFencingPort: Send + Sync {
    async fn assign(&self, context: &NodeContext, batch: &BatchIdentity) -> Result<i64, CoreError>;
}

pub trait DataPlaneSecretPort: Send + Sync {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, CoreError>;
}

#[async_trait]
pub trait DataPlaneCdcPort: Send + Sync {
    async fn read_window(
        &self,
        context: &NodeContext,
        request: CdcWindowCapabilityRequest,
    ) -> Result<CdcWindowResult, CoreError>;

    async fn checkpoint(
        &self,
        context: &NodeContext,
        cdc: &CdcLoadMetadata,
        receipt: &LoadReceipt,
    ) -> Result<i64, CoreError>;
}
