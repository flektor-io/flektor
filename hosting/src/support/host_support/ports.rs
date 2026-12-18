use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::{CoreError, StructuredError};
use flektor_contracts::ports::{ArtifactRef, ArtifactWriteMetadata};
use serde::{Deserialize, Serialize};

pub const SQL_MAX_ROWS: u64 = 100_000;
pub const SQL_MAX_BYTES: u64 = 16_777_216;

#[derive(Clone, Copy, Debug, Default)]
pub struct DataPlaneErrors;

pub const DATA_PLANE_ERRORS: DataPlaneErrors = DataPlaneErrors;

impl DataPlaneErrors {
    pub fn classified(
        &self,
        code: &str,
        message: impl Into<String>,
        retryable: bool,
        terminal: bool,
    ) -> CoreError {
        StructuredError {
            code: code.into(),
            message: message.into(),
            retryable: Some(retryable),
            terminal: Some(terminal),
            ..StructuredError::new("", "")
        }
        .into_error()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlQueryRequest {
    pub resource: String,
    pub query: String,
    #[serde(default)]
    pub parameters: Vec<serde_json::Value>,
    pub max_rows: u64,
    pub max_bytes: u64,
    pub timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactWriteMetadata>,
}

impl SqlQueryRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.resource.trim().is_empty()
            || self.query.trim().is_empty()
            || self.max_rows == 0
            || self.max_bytes == 0
            || self.timeout_ms == 0
        {
            return Err(CoreError::Message {
                message: "SQL query requires resource, query and positive limits".into(),
            });
        }
        if self.max_rows > SQL_MAX_ROWS || self.max_bytes > SQL_MAX_BYTES {
            return Err(DATA_PLANE_ERRORS.classified(
                "BATCH_LIMIT_EXCEEDED",
                "SQL query limits exceed the host-support contract",
                false,
                true,
            ));
        }
        if self.query.matches(';').count() > 1 {
            return Err(CoreError::Message {
                message: "SQL query must contain at most one statement".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SqlLoadRequest {
    pub batch_key: String,
    pub destination: String,
    pub table: String,
    pub fencing_token: i64,
    pub schema_fingerprint: String,
    #[serde(default)]
    pub quarantined_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_artifact: Option<ArtifactRef>,
    #[serde(default, skip_serializing)]
    pub connection_string: Option<String>,
}

impl SqlLoadRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.batch_key.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.table.trim().is_empty()
            || self.fencing_token < 0
            || !is_sha256_digest(&self.schema_fingerprint)
        {
            return Err(CoreError::Message {
                message: "SQL load request has invalid batch, destination or schema".into(),
            });
        }
        if self.quarantined_rows > 0 {
            self.dead_letter_artifact
                .as_ref()
                .ok_or_else(|| CoreError::Message {
                    message: "quarantined SQL load requires a dead-letter artifact".into(),
                })?
                .validate()?;
        }
        Ok(())
    }
}

#[async_trait]
pub trait SqlDataPlanePort: Send + Sync {
    async fn query_with_context(
        &self,
        context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<serde_json::Value, CoreError>;

    async fn extract_with_context(
        &self,
        context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<ArtifactRef, CoreError>;

    async fn begin_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<(), CoreError>;

    async fn write_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
        artifact: ArtifactRef,
    ) -> Result<(), CoreError>;

    async fn commit_load_with_context(
        &self,
        context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<LoadReceipt, CoreError>;

    async fn abort_load(&self, request: SqlLoadRequest) -> Result<(), CoreError>;

    async fn abort_load_with_context(
        &self,
        _context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<(), CoreError> {
        self.abort_load(request).await
    }
}

#[async_trait]
pub trait DataLoadPort: Send + Sync {
    async fn begin_load(&self, request: LoadRequest) -> Result<(), CoreError>;
    async fn write_load(
        &self,
        request: LoadRequest,
        artifact: ArtifactRef,
    ) -> Result<(), CoreError>;
    async fn commit_load(&self, request: LoadRequest) -> Result<LoadReceipt, CoreError>;
    async fn abort_load(&self, request: LoadRequest) -> Result<(), CoreError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadStatus {
    Committed,
    AlreadyCommitted,
    Aborted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadRequest {
    pub batch_key: String,
    pub artifact: ArtifactRef,
    pub destination: String,
    pub fencing_token: i64,
    #[serde(default)]
    pub quarantined_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_artifact: Option<ArtifactRef>,
}

impl LoadRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.artifact.validate()?;
        if self.batch_key.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.fencing_token < 0
        {
            return Err(CoreError::Message {
                message: "load request has invalid identity or fencing token".into(),
            });
        }
        if self.quarantined_rows > 0 {
            self.dead_letter_artifact
                .as_ref()
                .ok_or_else(|| CoreError::Message {
                    message: "quarantined load requires a dead-letter artifact".into(),
                })?
                .validate()?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadReceipt {
    pub batch_key: String,
    pub status: LoadStatus,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub destination: String,
    pub schema_fingerprint: String,
    pub fencing_token: i64,
    #[serde(default)]
    pub quarantined_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_artifact: Option<ArtifactRef>,
}

impl LoadReceipt {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.batch_key.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.fencing_token < 0
        {
            return Err(CoreError::Message {
                message: "load receipt has invalid identity or fencing token".into(),
            });
        }
        if !is_sha256_digest(&self.schema_fingerprint) {
            return Err(CoreError::Message {
                message: "load receipt schema_fingerprint must be a digest".into(),
            });
        }
        if let Some(artifact) = &self.dead_letter_artifact {
            artifact.validate()?;
        }
        Ok(())
    }
}

pub fn is_sha256_digest(value: &str) -> bool {
    value.len() == "sha256:".len() + 64
        && value.starts_with("sha256:")
        && value["sha256:".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}
