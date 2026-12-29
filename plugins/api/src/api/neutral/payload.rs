//! Inline payloads, artifact streams, transfer bounds, and connector errors.

use crate::plugins::api::neutral::invocation::{OperatorError, OperatorOutput};
use crate::plugins::api::neutral::is_sha256_digest;
use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;

/// Connector package API version understood by this Plugin SDK.
pub const CONNECTOR_PACKAGE_API_VERSION: u32 = 1;
/// Stable identifier for an installed connector package.
pub type PackageId = String;
/// Namespace used to qualify connector operator kinds.
pub type Namespace = String;
/// Versioned capability name invoked by a connector.
pub type CapabilityId = String;
/// Name of a Host service required by a connector package.
pub type ServiceRequirement = String;
/// Set of permission identifiers declared by a connector package.
pub type ConnectorPermissions = BTreeSet<String>;
/// Host-specific backend handle kept opaque to neutral connector contracts.
pub type OpaqueBackend = Arc<dyn Any + Send + Sync>;
/// Result type returned by connector operator execution.
pub type ConnectorExecutionResult = OperatorOutput;
/// Compatibility alias for [`ConnectorExecutionResult`].
pub type ConnectorResult = ConnectorExecutionResult;
/// Maximum serialized JSON payload size allowed in an inline reference.
pub const INLINE_MAX_BYTES: usize = 256 * 1024;
/// Maximum artifact size accepted by the transport-neutral payload contract.
pub const PAYLOAD_HARD_MAX_BYTES: u64 = 512 * 1024 * 1024;
/// Default retention period for idempotency records, in seconds.
pub const DEFAULT_IDEMPOTENCY_RETENTION_SECONDS: u64 = 7 * 24 * 60 * 60;
/// Retention period for terminal publication records, in seconds.
pub const PUBLICATION_TERMINAL_RETENTION_SECONDS: u64 = 72 * 60 * 60;
/// Protocol identifier used by capability providers.
pub const CAPABILITY_PROVIDER_PROTOCOL: &str = "flektor.capability.v1";
/// Contract version used by capability providers.
pub const CAPABILITY_PROVIDER_CONTRACT_VERSION: &str = "1.0.0";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
/// JSON value or content-addressed artifact passed between a connector and its Host.
#[non_exhaustive]
pub enum PayloadRef {
    /// Payload encoded directly as JSON and subject to the inline size ceiling.
    Inline {
        /// JSON value carried by the reference.
        value: Value,
    },
    /// Payload stored externally and addressed by an opaque reference and digest.
    Artifact {
        /// Host-specific artifact reference.
        reference: String,
        /// Lowercase SHA-256 digest of the artifact bytes.
        digest: String,
        /// Artifact length in bytes.
        size_bytes: u64,
        /// Optional media type supplied when the artifact was stored.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_type: Option<String>,
    },
}

impl PayloadRef {
    /// Creates an inline reference and checks it against the payload contract.
    pub fn inline(value: Value) -> Result<Self, OperatorError> {
        let payload = Self::Inline { value };
        payload.validate()?;
        Ok(payload)
    }

    /// Validates the inline byte size or artifact reference metadata.
    pub fn validate(&self) -> Result<(), OperatorError> {
        match self {
            Self::Inline { value } => {
                let size = serde_json::to_vec(value)
                    .map_err(|error| {
                        OperatorError::new("FLEKTOR.PAYLOAD.INVALID", error.to_string())
                    })?
                    .len();
                if size > INLINE_MAX_BYTES {
                    return Err(OperatorError::new(
                        "FLEKTOR.PAYLOAD.TOO_LARGE",
                        "inline payload exceeds the 256 KiB limit",
                    ));
                }
            }
            Self::Artifact {
                reference,
                digest,
                size_bytes,
                media_type,
            } => {
                if reference.trim().is_empty()
                    || !is_sha256_digest(digest)
                    || *size_bytes > PAYLOAD_HARD_MAX_BYTES
                    || media_type.as_deref().is_some_and(str::is_empty)
                {
                    return Err(OperatorError::new(
                        "FLEKTOR.PAYLOAD.INVALID",
                        "artifact payload metadata is invalid",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Per-operation bounds for inline payloads, transfers, and total output.
pub struct PayloadBounds {
    /// Maximum inline JSON payload size in bytes.
    pub inline_max_bytes: u64,
    /// Maximum bytes accepted by one artifact upload.
    pub upload_max_bytes: u64,
    /// Maximum bytes accepted by one artifact download.
    pub download_max_bytes: u64,
    /// Maximum combined output bytes for an operation.
    pub total_output_max_bytes: u64,
}

impl PayloadBounds {
    /// Checks that each bound is positive and within the hard contract ceiling.
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.inline_max_bytes == 0
            || self.upload_max_bytes == 0
            || self.download_max_bytes == 0
            || self.total_output_max_bytes == 0
            || self.inline_max_bytes > INLINE_MAX_BYTES as u64
            || self.inline_max_bytes > self.upload_max_bytes
            || self.upload_max_bytes > PAYLOAD_HARD_MAX_BYTES
            || self.download_max_bytes > PAYLOAD_HARD_MAX_BYTES
            || self.total_output_max_bytes > PAYLOAD_HARD_MAX_BYTES
        {
            return Err(OperatorError::new(
                "FLEKTOR.PAYLOAD.INVALID_BOUNDS",
                "payload bounds exceed the host hard ceiling",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        Ok(())
    }
}

impl Default for PayloadBounds {
    fn default() -> Self {
        Self {
            inline_max_bytes: INLINE_MAX_BYTES as u64,
            upload_max_bytes: PAYLOAD_HARD_MAX_BYTES,
            download_max_bytes: PAYLOAD_HARD_MAX_BYTES,
            total_output_max_bytes: PAYLOAD_HARD_MAX_BYTES,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Upload identifier and resumable state returned by an artifact store.
pub struct UploadSession {
    /// Opaque identifier used for subsequent upload operations.
    pub id: String,
    /// Optional media type associated with the uploaded artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    /// Optional expected total size supplied when the upload began.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_hint: Option<u64>,
    /// Byte offset at which the next chunk should be written.
    #[serde(default)]
    pub offset_bytes: u64,
    /// Opaque token that can authorize resuming an upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Size and record limits for one output or log stream.
pub struct StreamPolicy {
    /// Stream encoding mode selected by the operator contract.
    #[serde(default)]
    pub mode: String,
    /// Maximum bytes retained for this stream.
    pub max_bytes: u64,
    /// Maximum records retained for this stream.
    #[serde(default)]
    pub max_records: u64,
}

impl Default for StreamPolicy {
    fn default() -> Self {
        Self {
            mode: "inline".into(),
            max_bytes: INLINE_MAX_BYTES as u64,
            max_records: 1_000,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Standard input and bounded output stream policy for one execution.
pub struct ExecutionIo {
    /// Optional payload supplied on standard input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdin: Option<PayloadRef>,
    /// Policy for standard output capture.
    #[serde(default)]
    pub stdout: StreamPolicy,
    /// Policy for standard error capture.
    #[serde(default)]
    pub stderr: StreamPolicy,
    /// Policy for structured log capture.
    #[serde(default)]
    pub logs: StreamPolicy,
}

impl Default for ExecutionIo {
    fn default() -> Self {
        Self {
            stdin: None,
            stdout: StreamPolicy::default(),
            stderr: StreamPolicy::default(),
            logs: StreamPolicy {
                mode: "structured".into(),
                max_bytes: 1024 * 1024,
                max_records: 1_000,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Host-granted resource budget for a connector invocation.
pub struct ResourceGrant {
    /// CPU allowance in milliseconds.
    pub cpu_millis: u64,
    /// Memory allowance in bytes.
    pub memory_bytes: u64,
    /// Temporary storage allowance in bytes.
    pub storage_bytes: u64,
    /// Maximum concurrent operations allowed by the grant.
    pub parallelism: u32,
    /// Maximum wall-clock duration in milliseconds.
    pub wall_time_ms: u64,
    /// Maximum aggregate bytes transferred by the invocation.
    pub aggregate_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Fencing identity that binds an external operation to one workflow attempt.
pub struct FencingIdentity {
    /// Workflow execution identifier.
    pub execution_id: String,
    /// Workflow node identifier.
    pub node_id: String,
    /// One-based node attempt number.
    pub attempt: u32,
    /// Opaque nonce distinguishing this fencing token.
    pub nonce: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Cleanup requirements applied after a connector invocation finishes.
pub struct CleanupPolicy {
    /// Maximum time allowed for cleanup, in milliseconds.
    #[serde(default = "default_cleanup_timeout_ms")]
    pub timeout_ms: u64,
    /// Whether cleanup may recursively remove the operation's temporary directory.
    #[serde(default)]
    pub remove_recursive: bool,
}

const fn default_cleanup_timeout_ms() -> u64 {
    30_000
}

/// Stream of artifact chunks returned by a [`StreamingArtifactStore`].
pub type ArtifactReadStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, OperatorError>> + Send>>;

#[async_trait]
/// Bounded streaming artifact operations exposed to connector implementations.
pub trait StreamingArtifactStore: Send + Sync {
    /// Starts an upload and returns its resumable session.
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError>;
    /// Appends one chunk to an upload session.
    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError>;
    /// Finalizes an upload and optionally verifies its expected digest.
    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError>;
    /// Cancels an unfinished upload session.
    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError>;
    /// Opens an artifact reference as a stream of bounded byte chunks.
    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Stable classification used to describe connector failures and retry behavior.
#[non_exhaustive]
pub enum ConnectorErrorKind {
    /// Connector or Host configuration is missing or invalid.
    Configuration,
    /// An input or contract value failed validation.
    Validation,
    /// Authentication credentials were rejected.
    Authentication,
    /// The operation was not authorized by the Host.
    Authorization,
    /// An operation was rejected by policy.
    Policy,
    /// The requested capability or resource does not exist.
    NotFound,
    /// The request conflicts with current connector state.
    Conflict,
    /// A rate limit prevented the operation from completing.
    RateLimited,
    /// A temporary service failure may succeed on retry.
    Transient,
    /// An operation exceeded its configured deadline.
    Timeout,
    /// The operation was cancelled by the Host.
    Cancelled,
    /// An integrity check failed for a payload or identity.
    Integrity,
    /// The failure is terminal and should not be retried automatically.
    Terminal,
}

impl ConnectorErrorKind {
    /// Returns the stable serialized spelling of this error classification.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Configuration => "configuration",
            Self::Validation => "validation",
            Self::Authentication => "authentication",
            Self::Authorization => "authorization",
            Self::Policy => "policy",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::RateLimited => "rate_limited",
            Self::Transient => "transient",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Integrity => "integrity",
            Self::Terminal => "terminal",
        }
    }

    /// Returns whether this classification permits automatic retry.
    pub const fn retryable(&self) -> bool {
        matches!(self, Self::RateLimited | Self::Transient | Self::Timeout)
    }
}

#[cfg(test)]
#[path = "payload_tests.rs"]
mod tests;
