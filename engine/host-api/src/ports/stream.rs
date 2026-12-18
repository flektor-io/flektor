//! Versioned, provider-neutral contracts for durable windowed stream processing.
//!
//! Providers own source cursors, acknowledgements, destination receipts, and payload storage. The
//! runtime persists bounded metadata and opaque payload references; it never journals payloads.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::min;
use std::error::Error as ErrorError;
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;

pub const STREAM_CONTRACT_VERSION: u16 = 1;
pub const ARTIFACT_STREAM_PROVIDER_ID: &str = "artifact";
pub const STREAM_MAX_PROVIDER_ID_BYTES: usize = 128;
pub const STREAM_MAX_ENDPOINT_CONFIG_BYTES: usize = 16 * 1024;
/// Maximum serialized workflow configuration retained for one durable stream run.
pub const STREAM_MAX_CONFIGURATION_BYTES: usize = 256 * 1024;
pub const STREAM_MAX_PARTITION_ID_BYTES: usize = 256;
pub const STREAM_MAX_CURSOR_BYTES: usize = 4_096;
pub const STREAM_MAX_DELIVERY_ID_BYTES: usize = 256;
pub const STREAM_MAX_PAYLOAD_REFERENCE_BYTES: usize = 4_096;
pub const STREAM_MAX_RECEIPT_ID_BYTES: usize = 256;
pub const STREAM_MAX_ERROR_CODE_BYTES: usize = 64;
pub const STREAM_MAX_RETRY_AFTER_MS: u64 = 300_000;
pub const STREAM_MAX_RETRIES: u32 = 32;
pub const STREAM_MAX_WINDOW_BYTES: u64 = 16 * 1024 * 1024;
pub const STREAM_MAX_RECORDS_PER_WINDOW: u64 = 1_000_000;
pub const STREAM_MAX_PARTITIONS: u32 = 4_096;
pub const STREAM_MAX_IN_FLIGHT_BYTES: u64 = 256 * 1024 * 1024;
pub const STREAM_MAX_IN_FLIGHT_WINDOWS: u32 = 64;
pub const STREAM_MAX_CONCURRENCY: u16 = 32;
pub const STREAM_MAX_RATE_PER_SECOND: u64 = 10_000;
pub const STREAM_MAX_DEADLINE_MS: u64 = 86_400_000;

pub const DEFAULT_STREAM_WINDOW_BYTES: u64 = 4 * 1024 * 1024;
pub const DEFAULT_STREAM_RECORDS_PER_WINDOW: u64 = 100_000;
pub const DEFAULT_STREAM_PARTITIONS: u32 = 128;
pub const DEFAULT_STREAM_IN_FLIGHT_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_STREAM_IN_FLIGHT_WINDOWS: u32 = 4;
pub const DEFAULT_STREAM_CONCURRENCY: u16 = 4;
pub const DEFAULT_STREAM_RATE_PER_SECOND: u64 = 1_000;
pub const DEFAULT_STREAM_MAX_RETRIES: u32 = 3;

/// Finite jobs stop after source EOF; continuous jobs remain active until explicitly stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamMode {
    Finite,
    Continuous,
}

/// Provider name and provider-owned, non-payload configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamEndpoint {
    pub schema_version: u16,
    pub provider: String,
    #[serde(default)]
    pub configuration: JsonMap,
}

impl StreamEndpoint {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.provider.trim().is_empty()
            || self.provider.trim() != self.provider
            || self.provider.len() > STREAM_MAX_PROVIDER_ID_BYTES
            || serde_json::to_vec(&self.configuration)
                .map_or(true, |value| value.len() > STREAM_MAX_ENDPOINT_CONFIG_BYTES)
            || contains_inline_secret(&serde_json::Value::Object(self.configuration.clone()))
        {
            return Err(invalid_stream("endpoint"));
        }
        Ok(())
    }
}

/// Per-job requested ceilings. The runtime resolves them against [`StreamHostLimits`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamLimits {
    pub schema_version: u16,
    #[serde(default = "default_window_bytes")]
    pub max_window_bytes: u64,
    #[serde(default = "default_records_per_window")]
    pub max_records_per_window: u64,
    #[serde(default = "default_partitions")]
    pub max_partitions: u32,
    #[serde(default = "default_in_flight_bytes")]
    pub max_in_flight_bytes: u64,
    #[serde(default = "default_in_flight_windows")]
    pub max_in_flight_windows: u32,
    #[serde(default = "default_concurrency")]
    pub max_concurrency: u16,
    #[serde(default = "default_rate_per_second")]
    pub max_source_rate_per_second: u64,
    #[serde(default = "default_rate_per_second")]
    pub max_destination_rate_per_second: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
}

impl Default for StreamLimits {
    fn default() -> Self {
        Self {
            schema_version: STREAM_CONTRACT_VERSION,
            max_window_bytes: default_window_bytes(),
            max_records_per_window: default_records_per_window(),
            max_partitions: default_partitions(),
            max_in_flight_bytes: default_in_flight_bytes(),
            max_in_flight_windows: default_in_flight_windows(),
            max_concurrency: default_concurrency(),
            max_source_rate_per_second: default_rate_per_second(),
            max_destination_rate_per_second: default_rate_per_second(),
            max_retries: DEFAULT_STREAM_MAX_RETRIES,
            deadline_ms: None,
        }
    }
}

impl StreamLimits {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.max_window_bytes == 0
            || self.max_window_bytes > STREAM_MAX_WINDOW_BYTES
            || self.max_records_per_window == 0
            || self.max_records_per_window > STREAM_MAX_RECORDS_PER_WINDOW
            || self.max_partitions == 0
            || self.max_partitions > STREAM_MAX_PARTITIONS
            || self.max_in_flight_bytes < self.max_window_bytes
            || self.max_in_flight_bytes > STREAM_MAX_IN_FLIGHT_BYTES
            || self.max_in_flight_windows == 0
            || self.max_in_flight_windows > STREAM_MAX_IN_FLIGHT_WINDOWS
            || self.max_concurrency == 0
            || self.max_concurrency > STREAM_MAX_CONCURRENCY
            || u32::from(self.max_concurrency) > self.max_in_flight_windows
            || self.max_source_rate_per_second == 0
            || self.max_source_rate_per_second > STREAM_MAX_RATE_PER_SECOND
            || self.max_destination_rate_per_second == 0
            || self.max_destination_rate_per_second > STREAM_MAX_RATE_PER_SECOND
            || self.max_retries > STREAM_MAX_RETRIES
            || self
                .deadline_ms
                .is_some_and(|value| value == 0 || value > STREAM_MAX_DEADLINE_MS)
        {
            return Err(invalid_stream("limits"));
        }
        self.max_window_bytes
            .checked_mul(u64::from(self.max_in_flight_windows))
            .ok_or_else(|| invalid_stream("in-flight bytes"))?;
        Ok(())
    }
}

/// Hard process-wide ceilings. A job may lower these values, never raise them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamHostLimits {
    pub schema_version: u16,
    pub max_window_bytes: u64,
    pub max_records_per_window: u64,
    pub max_partitions: u32,
    pub max_in_flight_bytes: u64,
    pub max_in_flight_windows: u32,
    pub max_concurrency: u16,
    pub max_source_rate_per_second: u64,
    pub max_destination_rate_per_second: u64,
    pub max_retries: u32,
    pub max_deadline_ms: u64,
}

impl Default for StreamHostLimits {
    fn default() -> Self {
        Self {
            schema_version: STREAM_CONTRACT_VERSION,
            max_window_bytes: STREAM_MAX_WINDOW_BYTES,
            max_records_per_window: STREAM_MAX_RECORDS_PER_WINDOW,
            max_partitions: STREAM_MAX_PARTITIONS,
            max_in_flight_bytes: STREAM_MAX_IN_FLIGHT_BYTES,
            max_in_flight_windows: STREAM_MAX_IN_FLIGHT_WINDOWS,
            max_concurrency: STREAM_MAX_CONCURRENCY,
            max_source_rate_per_second: STREAM_MAX_RATE_PER_SECOND,
            max_destination_rate_per_second: STREAM_MAX_RATE_PER_SECOND,
            max_retries: STREAM_MAX_RETRIES,
            max_deadline_ms: STREAM_MAX_DEADLINE_MS,
        }
    }
}

impl StreamHostLimits {
    pub fn validate(&self) -> Result<(), CoreError> {
        let limits = StreamLimits {
            schema_version: self.schema_version,
            max_window_bytes: self.max_window_bytes,
            max_records_per_window: self.max_records_per_window,
            max_partitions: self.max_partitions,
            max_in_flight_bytes: self.max_in_flight_bytes,
            max_in_flight_windows: self.max_in_flight_windows,
            max_concurrency: self.max_concurrency,
            max_source_rate_per_second: self.max_source_rate_per_second,
            max_destination_rate_per_second: self.max_destination_rate_per_second,
            max_retries: self.max_retries,
            deadline_ms: Some(self.max_deadline_ms),
        };
        limits.validate()
    }

    pub fn resolve(&self, requested: &StreamLimits) -> Result<EffectiveStreamLimits, CoreError> {
        self.validate()?;
        requested.validate()?;
        let effective = EffectiveStreamLimits {
            max_window_bytes: min(requested.max_window_bytes, self.max_window_bytes),
            max_records_per_window: min(
                requested.max_records_per_window,
                self.max_records_per_window,
            ),
            max_partitions: min(requested.max_partitions, self.max_partitions),
            max_in_flight_bytes: min(requested.max_in_flight_bytes, self.max_in_flight_bytes),
            max_in_flight_windows: min(requested.max_in_flight_windows, self.max_in_flight_windows),
            max_concurrency: min(requested.max_concurrency, self.max_concurrency),
            max_source_rate_per_second: min(
                requested.max_source_rate_per_second,
                self.max_source_rate_per_second,
            ),
            max_destination_rate_per_second: min(
                requested.max_destination_rate_per_second,
                self.max_destination_rate_per_second,
            ),
            max_retries: min(requested.max_retries, self.max_retries),
            deadline_ms: Some(min(
                requested.deadline_ms.unwrap_or(self.max_deadline_ms),
                self.max_deadline_ms,
            )),
        };
        if effective.max_in_flight_bytes < effective.max_window_bytes
            || u32::from(effective.max_concurrency) > effective.max_in_flight_windows
        {
            return Err(invalid_stream("effective limits"));
        }
        Ok(effective)
    }
}

/// Validated effective limits passed to providers and the worker scheduler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EffectiveStreamLimits {
    pub max_window_bytes: u64,
    pub max_records_per_window: u64,
    pub max_partitions: u32,
    pub max_in_flight_bytes: u64,
    pub max_in_flight_windows: u32,
    pub max_concurrency: u16,
    pub max_source_rate_per_second: u64,
    pub max_destination_rate_per_second: u64,
    pub max_retries: u32,
    pub deadline_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamSourceCapabilities {
    pub schema_version: u16,
    pub durable: bool,
    pub replayable: bool,
    pub supports_finite: bool,
    pub supports_continuous: bool,
    pub supports_pause: bool,
    pub supports_ack: bool,
    pub max_window_bytes: u64,
    pub max_records_per_window: u64,
}

impl StreamSourceCapabilities {
    pub fn validate(&self, mode: StreamMode) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || !self.durable
            || !self.replayable
            || !self.supports_ack
            || match mode {
                StreamMode::Finite => !self.supports_finite,
                StreamMode::Continuous => !self.supports_continuous || !self.supports_pause,
            }
            || self.max_window_bytes == 0
            || self.max_window_bytes > STREAM_MAX_WINDOW_BYTES
            || self.max_records_per_window == 0
            || self.max_records_per_window > STREAM_MAX_RECORDS_PER_WINDOW
        {
            return Err(invalid_stream("source capabilities"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamDestinationCapabilities {
    pub schema_version: u16,
    pub durable: bool,
    pub idempotent_commit: bool,
    pub supports_finite: bool,
    pub supports_continuous: bool,
    pub max_window_bytes: u64,
    pub max_records_per_window: u64,
}

impl StreamDestinationCapabilities {
    pub fn validate(&self, mode: StreamMode) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || !self.durable
            || !self.idempotent_commit
            || match mode {
                StreamMode::Finite => !self.supports_finite,
                StreamMode::Continuous => !self.supports_continuous,
            }
            || self.max_window_bytes == 0
            || self.max_window_bytes > STREAM_MAX_WINDOW_BYTES
            || self.max_records_per_window == 0
            || self.max_records_per_window > STREAM_MAX_RECORDS_PER_WINDOW
        {
            return Err(invalid_stream("destination capabilities"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamWindow {
    pub schema_version: u16,
    pub delivery_id: String,
    pub partition_id: String,
    pub sequence: u64,
    pub cursor_before: String,
    pub cursor_after: String,
    /// Opaque provider-owned handle; it must not contain payload bytes.
    pub payload_reference: String,
    pub byte_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_count: Option<u64>,
}

impl StreamWindow {
    pub fn validate(&self, limits: &EffectiveStreamLimits) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.delivery_id.trim().is_empty()
            || self.delivery_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || self.partition_id.trim().is_empty()
            || self.partition_id.len() > STREAM_MAX_PARTITION_ID_BYTES
            || self.cursor_before.len() > STREAM_MAX_CURSOR_BYTES
            || self.cursor_after.is_empty()
            || self.cursor_after.len() > STREAM_MAX_CURSOR_BYTES
            || self.payload_reference.trim().is_empty()
            || self.payload_reference.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES
            || self.byte_count == 0
            || self.byte_count > limits.max_window_bytes
            || self
                .record_count
                .is_some_and(|count| count > limits.max_records_per_window)
        {
            return Err(invalid_stream("window"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamSourceCapabilitiesRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub mode: StreamMode,
    pub limits: StreamLimits,
}

impl StreamSourceCapabilitiesRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        self.limits.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION {
            return Err(invalid_stream("preflight request"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamReadRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    /// Opaque committed source position; repeated calls with the same cursor must be replayable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub request_id: String,
    pub max_bytes: u64,
    pub max_records: u64,
}

impl StreamReadRequest {
    pub fn validate(&self, limits: &EffectiveStreamLimits) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.request_id.trim().is_empty()
            || self.request_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || self
                .cursor
                .as_ref()
                .is_some_and(|value| value.len() > STREAM_MAX_CURSOR_BYTES)
            || self.max_bytes == 0
            || self.max_bytes > limits.max_window_bytes
            || self.max_records == 0
            || self.max_records > limits.max_records_per_window
        {
            return Err(invalid_stream("read request"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum StreamReadResult {
    Window {
        window: StreamWindow,
        source_cursor_after: String,
    },
    EndOfStream,
    Idle {
        retry_after_ms: u64,
    },
}

impl StreamReadResult {
    pub fn validate(&self, limits: &EffectiveStreamLimits) -> Result<(), CoreError> {
        match self {
            Self::Window {
                window,
                source_cursor_after,
            } => {
                if source_cursor_after.is_empty()
                    || source_cursor_after.len() > STREAM_MAX_CURSOR_BYTES
                {
                    return Err(invalid_stream("source cursor"));
                }
                window.validate(limits)
            }
            Self::EndOfStream => Ok(()),
            Self::Idle { retry_after_ms }
                if *retry_after_ms > 0 && *retry_after_ms <= STREAM_MAX_RETRY_AFTER_MS =>
            {
                Ok(())
            }
            Self::Idle { .. } => Err(invalid_stream("idle result")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamAckRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub partition_id: String,
    pub through_sequence: u64,
    pub cursor_after: String,
}

impl StreamAckRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.partition_id.trim().is_empty()
            || self.partition_id.len() > STREAM_MAX_PARTITION_ID_BYTES
            || self.cursor_after.is_empty()
            || self.cursor_after.len() > STREAM_MAX_CURSOR_BYTES
        {
            return Err(invalid_stream("ack request"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamPartitionAction {
    Pause,
    Resume,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamPartitionControlRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub partition_id: String,
    pub action: StreamPartitionAction,
}

impl StreamPartitionControlRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.partition_id.trim().is_empty()
            || self.partition_id.len() > STREAM_MAX_PARTITION_ID_BYTES
        {
            return Err(invalid_stream("partition control request"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamPauseRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub paused: bool,
}

impl StreamPauseRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION {
            return Err(invalid_stream("pause request"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamProviderErrorClass {
    Transient,
    Permanent,
}

/// Redacted stable provider failure. It intentionally carries no provider message or payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamProviderError {
    pub schema_version: u16,
    pub code: String,
    pub class: StreamProviderErrorClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl StreamProviderError {
    pub fn validate(&self) -> Result<(), CoreError> {
        let valid_code = !self.code.is_empty()
            && self.code.len() <= STREAM_MAX_ERROR_CODE_BYTES
            && self
                .code
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_');
        if self.schema_version != STREAM_CONTRACT_VERSION
            || !valid_code
            || self
                .retry_after_ms
                .is_some_and(|value| value == 0 || value > STREAM_MAX_RETRY_AFTER_MS)
            || (self.class == StreamProviderErrorClass::Permanent && self.retry_after_ms.is_some())
        {
            return Err(invalid_stream("provider error"));
        }
        Ok(())
    }
}

impl Display for StreamProviderError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(
            formatter,
            "stream provider error {} ({:?})",
            self.code, self.class
        )
    }
}

impl ErrorError for StreamProviderError {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamWriteRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub delivery_id: String,
    pub idempotency_key: String,
    pub output_reference: String,
    pub byte_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_count: Option<u64>,
}

impl StreamWriteRequest {
    pub fn validate(&self, limits: &EffectiveStreamLimits) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.delivery_id.trim().is_empty()
            || self.delivery_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || self.idempotency_key.trim().is_empty()
            || self.idempotency_key.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || self.output_reference.trim().is_empty()
            || self.output_reference.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES
            || self.byte_count == 0
            || self.byte_count > limits.max_window_bytes
            || self
                .record_count
                .is_some_and(|count| count > limits.max_records_per_window)
        {
            return Err(invalid_stream("write request"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamReceipt {
    pub schema_version: u16,
    pub delivery_id: String,
    pub idempotency_key: String,
    pub receipt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_reference: Option<String>,
    pub committed_at: DateTime<Utc>,
}

impl StreamReceipt {
    pub fn validate(&self, request: &StreamWriteRequest) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.delivery_id != request.delivery_id
            || self.idempotency_key != request.idempotency_key
            || self.receipt_id.trim().is_empty()
            || self.receipt_id.len() > STREAM_MAX_RECEIPT_ID_BYTES
            || self.output_reference.as_ref().is_some_and(|value| {
                value.trim().is_empty() || value.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES
            })
        {
            return Err(invalid_stream("receipt"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamFinishRequest {
    pub schema_version: u16,
    pub endpoint: StreamEndpoint,
    pub idempotency_key: String,
    pub total_windows: u64,
    pub total_bytes: u64,
    pub total_records: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_reference: Option<String>,
}

impl StreamFinishRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.endpoint.validate()?;
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.idempotency_key.trim().is_empty()
            || self.idempotency_key.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || self.manifest_reference.as_ref().is_some_and(|value| {
                value.trim().is_empty() || value.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES
            })
        {
            return Err(invalid_stream("finish request"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamFinalReceipt {
    pub schema_version: u16,
    pub receipt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_reference: Option<String>,
}

impl StreamFinalReceipt {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != STREAM_CONTRACT_VERSION
            || self.receipt_id.trim().is_empty()
            || self.receipt_id.len() > STREAM_MAX_RECEIPT_ID_BYTES
            || self.manifest_reference.as_ref().is_some_and(|value| {
                value.trim().is_empty() || value.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES
            })
        {
            return Err(invalid_stream("final receipt"));
        }
        Ok(())
    }
}

#[async_trait]
pub trait StreamSourcePort: Send + Sync {
    async fn preflight(
        &self,
        context: &NodeContext,
        request: StreamSourceCapabilitiesRequest,
    ) -> Result<StreamSourceCapabilities, StreamProviderError>;

    async fn read_window(
        &self,
        context: &NodeContext,
        request: StreamReadRequest,
    ) -> Result<StreamReadResult, StreamProviderError>;

    /// Acknowledges the contiguous prefix already committed in the parent execution state.
    async fn acknowledge(
        &self,
        context: &NodeContext,
        request: StreamAckRequest,
    ) -> Result<(), StreamProviderError>;

    async fn set_paused(
        &self,
        context: &NodeContext,
        request: StreamPauseRequest,
    ) -> Result<(), StreamProviderError>;

    async fn control_partition(
        &self,
        context: &NodeContext,
        request: StreamPartitionControlRequest,
    ) -> Result<(), StreamProviderError>;
}

#[async_trait]
pub trait StreamDestinationPort: Send + Sync {
    async fn preflight(
        &self,
        context: &NodeContext,
        request: StreamSourceCapabilitiesRequest,
    ) -> Result<StreamDestinationCapabilities, StreamProviderError>;

    /// Repeating a request with the same delivery and idempotency key returns the same receipt.
    async fn commit_window(
        &self,
        context: &NodeContext,
        request: StreamWriteRequest,
    ) -> Result<StreamReceipt, StreamProviderError>;

    async fn finish(
        &self,
        context: &NodeContext,
        request: StreamFinishRequest,
    ) -> Result<StreamFinalReceipt, StreamProviderError>;
}

fn default_window_bytes() -> u64 {
    DEFAULT_STREAM_WINDOW_BYTES
}

fn default_records_per_window() -> u64 {
    DEFAULT_STREAM_RECORDS_PER_WINDOW
}

fn default_partitions() -> u32 {
    DEFAULT_STREAM_PARTITIONS
}

fn default_in_flight_bytes() -> u64 {
    DEFAULT_STREAM_IN_FLIGHT_BYTES
}

fn default_in_flight_windows() -> u32 {
    DEFAULT_STREAM_IN_FLIGHT_WINDOWS
}

fn default_concurrency() -> u16 {
    DEFAULT_STREAM_CONCURRENCY
}

fn default_rate_per_second() -> u64 {
    DEFAULT_STREAM_RATE_PER_SECOND
}

fn default_max_retries() -> u32 {
    DEFAULT_STREAM_MAX_RETRIES
}

fn contains_inline_secret(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(fields) => fields.iter().any(|(key, value)| {
            let normalized = key
                .chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .flat_map(char::to_lowercase)
                .collect::<String>();
            let is_reference = normalized.ends_with("ref") || normalized.ends_with("reference");
            (!is_reference
                && [
                    "password",
                    "secret",
                    "token",
                    "credential",
                    "apikey",
                    "privatekey",
                ]
                .iter()
                .any(|marker| normalized.contains(marker)))
                || contains_inline_secret(value)
        }),
        serde_json::Value::Array(items) => items.iter().any(contains_inline_secret),
        _ => false,
    }
}

fn invalid_stream(field: &'static str) -> CoreError {
    CoreError::InvalidCommand {
        reason: format!("invalid stream {field}"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        EffectiveStreamLimits, STREAM_CONTRACT_VERSION, STREAM_MAX_CURSOR_BYTES,
        STREAM_MAX_ENDPOINT_CONFIG_BYTES, StreamEndpoint, StreamHostLimits, StreamLimits,
        StreamMode, StreamProviderError, StreamProviderErrorClass, StreamReadResult,
        StreamSourceCapabilities, StreamWindow,
    };
    use crate::domain::error::CoreError;
    use serde_json::json;

    fn effective_limits() -> EffectiveStreamLimits {
        StreamHostLimits::default()
            .resolve(&StreamLimits::default())
            .expect("valid effective limits")
    }

    fn window() -> StreamWindow {
        StreamWindow {
            schema_version: STREAM_CONTRACT_VERSION,
            delivery_id: "source:partition-1:0".into(),
            partition_id: "partition-1".into(),
            sequence: 0,
            cursor_before: String::new(),
            cursor_after: "cursor-1".into(),
            payload_reference: "artifact:sha256:payload".into(),
            byte_count: 128,
            record_count: Some(4),
        }
    }

    #[test]
    fn host_resolution_takes_the_minimum_of_requested_and_process_ceilings() {
        // Arrange
        let host = StreamHostLimits {
            max_window_bytes: 1_024,
            max_records_per_window: 50,
            max_in_flight_bytes: 4_096,
            max_in_flight_windows: 4,
            max_concurrency: 2,
            max_source_rate_per_second: 100,
            max_destination_rate_per_second: 200,
            max_deadline_ms: 10_000,
            ..StreamHostLimits::default()
        };
        let requested = StreamLimits {
            max_window_bytes: 2_048,
            max_records_per_window: 100,
            max_in_flight_bytes: 8_192,
            max_in_flight_windows: 8,
            max_concurrency: 4,
            max_source_rate_per_second: 250,
            max_destination_rate_per_second: 500,
            deadline_ms: Some(15_000),
            ..StreamLimits::default()
        };

        // Act
        let effective = host.resolve(&requested).expect("bounded limits");

        // Assert
        assert_eq!(effective.max_window_bytes, 1_024);
        assert_eq!(effective.max_records_per_window, 50);
        assert_eq!(effective.max_in_flight_bytes, 4_096);
        assert_eq!(effective.max_in_flight_windows, 4);
        assert_eq!(effective.max_concurrency, 2);
        assert_eq!(effective.max_source_rate_per_second, 100);
        assert_eq!(effective.max_destination_rate_per_second, 200);
        assert_eq!(effective.deadline_ms, Some(10_000));
    }

    #[test]
    fn stream_limits_reject_inconsistent_budgets_and_oversized_deadlines() {
        // Arrange
        let too_many_bytes = StreamLimits {
            max_in_flight_bytes: 1,
            ..StreamLimits::default()
        };
        let concurrency_without_slots = StreamLimits {
            max_concurrency: 5,
            max_in_flight_windows: 4,
            ..StreamLimits::default()
        };
        let too_long_deadline = StreamLimits {
            deadline_ms: Some(u64::MAX),
            ..StreamLimits::default()
        };

        // Act
        let invalid = [
            too_many_bytes.validate(),
            concurrency_without_slots.validate(),
            too_long_deadline.validate(),
        ];

        // Assert
        assert!(invalid.iter().all(Result::is_err));
    }

    #[test]
    fn an_omitted_deadline_uses_the_host_ceiling() {
        // Arrange
        let host = StreamHostLimits {
            max_deadline_ms: 10_000,
            ..StreamHostLimits::default()
        };
        let requested = StreamLimits::default();

        // Act
        let effective = host.resolve(&requested).expect("bounded limits");

        // Assert
        assert_eq!(effective.deadline_ms, Some(10_000));
    }

    #[test]
    fn stream_window_rejects_oversized_payload_references_and_cursor_tokens() {
        // Arrange
        let limits = effective_limits();
        let mut oversized = window();
        oversized.byte_count = limits.max_window_bytes + 1;
        let mut unbounded_reference = window();
        unbounded_reference.payload_reference = "r".repeat(4_097);
        let mut unbounded_cursor = window();
        unbounded_cursor.cursor_after = "c".repeat(4_097);
        let valid = window();

        // Act
        let validation = [
            valid.validate(&limits),
            oversized.validate(&limits),
            unbounded_reference.validate(&limits),
            unbounded_cursor.validate(&limits),
        ];

        // Assert
        assert!(validation[0].is_ok());
        assert!(validation[1].is_err());
        assert!(validation[2].is_err());
        assert!(validation[3].is_err());
    }

    #[test]
    fn read_window_result_requires_a_bounded_global_source_cursor() {
        // Arrange
        let limits = effective_limits();
        let empty_cursor = StreamReadResult::Window {
            window: window(),
            source_cursor_after: String::new(),
        };
        let oversized_cursor = StreamReadResult::Window {
            window: window(),
            source_cursor_after: "c".repeat(STREAM_MAX_CURSOR_BYTES + 1),
        };
        let valid = StreamReadResult::Window {
            window: window(),
            source_cursor_after: "source-cursor-1".into(),
        };

        // Act
        let validation = [
            valid.validate(&limits),
            empty_cursor.validate(&limits),
            oversized_cursor.validate(&limits),
        ];

        // Assert
        assert!(validation[0].is_ok());
        assert!(validation[1].is_err());
        assert!(validation[2].is_err());
    }

    #[test]
    fn source_preflight_rejects_non_replayable_and_unpausable_capabilities() {
        // Arrange
        let valid = StreamSourceCapabilities {
            schema_version: STREAM_CONTRACT_VERSION,
            durable: true,
            replayable: true,
            supports_finite: true,
            supports_continuous: true,
            supports_pause: true,
            supports_ack: true,
            max_window_bytes: 1_024,
            max_records_per_window: 50,
        };
        let non_replayable = StreamSourceCapabilities {
            replayable: false,
            ..valid.clone()
        };
        let unpausable = StreamSourceCapabilities {
            supports_pause: false,
            ..valid.clone()
        };

        // Act
        let finite = valid.validate(StreamMode::Finite);
        let continuous = unpausable.validate(StreamMode::Continuous);
        let replay = non_replayable.validate(StreamMode::Finite);

        // Assert
        assert!(finite.is_ok());
        assert!(continuous.is_err());
        assert!(replay.is_err());
    }

    #[test]
    fn read_result_is_versioned_and_uses_tagged_wire_shapes() {
        // Arrange
        let result = StreamReadResult::Window {
            window: window(),
            source_cursor_after: "enumeration-cursor-1".into(),
        };

        // Act
        let encoded = serde_json::to_value(&result).expect("serialize result");
        let decoded: StreamReadResult =
            serde_json::from_value(encoded.clone()).expect("deserialize result");
        let unsupported = serde_json::from_value::<StreamReadResult>(json!({
            "kind": "window",
            "sourceCursorAfter": "enumeration-cursor-1",
            "window": {
                "schemaVersion": STREAM_CONTRACT_VERSION,
                "deliveryId": "d1",
                "partitionId": "p1",
                "sequence": 0,
                "cursorBefore": "",
                "cursorAfter": "c1",
                "payloadReference": "opaque",
                "byteCount": 1,
                "unexpected": true
            }
        }));

        // Assert
        assert_eq!(encoded["kind"], "window");
        assert_eq!(encoded["sourceCursorAfter"], "enumeration-cursor-1");
        assert_eq!(decoded, result);
        assert!(unsupported.is_err());
    }

    #[test]
    fn endpoints_require_a_v1_provider_name() {
        // Arrange
        let valid = StreamEndpoint {
            schema_version: STREAM_CONTRACT_VERSION,
            provider: "artifact-window-source".into(),
            configuration: Default::default(),
        };
        let wrong_version = StreamEndpoint {
            schema_version: 2,
            ..valid.clone()
        };
        let blank_provider = StreamEndpoint {
            provider: " ".into(),
            ..valid.clone()
        };
        let oversized_configuration = StreamEndpoint {
            configuration: serde_json::Map::from_iter([(
                "value".into(),
                json!("x".repeat(STREAM_MAX_ENDPOINT_CONFIG_BYTES)),
            )]),
            ..valid.clone()
        };

        // Act
        let validation = [
            valid.validate(),
            wrong_version.validate(),
            blank_provider.validate(),
            oversized_configuration.validate(),
        ];

        // Assert
        assert!(validation[0].is_ok());
        assert!(validation[1].is_err());
        assert!(validation[2].is_err());
        assert!(validation[3].is_err());
    }

    #[test]
    fn endpoints_reject_inline_secrets_and_allow_secret_references() {
        // Arrange
        let endpoint = StreamEndpoint {
            schema_version: STREAM_CONTRACT_VERSION,
            provider: "artifact-window-source".into(),
            configuration: serde_json::from_value(json!({
                "nested": {"clientSecret": "plain-text"}
            }))
            .expect("configuration map"),
        };
        let reference = StreamEndpoint {
            configuration: serde_json::from_value(json!({
                "clientSecretRef": "vault://stream-source"
            }))
            .expect("configuration map"),
            ..endpoint.clone()
        };

        // Act / Assert
        assert!(endpoint.validate().is_err());
        assert!(reference.validate().is_ok());
    }

    #[test]
    fn provider_errors_are_redacted_stable_and_bounded() {
        // Arrange
        let transient = StreamProviderError {
            schema_version: STREAM_CONTRACT_VERSION,
            code: "SOURCE_UNAVAILABLE".into(),
            class: StreamProviderErrorClass::Transient,
            retry_after_ms: Some(1_000),
        };
        let malformed = StreamProviderError {
            retry_after_ms: Some(300_001),
            ..transient.clone()
        };
        let unsafe_message_code = StreamProviderError {
            code: "secret-value".into(),
            ..transient
        };

        // Act
        let valid = malformed.validate();
        let invalid = unsafe_message_code.validate();

        // Assert
        assert!(valid.is_err());
        assert!(invalid.is_err());
    }

    #[test]
    fn a_host_ceiling_must_remain_consistent_after_resolution() {
        // Arrange
        let host = StreamHostLimits {
            max_window_bytes: 8_000,
            max_in_flight_bytes: 4_000,
            ..StreamHostLimits::default()
        };
        let requested = StreamLimits::default();

        // Act
        let resolved = host.resolve(&requested);

        // Assert
        assert!(matches!(resolved, Err(CoreError::InvalidCommand { .. })));
    }
}
