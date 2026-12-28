//! Shared, provider-neutral contracts for data connector identity, limits, errors, and secrets.

use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::future::{Future, poll_fn};
use std::io::{self, Write};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::plugins::api::neutral::capability::effect_key;
use crate::plugins::api::neutral::invocation::{
    CancellationContext, Invocation, OperatorError, SecretHandleResolver,
};
use crate::plugins::api::neutral::payload::{
    ConnectorErrorKind, PayloadRef, StreamingArtifactStore, UploadSession,
};

/// Stable code for a data operation that exceeded its deadline.
pub const DATA_TIMEOUT: &str = "DATA_TIMEOUT";
/// Stable code for a data operation cancelled by the Host.
pub const DATA_CANCELLED: &str = "DATA_CANCELLED";
/// Stable code for a data operation that conflicts with existing state.
pub const DATA_CONFLICT: &str = "DATA_CONFLICT";
/// Stable code for a data operation that exceeded a configured limit.
pub const DATA_LIMIT_EXCEEDED: &str = "DATA_LIMIT_EXCEEDED";
/// Stable code for unavailable or rejected data credentials.
pub const DATA_CREDENTIAL: &str = "DATA_CREDENTIAL";
/// Stable code for a temporary data provider failure.
pub const DATA_TRANSIENT: &str = "DATA_TRANSIENT";
/// Stable code for a data operation unsupported by the provider.
pub const DATA_UNSUPPORTED: &str = "DATA_UNSUPPORTED";
/// Stable code for an unclassified internal data provider failure.
pub const DATA_INTERNAL: &str = "DATA_INTERNAL";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Invocation id and retry-stable effect key for a data provider write.
pub struct WriteIdentity {
    /// Unique operator invocation identifier.
    pub invocation_id: String,
    /// Stable key used to deduplicate retries of the same effect.
    pub effect_key: String,
}

impl WriteIdentity {
    /// Derives the write identity from an invocation, connector namespace, and operation scope.
    pub fn from_invocation(
        invocation: &Invocation,
        connector_namespace: &str,
        operation_scope: &str,
    ) -> Result<Self, OperatorError> {
        if invocation.invocation_id.trim().is_empty()
            || invocation.idempotency_key.trim().is_empty()
            || connector_namespace.trim().is_empty()
            || operation_scope.trim().is_empty()
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        Ok(Self {
            invocation_id: invocation.invocation_id.clone(),
            effect_key: effect_key(
                "",
                connector_namespace,
                operation_scope,
                &invocation.idempotency_key,
            ),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Whether a data provider operation may be retried automatically.
#[non_exhaustive]
pub enum RetryPolicy {
    /// Retrying is not supported.
    None,
    /// Retrying is safe and may be performed automatically.
    Safe,
    /// Retrying may repeat an external effect and requires an explicit decision.
    Unsafe,
}

impl RetryPolicy {
    #[must_use]
    /// Reports whether this policy permits an automatic retry.
    pub const fn permits_automatic_retry(self) -> bool {
        matches!(self, Self::Safe)
    }

    #[must_use]
    /// Returns the stable serialized spelling of this retry policy.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Safe => "safe",
            Self::Unsafe => "unsafe",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Provider-neutral failure categories for data connector operations.
#[non_exhaustive]
pub enum DataErrorClass {
    /// The operation exceeded its deadline.
    Timeout,
    /// The Host cancelled the operation.
    Cancelled,
    /// Existing provider state conflicts with the operation.
    Conflict,
    /// The operation exceeded a configured resource or payload bound.
    LimitExceeded,
    /// A credential is missing, malformed, or rejected.
    Credential,
    /// A temporary provider or external-system failure occurred.
    Transient,
    /// The provider does not support the requested operation.
    Unsupported,
    /// An unexpected internal provider failure occurred.
    Internal,
}

impl DataErrorClass {
    /// All supported data error classes in stable declaration order.
    pub const ALL: [Self; 8] = [
        Self::Timeout,
        Self::Cancelled,
        Self::Conflict,
        Self::LimitExceeded,
        Self::Credential,
        Self::Transient,
        Self::Unsupported,
        Self::Internal,
    ];

    #[must_use]
    /// Returns the stable code associated with this error class.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Timeout => DATA_TIMEOUT,
            Self::Cancelled => DATA_CANCELLED,
            Self::Conflict => DATA_CONFLICT,
            Self::LimitExceeded => DATA_LIMIT_EXCEEDED,
            Self::Credential => DATA_CREDENTIAL,
            Self::Transient => DATA_TRANSIENT,
            Self::Unsupported => DATA_UNSUPPORTED,
            Self::Internal => DATA_INTERNAL,
        }
    }

    #[must_use]
    /// Maps this data error to the general connector error classification.
    pub const fn error_kind(self) -> ConnectorErrorKind {
        match self {
            Self::Timeout => ConnectorErrorKind::Timeout,
            Self::Cancelled => ConnectorErrorKind::Cancelled,
            Self::Conflict => ConnectorErrorKind::Conflict,
            Self::LimitExceeded | Self::Unsupported => ConnectorErrorKind::Validation,
            Self::Credential => ConnectorErrorKind::Authentication,
            Self::Transient => ConnectorErrorKind::Transient,
            Self::Internal => ConnectorErrorKind::Terminal,
        }
    }

    #[must_use]
    /// Maps a general connector error classification to a data error class.
    pub const fn from_error_kind(kind: &ConnectorErrorKind) -> Self {
        match kind {
            ConnectorErrorKind::Timeout => Self::Timeout,
            ConnectorErrorKind::Cancelled => Self::Cancelled,
            ConnectorErrorKind::Conflict => Self::Conflict,
            ConnectorErrorKind::Authentication | ConnectorErrorKind::Authorization => {
                Self::Credential
            }
            ConnectorErrorKind::RateLimited | ConnectorErrorKind::Transient => Self::Transient,
            ConnectorErrorKind::Validation | ConnectorErrorKind::Policy => Self::Unsupported,
            ConnectorErrorKind::Configuration
            | ConnectorErrorKind::NotFound
            | ConnectorErrorKind::Integrity
            | ConnectorErrorKind::Terminal => Self::Internal,
        }
    }

    #[must_use]
    /// Parses a stable data error code when it is recognized.
    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            DATA_TIMEOUT => Some(Self::Timeout),
            DATA_CANCELLED => Some(Self::Cancelled),
            DATA_CONFLICT => Some(Self::Conflict),
            DATA_LIMIT_EXCEEDED => Some(Self::LimitExceeded),
            DATA_CREDENTIAL => Some(Self::Credential),
            DATA_TRANSIENT => Some(Self::Transient),
            DATA_UNSUPPORTED => Some(Self::Unsupported),
            DATA_INTERNAL => Some(Self::Internal),
            _ => None,
        }
    }

    #[must_use]
    /// Preserves a known data code or derives a data class from the connector error kind.
    pub fn from_operator_error(error: &OperatorError) -> Self {
        Self::from_code(&error.code).unwrap_or_else(|| Self::from_error_kind(&error.kind))
    }

    #[must_use]
    /// Converts this class into a fixed-message operator error.
    pub fn into_operator_error(self) -> OperatorError {
        let message = match self {
            Self::Timeout => "data operation exceeded its deadline",
            Self::Cancelled => "data operation was cancelled",
            Self::Conflict => "data operation conflicted with existing state",
            Self::LimitExceeded => "data operation exceeded a configured limit",
            Self::Credential => "data operation could not use the configured credential",
            Self::Transient => "data provider is temporarily unavailable",
            Self::Unsupported => "data operation is unsupported by this provider",
            Self::Internal => "data provider failed internally",
        };
        OperatorError::new(self.code(), message).with_kind(self.error_kind())
    }

    /// Replaces provider details with a fixed safe message for this error class.
    pub fn redact(error: OperatorError) -> OperatorError {
        if error.code == DATA_LIMIT_EXCEEDED && error.kind == ConnectorErrorKind::RateLimited {
            return OperatorError::new(
                DATA_LIMIT_EXCEEDED,
                "data provider capacity is temporarily exhausted",
            )
            .with_kind(ConnectorErrorKind::RateLimited);
        }
        Self::from_operator_error(&error).into_operator_error()
    }
}

/// Runs one provider operation while observing invocation cancellation and a deadline.
pub struct DataProviderCall;

impl DataProviderCall {
    /// Selects among operation completion, cancellation, and deadline, redacting provider errors.
    pub async fn run<F, D, T>(
        cancellation: &CancellationContext,
        deadline: D,
        operation: F,
    ) -> Result<T, OperatorError>
    where
        F: Future<Output = Result<T, OperatorError>>,
        D: Future<Output = ()>,
    {
        let mut cancellation = pin!(cancellation.cancelled());
        let mut deadline = pin!(deadline);
        let mut operation = pin!(operation);
        poll_fn(|context| {
            if let Poll::Ready(result) = operation.as_mut().poll(context) {
                return Poll::Ready(result.map_err(DataErrorClass::redact));
            }
            if cancellation.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(DataErrorClass::Cancelled.into_operator_error()));
            }
            if deadline.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(DataErrorClass::Timeout.into_operator_error()));
            }
            Poll::Pending
        })
        .await
    }
}

/// Test helper that detects whether a sentinel value appears in a diagnostic.
pub struct RedactionProbe<'a> {
    sentinel: &'a str,
}

impl<'a> RedactionProbe<'a> {
    #[must_use]
    /// Creates a probe for a value that must not leak into diagnostics.
    pub const fn new(sentinel: &'a str) -> Self {
        Self { sentinel }
    }

    #[must_use]
    /// Reports whether a diagnostic contains the configured sentinel.
    pub fn detects_leak(&self, diagnostic: &str) -> bool {
        !self.sentinel.is_empty() && diagnostic.contains(self.sentinel)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Row, byte, cursor, and buffer limits shared by a data provider invocation.
pub struct DataProviderLimits {
    /// Maximum rows accepted by one operation.
    pub max_rows: usize,
    /// Maximum aggregate payload bytes accepted by one operation.
    pub max_bytes: usize,
    /// Maximum simultaneous cursors for one invocation.
    pub max_open_cursors: usize,
    /// Maximum simultaneous bounded buffers for one invocation.
    pub max_buffers: usize,
}

impl DataProviderLimits {
    /// Default rows, bytes, cursor, and buffer limits for data operations.
    pub const DEFAULT: Self = Self {
        max_rows: 100_000,
        max_bytes: 64 * 1024 * 1024,
        max_open_cursors: 8,
        max_buffers: 8,
    };

    /// Rejects zero-valued limits and returns the validated limits.
    pub fn validate(self) -> Result<Self, OperatorError> {
        if self.max_rows == 0
            || self.max_bytes == 0
            || self.max_open_cursors == 0
            || self.max_buffers == 0
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(self)
    }

    /// Serializes `value` to JSON while enforcing `max_bytes` without an intermediate buffer.
    pub fn validate_payload(value: &Value, max_bytes: usize) -> Result<usize, OperatorError> {
        let mut counter = JsonPayloadCounter::new(max_bytes);
        serde_json::to_writer(&mut counter, value)
            .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
        Ok(counter.bytes())
    }
}

impl Default for DataProviderLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

struct JsonPayloadCounter {
    bytes: usize,
    max_bytes: usize,
}

impl JsonPayloadCounter {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes: 0,
            max_bytes,
        }
    }

    fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Write for JsonPayloadCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let Some(bytes) = self.bytes.checked_add(buffer.len()) else {
            return Err(io::Error::other("payload exceeds byte limit"));
        };
        if bytes > self.max_bytes {
            return Err(io::Error::other("payload exceeds byte limit"));
        }
        self.bytes = bytes;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Counts cursors and buffers shared by concurrent operations within one invocation.
///
/// Shared atomic counters let each owned permit release its reservation when an async operation
/// is cancelled or dropped, without keeping a borrow of the provider budget across an await.
#[derive(Clone, Default)]
pub struct DataProviderBudget {
    open_cursors: Arc<AtomicUsize>,
    buffers: Arc<AtomicUsize>,
    limits: DataProviderLimits,
}

impl Debug for DataProviderBudget {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("DataProviderBudget")
            .field("limits", &self.limits)
            .field("open_cursors", &self.open_cursors.load(Ordering::Acquire))
            .field("buffers", &self.buffers.load(Ordering::Acquire))
            .finish()
    }
}

impl DataProviderBudget {
    /// Creates shared concurrency counters after validating their limits.
    pub fn new(limits: DataProviderLimits) -> Result<Self, OperatorError> {
        Ok(Self {
            open_cursors: Arc::new(AtomicUsize::new(0)),
            buffers: Arc::new(AtomicUsize::new(0)),
            limits: limits.validate()?,
        })
    }

    /// Acquires one cursor slot, released when the returned permit is dropped.
    pub fn acquire_cursor(&self) -> Result<DataProviderPermit, OperatorError> {
        Self::acquire(Arc::clone(&self.open_cursors), self.limits.max_open_cursors)
    }

    /// Acquires one buffer slot, released when the returned permit is dropped.
    pub fn acquire_buffer(&self) -> Result<DataProviderPermit, OperatorError> {
        Self::acquire(Arc::clone(&self.buffers), self.limits.max_buffers)
    }

    fn acquire(
        active: Arc<AtomicUsize>,
        maximum: usize,
    ) -> Result<DataProviderPermit, OperatorError> {
        let mut current = active.load(Ordering::Acquire);
        loop {
            if current >= maximum {
                return Err(DataErrorClass::LimitExceeded.into_operator_error());
            }
            match active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(DataProviderPermit { active }),
                Err(observed) => current = observed,
            }
        }
    }
}

#[derive(Debug)]
/// Owned reservation that releases one provider budget slot when dropped.
pub struct DataProviderPermit {
    active: Arc<AtomicUsize>,
}

impl Drop for DataProviderPermit {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Default)]
/// Counts rows and bytes and optionally streams bounded output into an artifact.
pub struct BoundedResult {
    limits: DataProviderLimits,
    rows: usize,
    bytes: usize,
    partial_upload: Option<UploadSession>,
}

impl BoundedResult {
    /// Creates an empty result accumulator with validated limits.
    pub fn new(limits: DataProviderLimits) -> Result<Self, OperatorError> {
        Ok(Self {
            limits: limits.validate()?,
            rows: 0,
            bytes: 0,
            partial_upload: None,
        })
    }

    /// Starts an artifact upload for the rows accumulated by this result.
    pub async fn begin_artifact(
        &mut self,
        store: &dyn StreamingArtifactStore,
        media_type: Option<String>,
    ) -> Result<(), OperatorError> {
        if self.partial_upload.is_some() {
            return Err(DataErrorClass::Conflict.into_operator_error());
        }
        self.partial_upload = Some(
            store
                .begin_upload(media_type, None)
                .await
                .map_err(DataErrorClass::redact)?,
        );
        Ok(())
    }

    /// Adds one row if it fits the configured row and byte bounds.
    pub async fn push_row(
        &mut self,
        store: &dyn StreamingArtifactStore,
        row: &[u8],
    ) -> Result<(), OperatorError> {
        let Some(next_rows) = self.rows.checked_add(1) else {
            return self.fail_limit(store).await;
        };
        let Some(next_bytes) = self.bytes.checked_add(row.len()) else {
            return self.fail_limit(store).await;
        };
        if next_rows > self.limits.max_rows || next_bytes > self.limits.max_bytes {
            return self.fail_limit(store).await;
        }
        if let Some(session) = &self.partial_upload
            && let Err(error) = store.write_part(session, row).await
        {
            let _ = self.abort_partial(store).await;
            return Err(DataErrorClass::redact(error));
        }
        self.rows = next_rows;
        self.bytes = next_bytes;
        Ok(())
    }

    /// Completes the artifact upload and returns its validated payload reference.
    pub async fn finish_artifact(
        mut self,
        store: &dyn StreamingArtifactStore,
    ) -> Result<PayloadRef, OperatorError> {
        let session = self
            .partial_upload
            .take()
            .ok_or_else(|| DataErrorClass::Conflict.into_operator_error())?;
        match store.finish_upload(&session, None).await {
            Ok(payload) => Ok(payload),
            Err(error) => {
                let _ = store.abort_upload(&session).await;
                Err(DataErrorClass::redact(error))
            }
        }
    }

    /// Aborts an unfinished artifact upload, if one exists.
    pub async fn abort_partial(
        &mut self,
        store: &dyn StreamingArtifactStore,
    ) -> Result<(), OperatorError> {
        if let Some(session) = self.partial_upload.take() {
            store
                .abort_upload(&session)
                .await
                .map_err(DataErrorClass::redact)?;
        }
        Ok(())
    }

    async fn fail_limit(
        &mut self,
        store: &dyn StreamingArtifactStore,
    ) -> Result<(), OperatorError> {
        let cleanup_succeeded = self.abort_partial(store).await.is_ok();
        let mut error = DataErrorClass::LimitExceeded.into_operator_error();
        if !cleanup_succeeded {
            error
                .details
                .insert("partialArtifactCleanupFailed".into(), Value::Bool(true));
        }
        Err(error)
    }

    #[must_use]
    /// Returns the number of accepted rows.
    pub const fn row_count(&self) -> usize {
        self.rows
    }

    #[must_use]
    /// Returns the number of accepted row bytes.
    pub const fn byte_count(&self) -> usize {
        self.bytes
    }
}

/// Opaque reference to a provider credential stored by the Host.
pub struct SecretHandle(String);

impl SecretHandle {
    /// Parses a handle using the `@secret.` prefix and bounded identifier alphabet.
    pub fn parse(value: &str) -> Result<Self, OperatorError> {
        let Some(name) = value.strip_prefix("@secret.") else {
            return Err(DataErrorClass::Credential.into_operator_error());
        };
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
            || name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
        {
            return Err(DataErrorClass::Credential.into_operator_error());
        }
        Ok(Self(value.to_owned()))
    }

    /// Resolves this handle and converts resolver failures to a redacted credential error.
    pub fn resolve(&self, resolver: &dyn SecretHandleResolver) -> Result<Vec<u8>, OperatorError> {
        resolver
            .resolve(&self.0)
            .map_err(|_| DataErrorClass::Credential.into_operator_error())
    }
}

impl Debug for SecretHandle {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("SecretHandle([redacted])")
    }
}

#[cfg(test)]
#[path = "data_provider_support_tests.rs"]
mod tests;
