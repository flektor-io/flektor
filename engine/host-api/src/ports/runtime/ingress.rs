//! Batch buffering and runtime event-source ingress contracts.

use std::collections::BTreeSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

use crate::domain::context::{NodeContext, Principal, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::runtime::{AdminCommandId, QuarantineState};
use crate::domain::utils::Component;
use crate::domain::workflow::{
    ClosedBatch, SourceBinding, SourceBindingRecord, SourceBindingRef, SourceBindingStatus,
};
use crate::ports::execution::EventEnvelope;
#[allow(unused_imports)]
use crate::ports::runtime::cache::{duration_millis, duration_millis_option};
use crate::telemetry::DecisionTraceEvent;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchBufferRequest {
    pub scope: ProductScope,
    pub trigger_id: String,
    pub key: String,
    pub event_id: String,
    pub payload: Value,
}

impl BatchBufferRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate(&self.trigger_id, "trigger id")?;
        if !self.key.is_empty() {
            Component::validate(&self.key, "batch key")?;
        }
        Component::validate(&self.event_id, "batch event id")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum BatchBufferAdmission {
    Duplicate,
    Buffered,
    Closed { batch: ClosedBatch },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DueBatch {
    pub scope: ProductScope,
    pub batch: ClosedBatch,
}

#[async_trait]
pub trait BatchBufferPort: Send + Sync {
    async fn admit(
        &self,
        context: &NodeContext,
        request: BatchBufferRequest,
    ) -> Result<BatchBufferAdmission, CoreError>;

    async fn close_due(
        &self,
        context: &NodeContext,
        now: DateTime<Utc>,
    ) -> Result<Vec<DueBatch>, CoreError>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngressEnvelope {
    pub source_id: String,
    pub partition_key: String,
    pub sequence: u64,
    pub event: EventEnvelope,
    pub delivery_id: String,
}

impl IngressEnvelope {
    pub fn new(
        source_id: impl Into<String>,
        partition_key: impl Into<String>,
        sequence: u64,
        event: EventEnvelope,
    ) -> Result<Self, IngressError> {
        let mut envelope = Self {
            source_id: source_id.into(),
            partition_key: partition_key.into(),
            sequence,
            event,
            delivery_id: String::new(),
        };
        envelope.delivery_id = envelope.derived_delivery_id()?;
        Ok(envelope)
    }

    pub fn derived_delivery_id(&self) -> Result<String, IngressError> {
        // Encode the u64 cursor as decimal text so even its full range has one
        // exact representation in every language participating in the digest.
        let identity = (
            &self.source_id,
            &self.partition_key,
            self.sequence.to_string(),
        );
        Component::fingerprint(&identity).map_err(|_| IngressError::Invalid)
    }

    /// Sets a canonical SHA-256 delivery identity supplied by an external source adapter.
    pub fn with_delivery_id(
        mut self,
        delivery_id: impl Into<String>,
    ) -> Result<Self, IngressError> {
        let delivery_id = delivery_id.into();
        if !Self::is_canonical_delivery_id(&delivery_id) {
            return Err(IngressError::Invalid);
        }
        self.delivery_id = delivery_id;
        Ok(self)
    }

    pub fn has_external_delivery_id(&self) -> Result<bool, IngressError> {
        Ok(!self.delivery_id.is_empty() && self.delivery_id != self.derived_delivery_id()?)
    }

    pub fn effective_delivery_id(&self) -> Result<String, IngressError> {
        self.validate()?;
        if self.delivery_id.is_empty() {
            return self.derived_delivery_id();
        }
        Ok(self.delivery_id.clone())
    }

    pub fn validate(&self) -> Result<(), IngressError> {
        if self.source_id.trim().is_empty()
            || self.partition_key.trim().is_empty()
            || self.event.event_type.trim().is_empty()
        {
            return Err(IngressError::Invalid);
        }
        if !self.delivery_id.is_empty()
            && self.delivery_id != self.derived_delivery_id()?
            && !Self::is_canonical_delivery_id(&self.delivery_id)
        {
            return Err(IngressError::Invalid);
        }
        Ok(())
    }

    fn is_canonical_delivery_id(delivery_id: &str) -> bool {
        delivery_id.strip_prefix("sha256:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{IngressEnvelope, IngressError};
    use crate::ports::EventEnvelope;

    #[test]
    fn external_delivery_identity_requires_lowercase_sha256_hex() {
        // Arrange
        let envelope = IngressEnvelope::new(
            "urn:orders",
            "binding-1",
            0,
            EventEnvelope {
                event_type: "order.created".into(),
                ..EventEnvelope::default()
            },
        )
        .expect("test ingress identity");
        let uppercase = format!("sha256:{}", "A".repeat(64));

        // Act
        let result = envelope.with_delivery_id(uppercase);

        // Assert
        assert!(matches!(result, Err(IngressError::Invalid)));
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestReceipt {
    pub delivery_id: String,
    pub duplicate: bool,
    pub delivered_waits: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IngressError {
    #[error("source binding was not found")]
    BindingNotFound,
    #[error("source binding is disabled")]
    BindingDisabled,
    #[error("source message is a duplicate")]
    Duplicate,
    #[error("source message is invalid")]
    Invalid,
    #[error("source identity was reused with a different event digest")]
    DigestConflict,
    #[error("source ingress is unavailable")]
    Unavailable,
}

impl IngressError {
    pub const fn code(self) -> &'static str {
        match self {
            Self::BindingNotFound => "SOURCE_BINDING_NOT_FOUND",
            Self::BindingDisabled => "SOURCE_BINDING_DISABLED",
            Self::Duplicate => "DUPLICATE",
            Self::Invalid => "INVALID_INPUT",
            Self::DigestConflict => "SOURCE_DIGEST_CONFLICT",
            Self::Unavailable => "SOURCE_UNAVAILABLE",
        }
    }
}

pub const MAX_QUARANTINED_INGRESS_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IngressPoisonCode {
    InvalidEnvelope,
    SchemaMismatch,
    PayloadTooLarge,
    DigestConflict,
    Undecodable,
}

impl IngressPoisonCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidEnvelope => "INVALID_ENVELOPE",
            Self::SchemaMismatch => "SCHEMA_MISMATCH",
            Self::PayloadTooLarge => "PAYLOAD_TOO_LARGE",
            Self::DigestConflict => "DIGEST_CONFLICT",
            Self::Undecodable => "UNDECODABLE",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantinedIngress {
    pub binding: SourceBindingRef,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub code: IngressPoisonCode,
    pub payload: Vec<u8>,
}

impl QuarantinedIngress {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.binding.validate()?;
        if self.topic.trim().is_empty()
            || self.topic.len() > 249
            || self.partition < 0
            || self.offset < 0
            || self.payload.len() > MAX_QUARANTINED_INGRESS_PAYLOAD_BYTES
        {
            return Err(CoreError::InvalidCommand {
                reason: "quarantined ingress metadata is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuarantineReceipt {
    pub quarantine_id: String,
    pub duplicate: bool,
    pub payload_expires_at: DateTime<Utc>,
}

#[async_trait]
pub trait QuarantinePort: Send + Sync {
    async fn quarantine(&self, request: QuarantinedIngress)
    -> Result<QuarantineReceipt, CoreError>;

    async fn expire_payloads(&self, limit: usize) -> Result<u64, CoreError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineReprocessRequest {
    pub tenant_id: String,
    pub quarantine_ids: Vec<String>,
    pub command_id: AdminCommandId,
    pub expected_state: QuarantineState,
    pub expected_revision: u64,
    pub actor: Principal,
}

impl QuarantineReprocessRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.tenant_id.trim().is_empty()
            || self.tenant_id.len() > 256
            || self.quarantine_ids.is_empty()
            || self.quarantine_ids.len() > 100
            || self.actor.subject.trim().is_empty()
            || matches!(
                self.expected_state,
                QuarantineState::Processing | QuarantineState::Reprocessed
            )
        {
            return Err(CoreError::InvalidCommand {
                reason: "quarantine reprocess request is invalid".into(),
            });
        }
        self.command_id.validate()?;
        let mut unique_ids = BTreeSet::new();
        if self
            .quarantine_ids
            .iter()
            .any(|id| !Component::is_valid_id(id) || !unique_ids.insert(id))
        {
            return Err(CoreError::InvalidCommand {
                reason: "quarantine reprocess request is invalid".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineReprocessItemResult {
    pub quarantine_id: String,
    pub state: QuarantineState,
    pub failure_code: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineReprocessReceipt {
    pub revision: u64,
    pub items: Vec<QuarantineReprocessItemResult>,
}

#[async_trait]
pub trait QuarantineReprocessPort: Send + Sync {
    async fn reprocess(
        &self,
        request: QuarantineReprocessRequest,
    ) -> Result<QuarantineReprocessReceipt, CoreError>;
}

/// Largest page that a quarantine listing returns.
pub const MAX_QUARANTINE_LIST_PAGE_SIZE: u32 = 100;

/// Selects a page of the quarantine records of one tenant, ordered by identifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantineListRequest {
    pub tenant_id: String,
    pub state: Option<QuarantineState>,
    pub page_size: u32,
    /// Returns only the records after this identifier.
    pub after: Option<String>,
}

impl QuarantineListRequest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.tenant_id.trim().is_empty()
            || self.tenant_id.len() > 256
            || self.page_size == 0
            || self.page_size > MAX_QUARANTINE_LIST_PAGE_SIZE
            || self
                .after
                .as_deref()
                .is_some_and(|id| !Component::is_valid_id(id))
        {
            return Err(CoreError::InvalidCommand {
                reason: "quarantine list request is invalid".into(),
            });
        }
        Ok(())
    }
}

/// The metadata of a quarantine record. It never carries the payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuarantinedIngressSummary {
    pub quarantine_id: String,
    pub binding: SourceBindingRef,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub poison_code: String,
    pub payload_size: u64,
    /// The payload is removed when its retention ends, and then it cannot be reprocessed.
    pub payload_available: bool,
    pub state: QuarantineState,
    /// The value that a reprocess command states as its expected revision.
    pub revision: u64,
    pub failure_code: Option<String>,
    pub quarantined_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QuarantinePage {
    pub items: Vec<QuarantinedIngressSummary>,
    pub next_after: Option<String>,
}

/// The quarantine of a durable Host: intake, listing, expiry, and reprocessing.
#[async_trait]
pub trait QuarantineStorePort: QuarantinePort + QuarantineReprocessPort {
    async fn list(&self, request: QuarantineListRequest) -> Result<QuarantinePage, CoreError>;

    /// Gives the store the event source that reprocessing delivers to. The Host calls it once,
    /// after it has composed its event source. Later calls have no effect.
    fn bind_event_source(&self, source: Arc<dyn RuntimeEventSource>);
}

#[async_trait]
pub trait RuntimeEventSource: Send + Sync {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError>;

    async fn deliver_closed_batch(
        &self,
        context: &NodeContext,
        delivery: DueBatch,
    ) -> Result<IngestReceipt, IngressError> {
        let _ = (context, delivery);
        Err(IngressError::Unavailable)
    }
}

#[async_trait]
pub trait SourceBindingRegistryPort: Send + Sync {
    async fn register(
        &self,
        context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError>;

    async fn lookup(
        &self,
        context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError>;

    async fn lookup_record(
        &self,
        context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        self.lookup(context, binding)
            .await
            .map(|record| record.map(SourceBindingRecord::new))
    }

    async fn set_status(
        &self,
        _context: &NodeContext,
        _binding: &SourceBindingRef,
        _status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "SourceBinding status".into(),
        })
    }

    async fn active_bindings(&self, context: &NodeContext)
    -> Result<Vec<SourceBinding>, CoreError>;
}

#[async_trait]
pub trait DecisionTracePort: Send + Sync {
    async fn emit(&self, context: &NodeContext, event: DecisionTraceEvent)
    -> Result<(), CoreError>;
}
