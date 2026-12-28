//! Event envelopes, delivery policy, and outbox messages.

use crate::domain::context::{ExecutionRef, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::runtime::TraceContext;
use crate::domain::state::{Job, JobKind};
use crate::domain::utils::JsonMap;
use crate::ports::RuntimeEvent;
use crate::ports::execution::models::ExecutionDelta;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventEnvelope {
    pub event_type: String,
    #[serde(default)]
    pub payload: JsonMap,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub event_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<ProductScope>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correlation_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurred_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<TraceContext>,
}

impl EventEnvelope {
    pub fn new(event_type: impl Into<String>, payload: JsonMap) -> Self {
        Self {
            event_type: event_type.into(),
            payload,
            ..Self::default()
        }
    }

    pub fn name(&self) -> &str {
        &self.event_type
    }

    pub fn correlation_digest(&self) -> String {
        ExecutionDelta::correlation_digest(
            self.scope.as_ref(),
            &self.event_type,
            &self.correlation_key,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishEventIntent {
    pub destination: String,
    pub event_type: String,
    pub payload: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Value>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub event_id: String,
    pub effect_key: String,
    pub expires_at: DateTime<Utc>,
}

impl PublishEventIntent {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.destination.trim().is_empty()
            || self.event_type.trim().is_empty()
            || self.event_id.trim().is_empty()
            || self.effect_key.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "publication intent identity is incomplete".into(),
            });
        }
        if self
            .headers
            .keys()
            .any(|key| !matches!(key.as_str(), "source" | "subject" | "correlationid"))
        {
            return Err(CoreError::InvalidCommand {
                reason: "publication headers contain an unsupported key".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum OutboxMessage {
    Job { job: Job },
    PublishEvent { job: Job, event: PublishEventIntent },
}

impl OutboxMessage {
    pub fn job(job: Job) -> Self {
        Self::Job { job }
    }

    pub fn publish_event(job: Job, event: PublishEventIntent) -> Result<Self, CoreError> {
        event.validate()?;
        Ok(Self::PublishEvent { job, event })
    }

    pub fn into_job(self) -> Result<Job, CoreError> {
        match self {
            Self::Job { job } => Ok(job),
            Self::PublishEvent { mut job, event } => {
                event.validate()?;
                job.node.input = serde_json::to_value(event)
                    .map_err(|error| CoreError::InvalidCommand {
                        reason: error.to_string(),
                    })?
                    .as_object()
                    .cloned()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "publication intent is not an object".into(),
                    })?;
                job.kind = JobKind::PublishEvent;
                Ok(job)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseFlowControl {
    pub execution: ExecutionRef,
    pub transition_id: String,
}

impl ReleaseFlowControl {
    pub fn release_id(&self) -> String {
        let identity = format!(
            "flow-control-release:v1\0{}\0{}",
            self.execution.canonical(),
            self.transition_id
        );
        hex::encode(Sha256::digest(identity.as_bytes()))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlowControlReleaseStats {
    pub pending: usize,
    pub oldest_age: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventDeliveryStatus {
    #[default]
    Pending,
    Leased,
    Delivered,
    DeadLettered,
}

impl EventDeliveryStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Leased => "leased",
            Self::Delivered => "delivered",
            Self::DeadLettered => "dead_lettered",
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventDelivery {
    pub delivery_id: String,
    pub event: RuntimeEvent,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub status: EventDeliveryStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leased_until: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EventDeliveryPolicy {
    pub max_attempts: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
    pub lease_ms: u64,
    #[serde(
        default = "default_event_buffer_ttl_ms",
        skip_serializing_if = "is_default_event_buffer_ttl_ms"
    )]
    pub buffer_ttl_ms: u64,
}

impl Default for EventDeliveryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            base_delay_ms: 200,
            max_delay_ms: 30_000,
            lease_ms: 30_000,
            buffer_ttl_ms: 30_000,
        }
    }
}

fn default_event_buffer_ttl_ms() -> u64 {
    30_000
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_default_event_buffer_ttl_ms(value: &u64) -> bool {
    *value == default_event_buffer_ttl_ms()
}

impl EventDeliveryPolicy {
    pub fn backoff(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1).min(16);
        let scaled = self.base_delay_ms.saturating_mul(1u64 << exponent);
        Duration::from_millis(scaled.min(self.max_delay_ms))
    }

    pub fn exhausted(&self, attempt: u32) -> bool {
        attempt >= self.max_attempts
    }
}
