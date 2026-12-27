use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
const MAX_LABELS: usize = 8;
const MAX_LABEL_BYTES: usize = 128;
const ALLOWED_LABELS: [&str; 3] = ["provider", "mode", "health"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueState {
    Ready,
    Delayed,
    Claimed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricSupport {
    Supported,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueMetric<T> {
    pub support: MetricSupport,
    pub value: Option<T>,
}

impl<T> QueueMetric<T> {
    pub fn supported(value: T) -> Self {
        Self {
            support: MetricSupport::Supported,
            value: Some(value),
        }
    }

    pub fn unsupported() -> Self {
        Self {
            support: MetricSupport::Unsupported,
            value: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueStateObservation {
    pub state: QueueState,
    pub depth: u64,
    pub bytes: QueueMetric<u64>,
    pub oldest_age_seconds: QueueMetric<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueHealthStatus {
    Healthy,
    Stale,
    Unavailable,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueHealth {
    pub provider: String,
    pub status: QueueHealthStatus,
    pub ok: bool,
    pub latency_ms: Option<u64>,
    pub last_success_at: Option<DateTime<Utc>>,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueObservationSnapshot {
    pub queue: String,
    pub provider: String,
    pub observed_at: DateTime<Utc>,
    pub freshness_seconds: u64,
    pub states: Vec<QueueStateObservation>,
    pub health: QueueHealth,
    pub labels: BTreeMap<String, String>,
}

/// Bounded product-owned durable outbox labels used in metrics and readiness diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurableOutboxKind {
    /// Retained for source and serialized compatibility; PostgreSQL no longer emits this kind.
    Execution,
    Job,
    EntityCommand,
    BlobUpload,
    PromiseWake,
    FlowControlRelease,
}

impl DurableOutboxKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Execution => "execution",
            Self::Job => "job",
            Self::EntityCommand => "entity_command",
            Self::BlobUpload => "blob_upload",
            Self::PromiseWake => "promise_wake",
            Self::FlowControlRelease => "flow_control_release",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "execution" => Some(Self::Execution),
            "job" => Some(Self::Job),
            "entity_command" => Some(Self::EntityCommand),
            "blob_upload" => Some(Self::BlobUpload),
            "promise_wake" => Some(Self::PromiseWake),
            "flow_control_release" => Some(Self::FlowControlRelease),
            _ => None,
        }
    }
}

/// Aggregate backlog for one durable outbox, labeled only by its bounded product-owned kind.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableOutboxObservation {
    pub kind: DurableOutboxKind,
    pub pending: u64,
    pub oldest_age_seconds: Option<u64>,
}

impl QueueObservationSnapshot {
    /// Selects the backlog that Host readiness and runtime admission assess: its kind and its age
    /// in milliseconds.
    ///
    /// The oldest durable outbox with pending items and a known age wins; the last one wins a tie.
    /// Without one, the first delayed state holding work supplies the age as a job backlog. An
    /// unknown age stays `None`, which is not a measurement of a fresh item. The conversion to
    /// milliseconds saturates.
    #[doc(hidden)]
    #[must_use]
    pub fn oldest_backlog_age_ms(
        &self,
        durable_outboxes: &[DurableOutboxObservation],
    ) -> (DurableOutboxKind, Option<u64>) {
        let (kind, age_seconds) = durable_outboxes
            .iter()
            .filter(|outbox| outbox.pending > 0)
            .filter_map(|outbox| outbox.oldest_age_seconds.map(|age| (outbox.kind, age)))
            .max_by_key(|(_, age)| *age)
            .map(|(kind, age)| (kind, Some(age)))
            .unwrap_or_else(|| {
                let delayed = self
                    .states
                    .iter()
                    .find(|state| state.state == QueueState::Delayed && state.depth > 0)
                    .and_then(|state| state.oldest_age_seconds.value);
                (DurableOutboxKind::Job, delayed)
            });
        (kind, age_seconds.map(|age| age.saturating_mul(1_000)))
    }

    pub fn validate_labels(&self) -> Result<(), CoreError> {
        if self.labels.len() > MAX_LABELS
            || self.labels.iter().any(|(key, value)| {
                key.is_empty()
                    || key.len() > MAX_LABEL_BYTES
                    || value.len() > MAX_LABEL_BYTES
                    || !ALLOWED_LABELS.contains(&key.as_str())
            })
        {
            return Err(CoreError::InvalidCommand {
                reason: "queue observation labels exceed the bounded cardinality contract".into(),
            });
        }
        if self.freshness_seconds > 300 {
            return Err(CoreError::InvalidCommand {
                reason: "queue observation freshness exceeds the bounded contract".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
pub trait QueueObservationPort: Send + Sync {
    async fn observe_queue(
        &self,
        context: &NodeContext,
        queue: &str,
    ) -> Result<QueueObservationSnapshot, CoreError>;

    async fn deep_health(
        &self,
        context: &NodeContext,
        queue: &str,
    ) -> Result<QueueHealth, CoreError>;

    /// Returns aggregate backlog observations for durable outboxes owned by the provider.
    async fn observe_durable_outboxes(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<DurableOutboxObservation>, CoreError> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use crate::ports::queue_observation::{
        BTreeMap, DurableOutboxKind, QueueHealth, QueueHealthStatus, QueueMetric,
        QueueObservationSnapshot, Utc,
    };

    #[test]
    fn an_unsupported_metric_has_no_value_and_wide_labels_are_rejected() {
        // Arrange
        let unsupported = QueueMetric::<u64>::unsupported();
        let snapshot = QueueObservationSnapshot {
            queue: "orders".into(),
            provider: "memory".into(),
            observed_at: Utc::now(),
            freshness_seconds: 0,
            states: Vec::new(),
            health: QueueHealth {
                provider: "memory".into(),
                status: QueueHealthStatus::Unknown,
                ok: false,
                latency_ms: None,
                last_success_at: None,
                reason: "not probed".into(),
            },
            labels: BTreeMap::from([("queue".into(), "orders".into())]),
        };

        // Act
        let labels = snapshot.validate_labels();

        // Assert
        assert_eq!(unsupported.value, None);
        assert!(labels.is_err());
    }

    #[test]
    fn durable_outbox_labels_have_a_bounded_round_trip_set() {
        // Arrange
        let labels = [
            DurableOutboxKind::Execution,
            DurableOutboxKind::Job,
            DurableOutboxKind::EntityCommand,
            DurableOutboxKind::BlobUpload,
            DurableOutboxKind::PromiseWake,
            DurableOutboxKind::FlowControlRelease,
        ];

        // Act
        let parsed = labels
            .map(DurableOutboxKind::as_str)
            .map(DurableOutboxKind::parse);

        // Assert
        assert_eq!(parsed, labels.map(Some));
        assert_eq!(DurableOutboxKind::parse("tenant-owned-outbox"), None);
    }
}
