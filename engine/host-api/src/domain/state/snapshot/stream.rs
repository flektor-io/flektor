//! Durable bookkeeping for stream-control runs.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamRunPhase {
    #[default]
    Active,
    Draining,
    Finishing,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamWindowStatus {
    #[default]
    Pending,
    Running,
    Committed,
    AckPending,
    Failed,
}

/// One bounded window retained until its source partition checkpoint is acknowledged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamWindowState {
    /// Serialized `StreamWindow` contract. It contains only bounded metadata and an opaque ref.
    pub window: Value,
    #[serde(default)]
    pub status: StreamWindowStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Value>,
    #[serde(default)]
    pub attempts: u32,
    /// Number of destination commit reservations, separate from worker replays/rate deferrals.
    #[serde(default)]
    pub destination_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default)]
    pub manifest_included: bool,
}

/// The last contiguous sequence acknowledged for one source partition.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamPartitionCheckpoint {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acknowledged_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_after: Option<String>,
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

/// Parent-owned stream state. Payload bytes never enter this snapshot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamRunState {
    pub control_id: String,
    pub parent_node: String,
    #[serde(default)]
    pub parent_invocation_id: String,
    /// Versioned, validated stream plan and provider configuration.
    pub configuration: Value,
    /// Host- and provider-resolved ceilings frozen for this run.
    #[serde(default)]
    pub effective_limits: Value,
    #[serde(default)]
    pub phase: StreamRunPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_cursor: Option<String>,
    #[serde(default)]
    pub source_eof: bool,
    #[serde(default)]
    pub source_paused: bool,
    #[serde(default)]
    pub pause_requested: bool,
    #[serde(default)]
    pub cancel_requested: bool,
    #[serde(default)]
    pub pending_windows: BTreeMap<String, StreamWindowState>,
    #[serde(default)]
    pub partitions: BTreeMap<String, StreamPartitionCheckpoint>,
    #[serde(default)]
    pub windows_read: u64,
    #[serde(default)]
    pub windows_committed: u64,
    #[serde(default)]
    pub windows_acknowledged: u64,
    #[serde(default)]
    pub windows_retried: u64,
    #[serde(default)]
    pub windows_failed: u64,
    #[serde(default)]
    pub poll_generation: u64,
    #[serde(default)]
    pub source_read_attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_rate_window_started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub source_reads_in_rate_window: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_rate_window_started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub destination_commits_in_rate_window: u64,
    #[serde(default)]
    pub bytes_processed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_receipt: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}

impl StreamRunState {
    /// Whether this run still owns coordinator, window, and wake jobs of `node`.
    ///
    /// The parent node waits while its stream runs, so stores use this rule, and not the node
    /// status, to decide whether one of those jobs can be claimed.
    #[must_use]
    pub fn accepts_jobs_of(&self, node: &str) -> bool {
        self.parent_node == node
            && !self.cancel_requested
            && matches!(
                self.phase,
                StreamRunPhase::Active | StreamRunPhase::Draining | StreamRunPhase::Finishing
            )
    }
}

#[cfg(test)]
mod tests {
    use super::super::durable::ExecutionControl;
    use super::{StreamRunPhase, StreamRunState, StreamWindowState, StreamWindowStatus};
    use serde_json::{Value, json};

    #[test]
    fn old_execution_control_payloads_default_stream_runs_to_empty() {
        // Arrange
        let encoded = json!({ "pauseRequested": false, "tryRuns": {} });

        // Act
        let decoded: ExecutionControl =
            serde_json::from_value(encoded).expect("decode older control state");

        // Assert
        assert!(decoded.stream_runs.is_empty());
    }

    #[test]
    fn stream_state_keeps_only_bounded_window_metadata_and_receipts() {
        // Arrange
        let state = StreamRunState {
            control_id: "stream:test".into(),
            parent_node: "stream_node".into(),
            configuration: json!({ "schemaVersion": 1 }),
            phase: StreamRunPhase::Active,
            pending_windows: [(
                "delivery-1".into(),
                StreamWindowState {
                    window: json!({
                        "deliveryId": "delivery-1",
                        "payloadReference": "opaque:payload:1",
                        "byteCount": 1024
                    }),
                    status: StreamWindowStatus::Committed,
                    output_reference: Some("opaque:output:1".into()),
                    receipt: Some(json!({ "receiptId": "receipt-1" })),
                    ..StreamWindowState::default()
                },
            )]
            .into_iter()
            .collect(),
            ..StreamRunState::default()
        };

        // Act
        let encoded = serde_json::to_value(&state).expect("encode stream state");
        let decoded: StreamRunState =
            serde_json::from_value(encoded.clone()).expect("decode stream state");
        let encoded_text = encoded.to_string();

        // Assert
        assert_eq!(decoded, state);
        assert!(encoded_text.contains("opaque:payload:1"));
        assert!(!encoded_text.contains("rawPayload"));
        assert_eq!(
            encoded["pendingWindows"]["delivery-1"]["window"]["byteCount"],
            1024
        );
        assert_eq!(Value::String(decoded.control_id), "stream:test");
    }

    #[test]
    fn older_window_snapshots_default_destination_attempts() {
        // Arrange
        let encoded = json!({
            "window": {"deliveryId": "delivery-1"},
            "status": "running",
            "attempts": 2
        });

        // Act
        let decoded: StreamWindowState =
            serde_json::from_value(encoded).expect("decode old stream window");

        // Assert
        assert_eq!(decoded.attempts, 2);
        assert_eq!(decoded.destination_attempts, 0);
    }

    #[test]
    fn only_a_live_run_accepts_jobs_of_its_parent_node() {
        // Arrange
        let active = StreamRunState {
            parent_node: "stream".into(),
            phase: StreamRunPhase::Active,
            ..StreamRunState::default()
        };
        let cancelled = StreamRunState {
            cancel_requested: true,
            ..active.clone()
        };
        let completed = StreamRunState {
            phase: StreamRunPhase::Completed,
            ..active.clone()
        };

        // Act
        let accepted = [&active, &cancelled, &completed].map(|run| run.accepts_jobs_of("stream"));

        // Assert
        assert_eq!(accepted, [true, false, false]);
        assert!(!active.accepts_jobs_of("another"));
    }
}
