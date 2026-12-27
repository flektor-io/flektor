//! Startup limits owned by the runtime configuration registry and generic connector ceilings
//! approved by the Host connector catalog.
//!
//! Configured values can only move downward from each Host-approved maximum; the catalog also
//! supplies the fixed defaults and allowlisted fields.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::config::RuntimeConfigError;
pub use crate::contracts::ports::DEFAULT_DATAFRAME_MAX_THREADS;
use crate::contracts::ports::HOST_CONNECTOR_CEILING_DESCRIPTORS;
use crate::domain::workflow::MAX_TIMER_MS;
use crate::runtime_config_registry::ConfigRange;

pub const DEFAULT_MAX_CONCURRENT_STREAMS: u64 = 64;
pub const DEFAULT_MAX_BATCH_REQUESTS: u64 = 1_024;
pub const DEFAULT_MAX_REQUEST_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_MAX_CONTROL_PAGE_SIZE: u64 = 256;
pub const DEFAULT_MAX_INFLIGHT_MESSAGES_PER_WORKFLOW: u64 = 64;
pub const DEFAULT_MAX_INFLIGHT_MESSAGES_PER_SCOPE: u64 = 1_024;
pub const DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION: u64 = 128;
pub const DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS: u64 = 64;
pub const DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_SERVER_HTTP2_KEEPALIVE_S: u64 = 30;
pub const DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S: u64 = 10;
pub const DEFAULT_SERVER_TCP_KEEPALIVE_S: u64 = 60;
pub const DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS: u64 = 10_000;
pub const DEFAULT_SERVER_BODY_READ_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_MAX_RESULT_SESSIONS: u64 = 4_096;
pub const DEFAULT_MAX_CONTROL_RECEIPTS: u64 = 4_096;
pub const DEFAULT_MAX_NODE_TEST_SESSIONS: u64 = 4_096;
pub const DEFAULT_WATCH_POLL_INTERVAL_MS: u64 = 250;
pub const DEFAULT_TERMINAL_MONITOR_MAX_FAILURES: u64 = 5;
pub const DEFAULT_TERMINAL_MONITOR_RETRY_INITIAL_MS: u64 = 50;
pub const DEFAULT_TERMINAL_MONITOR_RETRY_MAX_MS: u64 = 1_000;
pub const DEFAULT_PROMISE_MAX_TTL_MS: u64 = 86_400_000;
pub const MAX_PROMISE_MAX_TTL_MS: u64 = MAX_TIMER_MS;
pub const DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION: u64 = 1_000;
pub const DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE: u64 = 100_000;
pub const DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES: u64 = 1_048_576;
pub const MAX_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES: u64 = 16_777_216;
pub const DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE: u64 = 100;
pub const MAX_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE: u64 = 100_000;
pub const DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS: u64 = 300_000;
pub const MAX_PROMISE_CALLBACK_MAX_DEADLINE_MS: u64 = 300_000;
pub const DEFAULT_SCHEDULE_BACKFILL_RANGE_MS: u64 = 2_678_400_000;
pub const MAX_SCHEDULE_BACKFILL_RANGE_MS: u64 = 2_678_400_000;
pub const DEFAULT_SCHEDULE_BACKFILL_OCCURRENCES: u64 = 100;
pub const MAX_SCHEDULE_BACKFILL_OCCURRENCES: u64 = 100;
pub const DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE: u64 = 1;
pub const MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE: u64 = 32;

pub const DEFAULT_CLOSE_TIMEOUT_MS: u64 = 30_000;
pub const MAX_CLOSE_TIMEOUT_MS: u64 = 300_000;

/// Time a Host or Worker waits for cancelled work to drain before it is aborted.
///
/// The maximum equals `loopback.maxStopDeadlineMs` in `limits.json`; an absent option selects the
/// previous fixed thirty-second deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CloseTimeout(Duration);

impl Default for CloseTimeout {
    fn default() -> Self {
        Self(Duration::from_millis(DEFAULT_CLOSE_TIMEOUT_MS))
    }
}

impl Serialize for CloseTimeout {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.as_millis())
    }
}

impl CloseTimeout {
    const RANGE: ConfigRange<u64> = ConfigRange::new(1, MAX_CLOSE_TIMEOUT_MS);

    pub fn from_optional_millis(millis: Option<u64>) -> Result<Self, RuntimeConfigError> {
        let Some(millis) = millis else {
            return Ok(Self::default());
        };
        Self::RANGE.check("closeTimeoutMs", millis)?;
        Ok(Self(Duration::from_millis(millis)))
    }

    #[must_use]
    pub const fn duration(self) -> Duration {
        self.0
    }

    #[must_use]
    pub fn as_millis(self) -> u64 {
        u64::try_from(self.0.as_millis()).unwrap_or(MAX_CLOSE_TIMEOUT_MS)
    }
}

/// Engine listener limits. Concurrent streams, batch size, and request bytes apply at startup;
/// the control page size reloads with the next control operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ServerLimitsConfig {
    pub max_engine_connections: u64,
    pub max_worker_connections: u64,
    pub max_control_connections: u64,
    pub max_admin_connections: u64,
    pub max_concurrent_streams: u64,
    pub concurrency_per_connection: u64,
    pub http2_max_concurrent_streams: u64,
    pub max_stream_chunk_bytes: u64,
    pub http2_keepalive_s: u64,
    pub http2_keepalive_timeout_s: u64,
    pub tcp_keepalive_s: u64,
    pub header_read_timeout_ms: u64,
    pub body_read_timeout_ms: u64,
    pub max_batch_requests: u64,
    pub max_request_bytes: u64,
    pub max_control_page_size: u64,
    pub max_inflight_messages_per_workflow: u64,
    pub max_inflight_messages_per_scope: u64,
}

impl Default for ServerLimitsConfig {
    fn default() -> Self {
        Self {
            max_engine_connections: 1_024,
            max_worker_connections: 1_024,
            max_control_connections: 1_024,
            max_admin_connections: 1_024,
            max_concurrent_streams: DEFAULT_MAX_CONCURRENT_STREAMS,
            concurrency_per_connection: DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION,
            http2_max_concurrent_streams: DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS,
            max_stream_chunk_bytes: DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES,
            http2_keepalive_s: DEFAULT_SERVER_HTTP2_KEEPALIVE_S,
            http2_keepalive_timeout_s: DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S,
            tcp_keepalive_s: DEFAULT_SERVER_TCP_KEEPALIVE_S,
            header_read_timeout_ms: DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS,
            body_read_timeout_ms: DEFAULT_SERVER_BODY_READ_TIMEOUT_MS,
            max_batch_requests: DEFAULT_MAX_BATCH_REQUESTS,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_control_page_size: DEFAULT_MAX_CONTROL_PAGE_SIZE,
            max_inflight_messages_per_workflow: DEFAULT_MAX_INFLIGHT_MESSAGES_PER_WORKFLOW,
            max_inflight_messages_per_scope: DEFAULT_MAX_INFLIGHT_MESSAGES_PER_SCOPE,
        }
    }
}

impl ServerLimitsConfig {
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        match path {
            "server.maxEngineConnections" => Some(self.max_engine_connections),
            "server.maxWorkerConnections" => Some(self.max_worker_connections),
            "server.maxControlConnections" => Some(self.max_control_connections),
            "server.maxAdminConnections" => Some(self.max_admin_connections),
            "server.maxConcurrentStreams" => Some(self.max_concurrent_streams),
            "server.concurrencyPerConnection" => Some(self.concurrency_per_connection),
            "server.http2MaxConcurrentStreams" => Some(self.http2_max_concurrent_streams),
            "server.maxStreamChunkBytes" => Some(self.max_stream_chunk_bytes),
            "server.http2KeepaliveS" => Some(self.http2_keepalive_s),
            "server.http2KeepaliveTimeoutS" => Some(self.http2_keepalive_timeout_s),
            "server.tcpKeepaliveS" => Some(self.tcp_keepalive_s),
            "server.headerReadTimeoutMs" => Some(self.header_read_timeout_ms),
            "server.bodyReadTimeoutMs" => Some(self.body_read_timeout_ms),
            "server.maxBatchRequests" => Some(self.max_batch_requests),
            "server.maxRequestBytes" => Some(self.max_request_bytes),
            "server.maxControlPageSize" => Some(self.max_control_page_size),
            "server.maxInflightMessagesPerWorkflow" => {
                Some(self.max_inflight_messages_per_workflow)
            }
            "server.maxInflightMessagesPerScope" => Some(self.max_inflight_messages_per_scope),
            _ => None,
        }
    }
}

/// Retry budget of the embedded host's terminal-result monitor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct TerminalMonitorConfig {
    pub max_failures: u64,
    pub retry_initial_ms: u64,
    pub retry_max_ms: u64,
}

impl Default for TerminalMonitorConfig {
    fn default() -> Self {
        Self {
            max_failures: DEFAULT_TERMINAL_MONITOR_MAX_FAILURES,
            retry_initial_ms: DEFAULT_TERMINAL_MONITOR_RETRY_INITIAL_MS,
            retry_max_ms: DEFAULT_TERMINAL_MONITOR_RETRY_MAX_MS,
        }
    }
}

/// In-memory session capacity of the embedded control host. Every field is startup-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct SessionLimitsConfig {
    pub max_result_sessions: u64,
    pub max_control_receipts: u64,
    pub max_node_test_sessions: u64,
    pub watch_poll_interval_ms: u64,
    pub terminal_monitor: TerminalMonitorConfig,
}

impl Default for SessionLimitsConfig {
    fn default() -> Self {
        Self {
            max_result_sessions: DEFAULT_MAX_RESULT_SESSIONS,
            max_control_receipts: DEFAULT_MAX_CONTROL_RECEIPTS,
            max_node_test_sessions: DEFAULT_MAX_NODE_TEST_SESSIONS,
            watch_poll_interval_ms: DEFAULT_WATCH_POLL_INTERVAL_MS,
            terminal_monitor: TerminalMonitorConfig::default(),
        }
    }
}

impl SessionLimitsConfig {
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        match path {
            "sessions.maxResultSessions" => Some(self.max_result_sessions),
            "sessions.maxControlReceipts" => Some(self.max_control_receipts),
            "sessions.maxNodeTestSessions" => Some(self.max_node_test_sessions),
            "sessions.watchPollIntervalMs" => Some(self.watch_poll_interval_ms),
            "sessions.terminalMonitor.maxFailures" => Some(self.terminal_monitor.max_failures),
            "sessions.terminalMonitor.retryInitialMs" => {
                Some(self.terminal_monitor.retry_initial_ms)
            }
            "sessions.terminalMonitor.retryMaxMs" => Some(self.terminal_monitor.retry_max_ms),
            _ => None,
        }
    }

    /// Rejects a retry budget whose initial delay is longer than its cap.
    #[must_use]
    pub fn retry_budget_is_ordered(&self) -> bool {
        self.terminal_monitor.retry_initial_ms <= self.terminal_monitor.retry_max_ms
    }
}

/// Startup-only limits for durable promise providers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct PromiseLimitsConfig {
    pub max_ttl_ms: u64,
    pub max_pending_per_execution: u64,
    pub max_pending_per_scope: u64,
    pub max_callback_payload_bytes: u64,
    pub max_callback_requests_per_minute: u64,
    pub max_callback_deadline_ms: u64,
}

impl Default for PromiseLimitsConfig {
    fn default() -> Self {
        Self {
            max_ttl_ms: DEFAULT_PROMISE_MAX_TTL_MS,
            max_pending_per_execution: DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION,
            max_pending_per_scope: DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
            max_callback_payload_bytes: DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES,
            max_callback_requests_per_minute: DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE,
            max_callback_deadline_ms: DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS,
        }
    }
}

impl PromiseLimitsConfig {
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        match path {
            "promises.maxTtlMs" => Some(self.max_ttl_ms),
            "promises.maxPendingPerExecution" => Some(self.max_pending_per_execution),
            "promises.maxPendingPerScope" => Some(self.max_pending_per_scope),
            "promises.maxCallbackPayloadBytes" => Some(self.max_callback_payload_bytes),
            "promises.maxCallbackRequestsPerMinute" => Some(self.max_callback_requests_per_minute),
            "promises.maxCallbackDeadlineMs" => Some(self.max_callback_deadline_ms),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ScheduleLimitsConfig {
    pub max_backfill_range_ms: u64,
    pub max_backfill_occurrences: u64,
    pub max_concurrent_backfills_per_scope: u64,
}

impl Default for ScheduleLimitsConfig {
    fn default() -> Self {
        Self {
            max_backfill_range_ms: DEFAULT_SCHEDULE_BACKFILL_RANGE_MS,
            max_backfill_occurrences: DEFAULT_SCHEDULE_BACKFILL_OCCURRENCES,
            max_concurrent_backfills_per_scope: DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE,
        }
    }
}

impl ScheduleLimitsConfig {
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        match path {
            "schedules.maxBackfillRangeMs" => Some(self.max_backfill_range_ms),
            "schedules.maxBackfillOccurrences" => Some(self.max_backfill_occurrences),
            "schedules.maxConcurrentBackfillsPerScope" => {
                Some(self.max_concurrent_backfills_per_scope)
            }
            _ => None,
        }
    }
}

/// Generic runtime values for connector-specific ceilings.
///
/// The Host catalog supplies the accepted keys, defaults, and hard bounds. This map keeps the
/// serialized `connectors.<id>.<field>` shape without encoding connector identities in Rust
/// fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ConnectorCeilingMap(BTreeMap<String, BTreeMap<String, u64>>);

impl Default for ConnectorCeilingMap {
    fn default() -> Self {
        let mut values = BTreeMap::<String, BTreeMap<String, u64>>::new();
        for descriptor in HOST_CONNECTOR_CEILING_DESCRIPTORS {
            let Some((connector_id, field)) = descriptor
                .path()
                .strip_prefix("connectors.")
                .and_then(|path| path.split_once('.'))
            else {
                continue;
            };
            values
                .entry(connector_id.to_owned())
                .or_default()
                .insert(field.to_owned(), descriptor.default());
        }
        Self(values)
    }
}

impl<'de> Deserialize<'de> for ConnectorCeilingMap {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let provided = BTreeMap::<String, BTreeMap<String, u64>>::deserialize(deserializer)?;
        let mut values = Self::default();
        for (connector_id, fields) in provided {
            let has_registered_connector =
                HOST_CONNECTOR_CEILING_DESCRIPTORS.iter().any(|descriptor| {
                    descriptor
                        .path()
                        .strip_prefix("connectors.")
                        .and_then(|path| path.split_once('.'))
                        .is_some_and(|(registered_id, _)| registered_id == connector_id)
                });
            if !has_registered_connector {
                return Err(D::Error::custom("unknown connector ceiling"));
            }
            for (field, value) in fields {
                let path = format!("connectors.{connector_id}.{field}");
                if !values.set(&path, value) {
                    return Err(D::Error::custom("unknown connector ceiling field"));
                }
            }
        }
        Ok(values)
    }
}

impl ConnectorCeilingMap {
    #[must_use]
    pub fn integer_at(&self, path: &str) -> Option<u64> {
        let (connector_id, field) = path.strip_prefix("connectors.")?.split_once('.')?;
        self.0.get(connector_id)?.get(field).copied()
    }

    /// Sets a registered ceiling, returning false for paths outside the connector registry.
    pub fn set(&mut self, path: &str, value: u64) -> bool {
        if !HOST_CONNECTOR_CEILING_DESCRIPTORS
            .iter()
            .any(|descriptor| descriptor.path() == path)
        {
            return false;
        }
        let Some((connector_id, field)) = path
            .strip_prefix("connectors.")
            .and_then(|path| path.split_once('.'))
        else {
            return false;
        };
        let Some(fields) = self.0.get_mut(connector_id) else {
            return false;
        };
        fields.insert(field.to_owned(), value);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CloseTimeout, DEFAULT_CLOSE_TIMEOUT_MS, DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS,
        DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES,
        DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE,
        DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION, DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE,
        DEFAULT_PROMISE_MAX_TTL_MS, MAX_CLOSE_TIMEOUT_MS, PromiseLimitsConfig,
    };

    #[test]
    fn close_timeout_defaults_to_thirty_seconds_when_absent() {
        // Arrange
        let absent = None;

        // Act
        let timeout = CloseTimeout::from_optional_millis(absent).expect("default");

        // Assert
        assert_eq!(timeout.as_millis(), DEFAULT_CLOSE_TIMEOUT_MS);
        assert_eq!(timeout, CloseTimeout::default());
    }

    #[test]
    fn close_timeout_accepts_the_extremes_and_rejects_values_outside_them() {
        // Arrange
        let accepted = [1, MAX_CLOSE_TIMEOUT_MS];
        let rejected = [0, MAX_CLOSE_TIMEOUT_MS + 1];

        // Act
        let accepted_results =
            accepted.map(|value| CloseTimeout::from_optional_millis(Some(value)));
        let rejected_results =
            rejected.map(|value| CloseTimeout::from_optional_millis(Some(value)));

        // Assert
        assert!(accepted_results.iter().all(Result::is_ok));
        for result in rejected_results {
            assert_eq!(
                result.expect_err("out of range").field(),
                Some("closeTimeoutMs")
            );
        }
    }

    #[test]
    fn promise_limits_config_exposes_the_registered_defaults() {
        // Arrange
        let limits = PromiseLimitsConfig::default();

        // Act
        let defaults = [
            limits.integer_at("promises.maxTtlMs"),
            limits.integer_at("promises.maxPendingPerExecution"),
            limits.integer_at("promises.maxPendingPerScope"),
            limits.integer_at("promises.maxCallbackPayloadBytes"),
            limits.integer_at("promises.maxCallbackRequestsPerMinute"),
            limits.integer_at("promises.maxCallbackDeadlineMs"),
        ];

        // Assert
        assert_eq!(
            defaults,
            [
                Some(DEFAULT_PROMISE_MAX_TTL_MS),
                Some(DEFAULT_PROMISE_MAX_PENDING_PER_EXECUTION),
                Some(DEFAULT_PROMISE_MAX_PENDING_PER_SCOPE),
                Some(DEFAULT_PROMISE_CALLBACK_MAX_PAYLOAD_BYTES),
                Some(DEFAULT_PROMISE_CALLBACK_MAX_REQUESTS_PER_MINUTE),
                Some(DEFAULT_PROMISE_CALLBACK_MAX_DEADLINE_MS),
            ]
        );
        assert_eq!(limits.integer_at("promises.unknown"), None);
    }
}
