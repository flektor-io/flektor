use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::io;
use std::io::Write;

use crate::domain::error::CoreError;
use crate::domain::utils::{
    DEFAULT_DOCUMENT_BYTES, DEFAULT_EVENT_BYTES, DEFAULT_HYDRATED_OUTPUT_BYTES,
    DEFAULT_HYDRATED_OUTPUT_COUNT, DEFAULT_IN_FLIGHT_WORKING_SETS, DEFAULT_JOBS_PER_TRANSITION,
    DEFAULT_METADATA_BYTES, DEFAULT_METADATA_FIELDS, DEFAULT_REPLAY_PAGE_BYTES,
    DEFAULT_RESTART_EVENTS_EXAMINED, DEFAULT_RESTART_NODES_PROJECTED, DEFAULT_SECRET_COUNT,
    DEFAULT_SECRET_TOTAL_BYTES, DEFAULT_SECRET_VALUE_BYTES, DEFAULT_SHARED_STATE_KEYS,
    DEFAULT_SHARED_STATE_VALUE_BYTES, DEFAULT_STATE_BYTES, DEFAULT_STATE_KEYS,
    DEFAULT_STATE_VALUE_BYTES, DEFAULT_TIMELINE_APPEND_ENTRIES, DEFAULT_TIMELINE_ENTRY_BYTES,
    DEFAULT_TRACE_CAPTURE_BYTES, DEFAULT_TRANSPORT_BYTES, DEFAULT_VARIABLES_BYTES,
    DEFAULT_VIEW_BYTES, MAX_ARRAY_ITEMS, MAX_DEPTH,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Default age in milliseconds before a queued backlog is reported.
pub const DEFAULT_BACKLOG_WARN_AFTER_MS: u64 = 300_000;
/// Default age in milliseconds before admission pauses for a queued backlog.
pub const DEFAULT_BACKLOG_PAUSE_ADMISSION_AFTER_MS: u64 = 1_800_000;
/// Default retention time in milliseconds for terminal executions.
pub const DEFAULT_TERMINAL_EXECUTION_RETENTION_MS: u64 = 300_000;
/// Default number of terminal executions retained in memory.
pub const DEFAULT_TERMINAL_EXECUTION_RETENTION_COUNT: usize = 256;
/// Default maximum timer duration in milliseconds.
pub const DEFAULT_MAX_TIMER_MS: u64 = 86_400_000;
/// Largest permitted timer duration in milliseconds.
pub const MAX_TIMER_MS: u64 = 31_536_000_000;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// Determines whether limit violations reject work or are only observed.
pub enum LimitMode {
    /// Reject operations that exceed configured limits.
    #[default]
    Enforce,
    /// Measure limits without rejecting operations for exceeding them.
    Observe,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
/// Resource and payload limits used while validating and executing workflows.
///
/// Values are normalized before use so related byte limits remain internally consistent.
pub struct LimitSet {
    /// Maximum timer duration in milliseconds.
    #[serde(default = "default_max_timer_ms")]
    pub max_timer_ms: u64,
    /// Maximum serialized payload size accepted by transports, in bytes.
    pub transport_bytes: usize,
    /// Maximum workflow document size, in bytes.
    pub document_bytes: usize,
    /// Maximum total workflow state size, in bytes.
    pub state_bytes: usize,
    /// Maximum number of persisted state keys.
    #[serde(default = "default_state_keys")]
    pub state_keys: usize,
    /// Maximum size of one persisted state value, in bytes.
    #[serde(default = "default_state_value_bytes")]
    pub state_value_bytes: usize,
    /// Maximum size of one shared state value, in bytes.
    #[serde(default = "default_shared_state_value_bytes")]
    pub shared_state_value_bytes: usize,
    /// Maximum number of keys in shared state.
    #[serde(default = "default_shared_state_keys")]
    pub shared_state_keys: usize,
    /// Maximum serialized workflow variables size, in bytes.
    pub variables_bytes: usize,
    /// Maximum serialized metadata size, in bytes.
    pub metadata_bytes: usize,
    /// Maximum number of metadata fields.
    pub metadata_fields: usize,
    /// Maximum serialized timeline entry size, in bytes.
    pub timeline_entry_bytes: usize,
    /// Maximum serialized event size, in bytes.
    pub event_bytes: usize,
    /// Maximum replay page size, in bytes.
    pub replay_page_bytes: usize,

    /// Maximum events examined during a restart operation.
    #[serde(default = "default_restart_events_examined")]
    pub restart_events_examined: usize,

    /// Maximum workflow nodes projected during restart.
    #[serde(default = "default_restart_nodes_projected")]
    pub restart_nodes_projected: usize,

    /// Maximum number of secrets carried by one workflow.
    #[serde(default = "default_secret_count")]
    pub secret_count: usize,

    /// Maximum size of one secret value, in bytes.
    #[serde(default = "default_secret_value_bytes")]
    pub secret_value_bytes: usize,

    /// Maximum combined size of all secret values, in bytes.
    #[serde(default = "default_secret_total_bytes")]
    pub secret_total_bytes: usize,
    /// Maximum serialized workflow view size, in bytes.
    pub view_bytes: usize,
    /// Optional maximum retained payload size, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_payload_bytes: Option<usize>,

    /// Maximum trace capture size, in bytes.
    #[serde(default = "default_trace_capture_bytes")]
    pub trace_capture_bytes: usize,

    /// Retention time for terminal executions, in milliseconds.
    #[serde(default = "default_terminal_execution_retention_ms")]
    pub terminal_execution_retention_ms: u64,

    /// Maximum number of terminal executions retained.
    #[serde(default = "default_terminal_execution_retention_count")]
    pub terminal_execution_retention_count: usize,

    /// Maximum combined size of hydrated outputs, in bytes.
    #[serde(default = "default_hydrated_output_bytes")]
    pub hydrated_output_bytes: usize,
    /// Maximum number of hydrated outputs.
    #[serde(default = "default_hydrated_output_count")]
    pub hydrated_output_count: usize,
    /// Maximum jobs created by one workflow transition.
    #[serde(default = "default_jobs_per_transition")]
    pub jobs_per_transition: usize,
    /// Maximum timeline entries appended by one transition.
    #[serde(default = "default_timeline_append_entries")]
    pub timeline_append_entries: usize,
    /// Maximum entries retained in execution history.
    #[serde(default = "default_timeline_entries")]
    pub timeline_entries: usize,
    /// Backlog age in milliseconds that triggers a warning.
    #[serde(default = "default_backlog_warn_after_ms")]
    pub backlog_warn_after_ms: u64,
    /// Backlog age in milliseconds that pauses new admission.
    #[serde(default = "default_backlog_pause_admission_after_ms")]
    pub backlog_pause_admission_after_ms: u64,
    /// Maximum in-flight execution working sets.
    #[serde(default = "default_in_flight_working_sets")]
    pub in_flight_working_sets: usize,
    /// Maximum nesting depth of JSON values.
    pub max_depth: usize,
    /// Maximum total number of items contained in JSON arrays.
    pub max_array_items: usize,
    /// Maximum number of elements allowed in a collection.
    #[serde(default = "default_collection_items")]
    pub collection_items: usize,
    /// Policy used when a measured value exceeds a configured limit.
    pub mode: LimitMode,
}

impl Default for LimitSet {
    fn default() -> Self {
        Self {
            max_timer_ms: default_max_timer_ms(),
            transport_bytes: DEFAULT_TRANSPORT_BYTES,
            document_bytes: DEFAULT_DOCUMENT_BYTES,
            state_bytes: DEFAULT_STATE_BYTES,
            state_keys: DEFAULT_STATE_KEYS,
            state_value_bytes: DEFAULT_STATE_VALUE_BYTES,
            shared_state_value_bytes: DEFAULT_SHARED_STATE_VALUE_BYTES,
            shared_state_keys: DEFAULT_SHARED_STATE_KEYS,
            variables_bytes: DEFAULT_VARIABLES_BYTES,
            metadata_bytes: DEFAULT_METADATA_BYTES,
            metadata_fields: DEFAULT_METADATA_FIELDS,
            timeline_entry_bytes: DEFAULT_TIMELINE_ENTRY_BYTES,
            event_bytes: DEFAULT_EVENT_BYTES,
            replay_page_bytes: DEFAULT_REPLAY_PAGE_BYTES,
            restart_events_examined: default_restart_events_examined(),
            restart_nodes_projected: default_restart_nodes_projected(),
            secret_count: default_secret_count(),
            secret_value_bytes: default_secret_value_bytes(),
            secret_total_bytes: default_secret_total_bytes(),
            view_bytes: DEFAULT_VIEW_BYTES,
            retained_payload_bytes: None,
            trace_capture_bytes: default_trace_capture_bytes(),
            terminal_execution_retention_ms: default_terminal_execution_retention_ms(),
            terminal_execution_retention_count: default_terminal_execution_retention_count(),
            hydrated_output_bytes: default_hydrated_output_bytes(),
            hydrated_output_count: default_hydrated_output_count(),
            jobs_per_transition: default_jobs_per_transition(),
            timeline_append_entries: default_timeline_append_entries(),
            timeline_entries: default_timeline_entries(),
            backlog_warn_after_ms: default_backlog_warn_after_ms(),
            backlog_pause_admission_after_ms: default_backlog_pause_admission_after_ms(),
            in_flight_working_sets: default_in_flight_working_sets(),
            max_depth: MAX_DEPTH,
            max_array_items: MAX_ARRAY_ITEMS,
            collection_items: default_collection_items(),
            mode: LimitMode::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Invalid configuration value returned while normalizing a limit set.
pub struct LimitConfigError(pub &'static str);

impl Display for LimitConfigError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.0)
    }
}

impl Error for LimitConfigError {}

impl LimitSet {
    /// Returns this limit set with the supplied enforcement mode.
    pub fn with_mode(mut self, mode: LimitMode) -> Self {
        self.mode = mode;
        self
    }

    /// Validates configured ranges and clamps dependent limits to their parents.
    pub fn normalize(mut self) -> Result<Self, LimitConfigError> {
        if self.max_timer_ms == 0 {
            return Err(LimitConfigError("max_timer_ms must be greater than zero"));
        }
        if self.max_timer_ms > MAX_TIMER_MS {
            return Err(LimitConfigError("max_timer_ms must not exceed 365 days"));
        }
        if self.transport_bytes == 0
            || self.document_bytes == 0
            || self.state_bytes == 0
            || self.state_keys == 0
            || self.state_value_bytes == 0
            || self.shared_state_value_bytes == 0
            || self.shared_state_keys == 0
            || self.variables_bytes == 0
            || self.metadata_bytes == 0
            || self.metadata_fields == 0
            || self.timeline_entry_bytes == 0
            || self.event_bytes == 0
            || self.replay_page_bytes == 0
            || self.restart_events_examined == 0
            || self.restart_nodes_projected == 0
            || self.secret_count == 0
            || self.secret_value_bytes == 0
            || self.secret_total_bytes == 0
            || self.view_bytes == 0
            || self.trace_capture_bytes == 0
            || self.terminal_execution_retention_ms == 0
            || self.terminal_execution_retention_count == 0
            || self.hydrated_output_bytes == 0
            || self.hydrated_output_count == 0
            || self.jobs_per_transition == 0
            || self.timeline_append_entries == 0
            || self.timeline_entries == 0
            || self.in_flight_working_sets == 0
            || self.max_depth == 0
            || self.max_array_items == 0
            || self.collection_items == 0
        {
            return Err(LimitConfigError("all limits must be greater than zero"));
        }
        if self.retained_payload_bytes == Some(0) {
            return Err(LimitConfigError(
                "retained_payload_bytes must be greater than zero",
            ));
        }
        if self.timeline_entries > 100_000 {
            return Err(LimitConfigError("timeline_entries must not exceed 100000"));
        }
        if !(1_000..=86_400_000).contains(&self.backlog_warn_after_ms)
            || self.backlog_pause_admission_after_ms <= self.backlog_warn_after_ms
            || self.backlog_pause_admission_after_ms > 604_800_000
        {
            return Err(LimitConfigError(
                "backlog admission thresholds are out of range",
            ));
        }
        self.document_bytes = self.document_bytes.min(self.transport_bytes);
        self.view_bytes = self.view_bytes.min(self.transport_bytes);
        self.state_bytes = self.state_bytes.min(self.view_bytes);
        self.state_value_bytes = self.state_value_bytes.min(self.state_bytes);
        self.shared_state_value_bytes = self.shared_state_value_bytes.min(self.state_value_bytes);
        self.shared_state_keys = self.shared_state_keys.min(self.state_keys);
        self.variables_bytes = self.variables_bytes.min(self.state_bytes);
        self.metadata_bytes = self.metadata_bytes.min(self.view_bytes);
        self.trace_capture_bytes = self.trace_capture_bytes.min(self.view_bytes);
        self.timeline_entry_bytes = self.timeline_entry_bytes.min(self.view_bytes);
        self.event_bytes = self.event_bytes.min(self.transport_bytes);
        self.replay_page_bytes = self.replay_page_bytes.min(self.transport_bytes);

        self.secret_value_bytes = self.secret_value_bytes.min(self.secret_total_bytes);
        self.hydrated_output_bytes = self.hydrated_output_bytes.min(self.view_bytes);
        if self.event_bytes < self.view_bytes {
            return Err(LimitConfigError(
                "event_bytes must be at least view_bytes after clamping",
            ));
        }
        Ok(self)
    }

    fn rejects(&self) -> bool {
        self.mode == LimitMode::Enforce
    }

    /// Rejects a transition that schedules more than the configured job count.
    pub fn guard_jobs_per_transition(&self, jobs: usize) -> Result<(), CoreError> {
        self.guard_count("jobsPerTransition", jobs, self.jobs_per_transition)
    }

    /// Rejects a transition that appends more than the configured timeline entries.
    pub fn guard_timeline_append(&self, entries: usize) -> Result<(), CoreError> {
        self.guard_count(
            "timelineAppendEntries",
            entries,
            self.timeline_append_entries,
        )
    }

    /// Rejects an execution history longer than the configured retention count.
    pub fn guard_timeline_entries(&self, entries: usize) -> Result<(), CoreError> {
        if entries > self.timeline_entries && self.rejects() {
            return Err(CoreError::ExecutionHistoryLimit {
                limit: self.timeline_entries,
            });
        }
        Ok(())
    }

    /// Checks both the count and combined byte size of hydrated outputs.
    pub fn guard_hydrated_outputs(&self, count: usize, bytes: usize) -> Result<(), CoreError> {
        self.guard_count("hydratedOutputCount", count, self.hydrated_output_count)?;
        if bytes > self.hydrated_output_bytes && self.rejects() {
            return Err(CoreError::PayloadTooLarge {
                limit: "hydratedOutputBytes".into(),
                measured: bytes,
                max: self.hydrated_output_bytes,
                offloadable: true,
            });
        }
        Ok(())
    }

    fn guard_count(
        &self,
        limit: &'static str,
        measured: usize,
        max: usize,
    ) -> Result<(), CoreError> {
        if measured > max && self.rejects() {
            return Err(CoreError::PayloadTooLarge {
                limit: limit.into(),
                measured,
                max,
                offloadable: false,
            });
        }
        Ok(())
    }
}

const fn default_max_timer_ms() -> u64 {
    DEFAULT_MAX_TIMER_MS
}

fn default_collection_items() -> usize {
    MAX_ARRAY_ITEMS
}

fn default_trace_capture_bytes() -> usize {
    DEFAULT_TRACE_CAPTURE_BYTES
}

fn default_terminal_execution_retention_ms() -> u64 {
    DEFAULT_TERMINAL_EXECUTION_RETENTION_MS
}

fn default_terminal_execution_retention_count() -> usize {
    DEFAULT_TERMINAL_EXECUTION_RETENTION_COUNT
}

fn default_secret_count() -> usize {
    DEFAULT_SECRET_COUNT
}

fn default_secret_value_bytes() -> usize {
    DEFAULT_SECRET_VALUE_BYTES
}

fn default_secret_total_bytes() -> usize {
    DEFAULT_SECRET_TOTAL_BYTES
}

fn default_state_keys() -> usize {
    DEFAULT_STATE_KEYS
}

fn default_restart_events_examined() -> usize {
    DEFAULT_RESTART_EVENTS_EXAMINED
}

fn default_restart_nodes_projected() -> usize {
    DEFAULT_RESTART_NODES_PROJECTED
}

fn default_state_value_bytes() -> usize {
    DEFAULT_STATE_VALUE_BYTES
}

fn default_shared_state_value_bytes() -> usize {
    DEFAULT_SHARED_STATE_VALUE_BYTES
}

fn default_shared_state_keys() -> usize {
    DEFAULT_SHARED_STATE_KEYS
}

fn default_hydrated_output_bytes() -> usize {
    DEFAULT_HYDRATED_OUTPUT_BYTES
}

fn default_hydrated_output_count() -> usize {
    DEFAULT_HYDRATED_OUTPUT_COUNT
}

fn default_jobs_per_transition() -> usize {
    DEFAULT_JOBS_PER_TRANSITION
}

fn default_timeline_append_entries() -> usize {
    DEFAULT_TIMELINE_APPEND_ENTRIES
}

fn default_timeline_entries() -> usize {
    50_000
}

fn default_backlog_warn_after_ms() -> u64 {
    DEFAULT_BACKLOG_WARN_AFTER_MS
}

fn default_backlog_pause_admission_after_ms() -> u64 {
    DEFAULT_BACKLOG_PAUSE_ADMISSION_AFTER_MS
}

fn default_in_flight_working_sets() -> usize {
    DEFAULT_IN_FLIGHT_WORKING_SETS
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Serialized size, nesting depth, and total array item count of a JSON value.
pub struct Measured {
    /// Compact JSON representation size, in bytes.
    pub bytes: usize,
    /// Maximum number of nested arrays and objects.
    pub depth: usize,
    /// Total number of values contained in arrays.
    pub items: usize,
}

#[derive(Default)]
struct CountingWriter(usize);

impl Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Indicates that a JSON value exceeds a configured nesting depth.
pub struct DepthError {
    /// Maximum allowed nesting depth.
    pub max_depth: usize,
}

impl Display for DepthError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(
            formatter,
            "value nests deeper than the {} level limit",
            self.max_depth
        )
    }
}

impl Error for DepthError {}

impl LimitSet {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: JSON values are serializable."
    )]
    /// Measures a JSON value and enforces depth, array-item, and transport limits.
    pub fn measure(value: &Value, limits: &LimitSet) -> Result<Measured, CoreError> {
        let mut writer = CountingWriter::default();
        serde_json::to_writer(&mut writer, value).expect("JSON values are serializable");
        let bytes = writer.0;
        let depth = LimitSet::max_depth(value);
        if depth > limits.max_depth && limits.rejects() {
            return Err(CoreError::PayloadTooDeep {
                limit: "maxDepth".into(),
                measured: depth,
                max: limits.max_depth,
            });
        }
        let items = LimitSet::array_items(value);
        if items > limits.max_array_items && limits.rejects() {
            return Err(CoreError::PayloadTooDeep {
                limit: "maxArrayItems".into(),
                measured: items,
                max: limits.max_array_items,
            });
        }
        if bytes > limits.transport_bytes && limits.rejects() {
            return Err(CoreError::PayloadTooLarge {
                limit: "transportBytes".into(),
                measured: bytes,
                max: limits.transport_bytes,
                offloadable: true,
            });
        }
        Ok(Measured {
            bytes,
            depth,
            items,
        })
    }

    fn max_depth(value: &Value) -> usize {
        let mut max = 0;
        let mut stack = vec![(value, 0usize)];
        while let Some((current, depth)) = stack.pop() {
            max = max.max(depth);
            match current {
                Value::Array(items) => stack.extend(items.iter().map(|item| (item, depth + 1))),
                Value::Object(map) => stack.extend(map.values().map(|item| (item, depth + 1))),
                _ => {}
            }
        }
        max
    }

    fn array_items(value: &Value) -> usize {
        let mut total = 0usize;
        let mut stack = vec![value];
        while let Some(current) = stack.pop() {
            match current {
                Value::Array(items) => {
                    total = total.saturating_add(items.len());
                    stack.extend(items);
                }
                Value::Object(map) => stack.extend(map.values()),
                _ => {}
            }
        }
        total
    }
}

impl DepthError {
    /// Validates nesting depth against the standard maximum depth.
    pub fn guard_depth(value: &Value) -> Result<(), DepthError> {
        DepthError::guard_depth_with(value, MAX_DEPTH)
    }

    /// Validates nesting depth against an explicit maximum.
    pub fn guard_depth_with(value: &Value, max_depth: usize) -> Result<(), DepthError> {
        if max_depth == 0 {
            return DepthError::guard_zero_depth(value, max_depth);
        }

        let mut stack = Vec::with_capacity(32);
        stack.push((value, 0usize));

        while let Some((current, depth)) = stack.pop() {
            let next_depth = depth + 1;

            if let Value::Array(items) = current {
                DepthError::guard_array(&mut stack, items, next_depth, max_depth)?;
            } else if let Value::Object(map) = current {
                DepthError::guard_object(&mut stack, map, next_depth, max_depth)?;
            }
        }

        Ok(())
    }

    fn guard_zero_depth(value: &Value, max_depth: usize) -> Result<(), DepthError> {
        match value {
            Value::Array(items) if !items.is_empty() => Err(DepthError { max_depth }),
            Value::Object(map) if !map.is_empty() => Err(DepthError { max_depth }),
            _ => Ok(()),
        }
    }

    fn guard_array<'a>(
        stack: &mut Vec<(&'a Value, usize)>,
        items: &'a [Value],
        next_depth: usize,
        max_depth: usize,
    ) -> Result<(), DepthError> {
        if next_depth > max_depth && !items.is_empty() {
            return Err(DepthError { max_depth });
        }
        stack.reserve(items.len());
        for item in items {
            stack.push((item, next_depth));
        }
        Ok(())
    }

    fn guard_object<'a>(
        stack: &mut Vec<(&'a Value, usize)>,
        map: &'a serde_json::Map<String, Value>,
        next_depth: usize,
        max_depth: usize,
    ) -> Result<(), DepthError> {
        if next_depth > max_depth && !map.is_empty() {
            return Err(DepthError { max_depth });
        }
        stack.reserve(map.len());
        for item in map.values() {
            stack.push((item, next_depth));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CountingWriter;
    use crate::domain::workflow::{
        CoreError, DEFAULT_MAX_TIMER_MS, DEFAULT_TERMINAL_EXECUTION_RETENTION_COUNT,
        DEFAULT_TERMINAL_EXECUTION_RETENTION_MS, DEFAULT_TRACE_CAPTURE_BYTES, DepthError,
        LimitConfigError, LimitMode, LimitSet, MAX_ARRAY_ITEMS, MAX_DEPTH, MAX_TIMER_MS, Measured,
    };
    use proptest::prelude::{prop_assert, prop_assert_eq, proptest};
    use proptest::test_runner::Config as ProptestConfig;
    use serde_json::json;
    use std::error::Error;
    use std::io::Write;

    fn enforcing() -> LimitSet {
        LimitSet::default().with_mode(LimitMode::Enforce)
    }

    #[test]
    fn the_counting_writer_accepts_a_flush() {
        // Arrange
        let mut writer = CountingWriter(0);

        // Act
        writer.write_all(b"abc").expect("writes");
        let flushed = writer.flush();

        // Assert
        assert!(flushed.is_ok());
        assert_eq!(writer.0, 3);
    }

    #[test]
    fn a_value_nested_past_the_requested_depth_is_rejected() {
        // Arrange
        let value = json!({"a": {"b": {"c": {"d": 1}}}});

        // Act
        let result = DepthError::guard_depth_with(&value, 2);

        // Assert
        assert_eq!(result, Err(DepthError { max_depth: 2 }));
    }

    #[test]
    fn the_default_limit_set_enforces_and_normalizes_cleanly() {
        // Arrange
        let limits = LimitSet::default();

        // Act
        let normalized = limits.clone().normalize().expect("normalizes");

        // Assert
        assert_eq!(limits.mode, LimitMode::Enforce);
        assert_eq!(LimitMode::default(), LimitMode::Enforce);
        assert_eq!(normalized.max_depth, MAX_DEPTH);
        assert_eq!(normalized.max_array_items, MAX_ARRAY_ITEMS);
    }

    #[test]
    fn a_limit_object_enforces_unless_it_selects_observe() {
        // Arrange
        let unset = json!({"stateBytes": 1000});
        let observing = json!({"stateBytes": 1000, "mode": "observe"});

        // Act
        let unset: LimitSet = serde_json::from_value(unset).expect("limits");
        let observing: LimitSet = serde_json::from_value(observing).expect("limits");

        // Assert
        assert_eq!(unset.mode, LimitMode::Enforce);
        assert_eq!(observing.mode, LimitMode::Observe);
    }

    #[test]
    fn with_mode_replaces_the_enforcement_mode() {
        // Arrange
        let limits = LimitSet::default();

        // Act
        let observing = limits.with_mode(LimitMode::Observe);

        // Assert
        assert_eq!(observing.mode, LimitMode::Observe);
    }

    #[test]
    fn a_limit_set_with_a_zero_value_is_rejected() {
        // Arrange
        let limits = LimitSet {
            transport_bytes: 0,
            ..LimitSet::default()
        };

        // Act
        let result = limits.normalize();

        // Assert
        assert_eq!(
            result,
            Err(LimitConfigError("all limits must be greater than zero"))
        );
    }

    #[test]
    fn normalization_clamps_every_nested_budget_to_its_parent() {
        // Arrange
        let limits = LimitSet {
            transport_bytes: 1_000,
            document_bytes: 5_000,
            view_bytes: 5_000,
            state_bytes: 5_000,
            state_value_bytes: 5_000,
            shared_state_value_bytes: 5_000,
            shared_state_keys: 5_000,
            state_keys: 10,
            variables_bytes: 5_000,
            metadata_bytes: 5_000,
            timeline_entry_bytes: 5_000,
            event_bytes: 5_000,
            replay_page_bytes: 5_000,
            secret_value_bytes: 5_000,
            secret_total_bytes: 100,
            hydrated_output_bytes: 5_000,
            ..LimitSet::default()
        };

        // Act
        let normalized = limits.normalize().expect("normalizes");

        // Assert
        assert_eq!(normalized.document_bytes, 1_000);
        assert_eq!(normalized.view_bytes, 1_000);
        assert_eq!(normalized.state_bytes, 1_000);
        assert_eq!(normalized.state_value_bytes, 1_000);
        assert_eq!(normalized.shared_state_value_bytes, 1_000);
        assert_eq!(normalized.shared_state_keys, 10);
        assert_eq!(normalized.event_bytes, 1_000);
        assert_eq!(normalized.secret_value_bytes, 100);
        assert_eq!(normalized.hydrated_output_bytes, 1_000);
    }

    #[test]
    fn normalization_rejects_an_event_budget_below_the_view_budget() {
        // Arrange
        let limits = LimitSet {
            transport_bytes: 1_000,
            view_bytes: 900,
            event_bytes: 100,
            ..LimitSet::default()
        };

        // Act
        let result = limits.normalize();

        // Assert
        assert_eq!(
            result,
            Err(LimitConfigError(
                "event_bytes must be at least view_bytes after clamping"
            ))
        );
    }

    #[test]
    fn the_configuration_error_renders_and_implements_the_error_trait() {
        // Arrange
        let error = LimitConfigError("boom");

        // Act
        let rendered = error.to_string();
        let source = Error::source(&error);

        // Assert
        assert_eq!(rendered, "boom");
        assert!(source.is_none());
    }

    #[test]
    fn guarding_jobs_and_timeline_appends_rejects_only_when_enforcing() {
        // Arrange
        let enforcing = LimitSet {
            jobs_per_transition: 1,
            timeline_append_entries: 1,
            ..enforcing()
        };
        let observing = LimitSet {
            jobs_per_transition: 1,
            timeline_append_entries: 1,
            mode: LimitMode::Observe,
            ..LimitSet::default()
        };

        // Act
        let jobs_rejected = enforcing.guard_jobs_per_transition(2);
        let timeline_rejected = enforcing.guard_timeline_append(2);
        let observed = observing.guard_jobs_per_transition(2);

        // Assert
        assert!(matches!(
            jobs_rejected,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "jobsPerTransition"
        ));
        assert!(matches!(
            timeline_rejected,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "timelineAppendEntries"
        ));
        assert!(observed.is_ok());
        assert!(enforcing.guard_jobs_per_transition(1).is_ok());
    }

    #[test]
    fn timeline_lifetime_guard_rejects_only_entries_above_its_limit() {
        // Arrange
        let limits = LimitSet {
            timeline_entries: 3,
            ..enforcing()
        };

        // Act
        let at_limit = limits.guard_timeline_entries(3);
        let over_limit = limits.guard_timeline_entries(4);

        // Assert
        assert!(at_limit.is_ok());
        assert!(matches!(
            over_limit,
            Err(CoreError::ExecutionHistoryLimit { limit: 3 })
        ));
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        #[test]
        fn enforced_history_limit_accepts_the_50000_entry_boundary(entries in 0usize..=50_001) {
            let limits = enforcing();

            prop_assert_eq!(limits.timeline_entries, 50_000);
            prop_assert!(limits.guard_timeline_entries(50_000).is_ok());
            prop_assert!(limits.guard_timeline_entries(50_001).is_err());
            prop_assert_eq!(
                limits.guard_timeline_entries(entries).is_ok(),
                entries <= 50_000
            );
        }
    }

    #[test]
    fn guarding_hydrated_outputs_checks_the_count_and_the_size() {
        // Arrange
        let limits = LimitSet {
            hydrated_output_count: 1,
            hydrated_output_bytes: 10,
            ..enforcing()
        };

        // Act
        let too_many = limits.guard_hydrated_outputs(2, 1);
        let too_large = limits.guard_hydrated_outputs(1, 11);
        let accepted = limits.guard_hydrated_outputs(1, 10);

        // Assert
        assert!(matches!(
            too_many,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "hydratedOutputCount"
        ));
        assert!(matches!(
            too_large,
            Err(CoreError::PayloadTooLarge { ref limit, offloadable: true, .. })
                if limit == "hydratedOutputBytes"
        ));
        assert!(accepted.is_ok());
    }

    #[test]
    fn measuring_a_payload_reports_its_bytes_depth_and_item_count() {
        // Arrange
        let value = json!({"a": [1, 2, {"b": [3]}]});

        // Act
        let measured = LimitSet::measure(&value, &LimitSet::default()).expect("measures");

        // Assert
        assert_eq!(measured.depth, 4);
        assert_eq!(measured.items, 4);
        assert_eq!(measured.bytes, value.to_string().len());
    }

    #[test]
    fn measuring_rejects_a_payload_that_is_too_deep_too_wide_or_too_large() {
        // Arrange
        let deep = json!({"a": {"b": 1}});
        let wide = json!([1, 2, 3]);
        let large = json!("x".repeat(64));

        // Act
        let depth_error = LimitSet::measure(
            &deep,
            &LimitSet {
                max_depth: 1,
                ..enforcing()
            },
        );
        let items_error = LimitSet::measure(
            &wide,
            &LimitSet {
                max_array_items: 1,
                ..enforcing()
            },
        );
        let bytes_error = LimitSet::measure(
            &large,
            &LimitSet {
                transport_bytes: 8,
                ..enforcing()
            },
        );

        // Assert
        assert!(matches!(
            depth_error,
            Err(CoreError::PayloadTooDeep { ref limit, .. }) if limit == "maxDepth"
        ));
        assert!(matches!(
            items_error,
            Err(CoreError::PayloadTooDeep { ref limit, .. }) if limit == "maxArrayItems"
        ));
        assert!(matches!(
            bytes_error,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "transportBytes"
        ));
    }

    #[test]
    fn measuring_in_observe_mode_never_rejects() {
        // Arrange
        let value = json!({"a": {"b": [1, 2, 3]}});
        let limits = LimitSet {
            max_depth: 1,
            max_array_items: 1,
            transport_bytes: 1,
            mode: LimitMode::Observe,
            ..LimitSet::default()
        };

        // Act
        let measured = LimitSet::measure(&value, &limits);

        // Assert
        assert!(measured.is_ok());
    }

    #[test]
    fn the_depth_guard_accepts_values_within_the_limit() {
        // Arrange
        let value = json!({"a": {"b": 1}});

        // Act
        let default_guard = DepthError::guard_depth(&value);
        let bounded = DepthError::guard_depth_with(&value, 2);

        // Assert
        assert!(default_guard.is_ok());
        assert!(bounded.is_ok());
    }

    #[test]
    fn the_depth_guard_rejects_a_value_deeper_than_the_limit() {
        // Arrange
        let nested_object = json!({"a": {"b": {"c": 1}}});
        let nested_array = json!([[[1]]]);

        // Act
        let object_result = DepthError::guard_depth_with(&nested_object, 2);
        let array_result = DepthError::guard_depth_with(&nested_array, 2);

        // Assert
        assert_eq!(object_result, Err(DepthError { max_depth: 2 }));
        assert_eq!(array_result, Err(DepthError { max_depth: 2 }));
    }

    #[test]
    fn a_zero_depth_limit_accepts_only_scalars_and_empty_containers() {
        // Arrange
        let scalar = json!(1);
        let empty_object = json!({});
        let empty_array = json!([]);
        let object = json!({"a": 1});
        let array = json!([1]);

        // Act
        let results = [
            DepthError::guard_depth_with(&scalar, 0),
            DepthError::guard_depth_with(&empty_object, 0),
            DepthError::guard_depth_with(&empty_array, 0),
            DepthError::guard_depth_with(&object, 0),
            DepthError::guard_depth_with(&array, 0),
        ];

        // Assert
        assert!(results[0].is_ok());
        assert!(results[1].is_ok());
        assert!(results[2].is_ok());
        assert!(results[3].is_err());
        assert!(results[4].is_err());
    }

    #[test]
    fn the_depth_error_renders_its_limit_and_implements_the_error_trait() {
        // Arrange
        let error = DepthError { max_depth: 3 };

        // Act
        let rendered = error.to_string();
        let source = Error::source(&error);

        // Assert
        assert_eq!(rendered, "value nests deeper than the 3 level limit");
        assert!(source.is_none());
    }

    #[test]
    fn a_limit_set_round_trips_through_camel_case_json_and_applies_its_defaults() {
        // Arrange
        let limits = LimitSet::default();

        // Act
        let encoded = serde_json::to_value(&limits).expect("serialize");
        let decoded: LimitSet = serde_json::from_value(encoded.clone()).expect("deserialize");
        let minimal: LimitSet = serde_json::from_value(json!({
            "transportBytes": 1,
            "documentBytes": 1,
            "stateBytes": 1,
            "variablesBytes": 1,
            "metadataBytes": 1,
            "metadataFields": 1,
            "timelineEntryBytes": 1,
            "eventBytes": 1,
            "replayPageBytes": 1,
            "viewBytes": 1,
            "maxDepth": 1,
            "maxArrayItems": 1,
            "mode": "enforce"
        }))
        .expect("defaults apply");

        // Assert
        assert_eq!(decoded, limits);
        assert_eq!(minimal.state_keys, limits.state_keys);
        assert_eq!(minimal.secret_count, limits.secret_count);
        assert_eq!(minimal.collection_items, limits.collection_items);
        assert_eq!(minimal.jobs_per_transition, limits.jobs_per_transition);
        assert_eq!(
            minimal.timeline_append_entries,
            limits.timeline_append_entries
        );
        assert_eq!(minimal.timeline_entries, limits.timeline_entries);
        assert_eq!(minimal.trace_capture_bytes, limits.trace_capture_bytes);
        assert_eq!(
            minimal.terminal_execution_retention_ms,
            DEFAULT_TERMINAL_EXECUTION_RETENTION_MS
        );
        assert_eq!(
            minimal.terminal_execution_retention_count,
            DEFAULT_TERMINAL_EXECUTION_RETENTION_COUNT
        );
        assert_eq!(
            minimal.in_flight_working_sets,
            limits.in_flight_working_sets
        );
        assert_eq!(
            minimal.restart_events_examined,
            limits.restart_events_examined
        );
        assert_eq!(
            minimal.restart_nodes_projected,
            limits.restart_nodes_projected
        );
        assert_eq!(minimal.hydrated_output_bytes, limits.hydrated_output_bytes);
        assert_eq!(minimal.hydrated_output_count, limits.hydrated_output_count);
        assert_eq!(minimal.shared_state_keys, limits.shared_state_keys);
        assert_eq!(minimal.state_value_bytes, limits.state_value_bytes);
        assert_eq!(
            minimal.shared_state_value_bytes,
            limits.shared_state_value_bytes
        );
        assert_eq!(minimal.secret_value_bytes, limits.secret_value_bytes);
        assert_eq!(minimal.secret_total_bytes, limits.secret_total_bytes);
        assert_eq!(
            limits.trace_capture_bytes, DEFAULT_TRACE_CAPTURE_BYTES,
            "failed-input capture shares the registered trace budget"
        );
        assert_eq!(encoded["mode"], json!("enforce"));
    }

    #[test]
    fn trace_capture_budget_is_nonzero_and_bounded_by_the_view_limit() {
        let zero_budget = LimitSet {
            trace_capture_bytes: 0,
            ..LimitSet::default()
        }
        .normalize();
        let bounded = LimitSet {
            view_bytes: 128,
            trace_capture_bytes: 256,
            ..LimitSet::default()
        }
        .normalize()
        .expect("valid bounded limits");

        assert!(matches!(
            zero_budget,
            Err(LimitConfigError("all limits must be greater than zero"))
        ));
        assert_eq!(bounded.trace_capture_bytes, 128);
    }

    #[test]
    fn terminal_execution_retention_limits_must_be_nonzero() {
        let zero_window = LimitSet {
            terminal_execution_retention_ms: 0,
            ..LimitSet::default()
        }
        .normalize();
        let zero_count = LimitSet {
            terminal_execution_retention_count: 0,
            ..LimitSet::default()
        }
        .normalize();

        assert!(matches!(
            zero_window,
            Err(LimitConfigError("all limits must be greater than zero"))
        ));
        assert!(matches!(
            zero_count,
            Err(LimitConfigError("all limits must be greater than zero"))
        ));
    }

    #[test]
    fn timer_limit_defaults_to_one_day_and_caps_at_one_year() {
        let default = LimitSet::default();
        let maximum = LimitSet {
            max_timer_ms: MAX_TIMER_MS,
            ..default
        }
        .normalize()
        .expect("one-year timer limit");
        let excessive = LimitSet {
            max_timer_ms: MAX_TIMER_MS + 1,
            ..default
        }
        .normalize();

        assert_eq!(default.max_timer_ms, DEFAULT_MAX_TIMER_MS);
        assert_eq!(maximum.max_timer_ms, MAX_TIMER_MS);
        assert!(matches!(
            excessive,
            Err(LimitConfigError("max_timer_ms must not exceed 365 days"))
        ));
    }

    #[test]
    fn a_measurement_compares_and_clones_by_value() {
        // Arrange
        let measured = Measured {
            bytes: 1,
            depth: 2,
            items: 3,
        };

        // Act
        let cloned = measured;

        // Assert
        assert_eq!(cloned, measured);
        assert!(format!("{measured:?}").contains("Measured"));
    }
}
