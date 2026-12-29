use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

use crate::domain::context::ExecutionRef;
use crate::domain::node::{PromiseCombinator, PromiseRef, duration_millis, duration_millis_option};
use crate::domain::utils::JsonMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Action to take when a timed event wait expires.
pub enum WaitTimeout {
    /// Resume the suspended node when its wait expires.
    Resume,
    /// Fail the suspended node when its wait expires.
    #[default]
    Fail,
    /// Skip the suspended node when its wait expires.
    Skip,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Describes a node suspension and the condition that will wake it.
pub enum SuspendRequest {
    /// Suspends until a timer duration elapses.
    Timer {
        /// Duration of the timer.
        #[serde(with = "duration_millis")]
        duration: Duration,
    },
    /// Wakes the node by re-running it without treating the poll as a failed retry attempt.
    WorkflowCallPoll {
        /// Delay before the call is polled again.
        #[serde(with = "duration_millis")]
        duration: Duration,
        /// Child execution whose terminal transition can wake the parent locally.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        child_execution: Option<ExecutionRef>,
    },
    /// Suspends for a retry delay, optionally bounded by an absolute deadline.
    Retry {
        /// Delay before the retry attempt.
        #[serde(with = "duration_millis")]
        duration: Duration,
        /// Optional absolute time after which the retry is no longer valid.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    },
    /// Suspends between iterations of a repeating operation.
    Repeat {
        /// Delay before the next iteration.
        #[serde(with = "duration_millis")]
        duration: Duration,
        /// Number of the iteration that will run next.
        iteration: u32,
        /// Scheduled time of the next iteration.
        next_at: chrono::DateTime<chrono::Utc>,
    },
    /// Suspends until a matching event arrives or its timeout expires.
    Event {
        /// Name of the event to receive.
        event_name: String,
        /// Correlation value used to select the event instance.
        correlation_key: String,
        /// Maximum time to wait for the event.
        #[serde(with = "duration_millis")]
        timeout: Duration,
        /// Optional expression that filters matching event payloads.
        #[serde(default, rename = "match")]
        match_expression: Option<JsonMap>,
        /// Action to apply if the event does not arrive before the timeout.
        #[serde(default)]
        on_timeout: WaitTimeout,
    },
    /// Suspends until a matching external signal arrives or its timeout expires.
    ExternalSignal {
        /// Topic from which the signal is received.
        topic: String,
        /// Correlation value used to select the signal instance.
        correlation_key: String,
        /// Maximum time to wait for the signal.
        #[serde(with = "duration_millis")]
        timeout: Duration,
        /// Optional expression that filters matching signal payloads.
        #[serde(default, rename = "match")]
        match_expression: Option<JsonMap>,
        /// Action to apply if the signal does not arrive before the timeout.
        #[serde(default)]
        on_timeout: WaitTimeout,
    },
    /// Suspends until a promise settles or an optional timeout expires.
    Promise {
        /// Promise to observe.
        promise: PromiseRef,
        /// Optional maximum time to wait for settlement.
        #[serde(default, with = "duration_millis_option")]
        timeout: Option<Duration>,
    },
    /// Suspends until a composed promise condition is satisfied or times out.
    PromiseComposition {
        /// Promise composition being awaited.
        composition: PromiseCombinator,
        /// Optional maximum time to wait for the composition.
        #[serde(default, with = "duration_millis_option")]
        timeout: Option<Duration>,
    },
    /// Suspends while waiting to acquire a named lock.
    Lock {
        /// Key identifying the requested lock.
        lock_key: String,
        /// Identifier for this lock wait operation.
        wait_id: String,
        /// Maximum time to wait for the lock.
        #[serde(with = "duration_millis")]
        timeout: Duration,
    },
    /// Suspends a child operation under a control-flow parent.
    Control {
        /// Identifier of the control-flow operation.
        control_id: String,
        /// Node that owns the control-flow operation.
        parent_node: String,
    },
    /// Suspends until a human task is completed or its deadline expires.
    HumanTask {
        /// Identifier of the human task.
        task_id: String,
        /// Fingerprint of the form presented to the assignee.
        form_fingerprint: String,
        /// Optional maximum time for task completion.
        #[serde(default, with = "duration_millis_option")]
        deadline: Option<Duration>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
/// Describes a control-flow operation started by a workflow node.
pub enum ControlRequest {
    /// Starts a try operation with body, compensation, and optional finalization.
    StartTry {
        /// Identifier of the try operation.
        control_id: String,
        /// Node that owns the try operation.
        parent_node: String,
        /// Nodes executed by the try body.
        body: Vec<Value>,
        /// Nodes executed to compensate completed body work after failure.
        compensate: Vec<Value>,
        /// Nodes executed when the try operation terminates.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        finally: Vec<Value>,
    },
    /// Starts a stream operation with its serialized configuration.
    StartStream {
        /// Identifier of the stream operation.
        control_id: String,
        /// Node that owns the stream operation.
        parent_node: String,
        /// Stream-specific configuration.
        #[serde(default)]
        configuration: Value,
    },
}

#[cfg(test)]
mod tests {
    use super::WaitTimeout;
    use serde_json::json;

    #[test]
    fn wait_timeout_modes_use_the_lowercase_wire_contract() {
        // Arrange
        let modes = [
            (WaitTimeout::Resume, "resume"),
            (WaitTimeout::Fail, "fail"),
            (WaitTimeout::Skip, "skip"),
        ];

        // Act
        let encoded = modes
            .iter()
            .map(|(mode, _)| serde_json::to_value(mode).expect("encode mode"))
            .collect::<Vec<_>>();
        let decoded = encoded
            .iter()
            .map(|value| serde_json::from_value(value.clone()).expect("decode mode"))
            .collect::<Vec<WaitTimeout>>();

        // Assert
        assert_eq!(encoded, vec![json!("resume"), json!("fail"), json!("skip")]);
        assert_eq!(
            decoded,
            modes.iter().map(|(mode, _)| *mode).collect::<Vec<_>>()
        );
    }
}
