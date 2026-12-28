use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;
use std::time::Duration;
use thiserror::Error;

use crate::domain::node::{
    NodeExecutionState, PromiseCombinator, PromiseRef, SubscriptionKind, SuspendRequest,
};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
/// Durable lifecycle state of a workflow execution.
pub enum WorkflowStatus {
    #[default]
    /// The execution is running and may schedule node work.
    Running,
    /// A pause request is being applied at safe execution boundaries.
    Pausing,
    /// The execution is paused and is not scheduling new work.
    Paused,
    /// Compensation is running for previously completed work.
    Compensating,
    /// Compensation completed successfully.
    Compensated,
    /// The workflow completed successfully.
    Succeeded,
    /// The workflow reached a terminal failure.
    Failed,
    /// The workflow was cancelled.
    Cancelled,
    /// The breaker returned its configured output without executing a node.
    ShortCircuited,
}

impl WorkflowStatus {
    /// Returns the stable lowercase status identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
            Self::Compensating => "compensating",
            Self::Compensated => "compensated",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::ShortCircuited => "short_circuited",
        }
    }

    /// Returns whether no further workflow transitions are expected.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded
                | Self::Compensated
                | Self::Failed
                | Self::Cancelled
                | Self::ShortCircuited
        )
    }
}

impl Display for WorkflowStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.as_str())
    }
}

impl FromStr for WorkflowStatus {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "running" => Ok(Self::Running),
            "pausing" => Ok(Self::Pausing),
            "paused" => Ok(Self::Paused),
            "compensating" => Ok(Self::Compensating),
            "compensated" => Ok(Self::Compensated),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "short_circuited" => Ok(Self::ShortCircuited),
            _other => Err(format!(
                "unknown workflow status: {other}",
                other = "<redacted>"
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum NodeStatus {
    #[default]
    Pending,
    Running,
    Waiting,
    Succeeded,
    Compensating,
    Compensated,
    Failed,
    Skipped,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum SkipReason {
    Precondition { id: String, index: usize },
    Unreachable,
    Cancelled,
    UpstreamSkipped { node: String },
    Timeout,
    FlowControl { policy: String },
    PostApprovalRejected,
}

impl NodeStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Succeeded => "succeeded",
            Self::Compensating => "compensating",
            Self::Compensated => "compensated",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Compensated | Self::Failed | Self::Skipped | Self::Cancelled
        )
    }
}

impl Display for NodeStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.as_str())
    }
}

impl FromStr for NodeStatus {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "waiting" => Ok(Self::Waiting),
            "succeeded" => Ok(Self::Succeeded),
            "compensating" => Ok(Self::Compensating),
            "compensated" => Ok(Self::Compensated),
            "failed" => Ok(Self::Failed),
            "skipped" => Ok(Self::Skipped),
            "cancelled" => Ok(Self::Cancelled),
            _other => Err(format!(
                "unknown node status: {other}",
                other = "<redacted>"
            )),
        }
    }
}

impl From<NodeStatus> for NodeExecutionState {
    fn from(status: NodeStatus) -> Self {
        match status {
            NodeStatus::Pending => Self::Pending,
            NodeStatus::Running | NodeStatus::Waiting => Self::Running,
            NodeStatus::Succeeded => Self::Succeeded,
            NodeStatus::Failed => Self::Failed,
            NodeStatus::Skipped | NodeStatus::Cancelled => Self::Skipped,
            NodeStatus::Compensating => Self::Compensating,
            NodeStatus::Compensated => Self::Compensated,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AttemptStatus {
    #[default]
    Succeeded,
    Failed,
    Retrying,
    Suspended,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "cause", rename_all = "camelCase")]
pub enum SuspensionCause {
    Timer {
        wake_at: DateTime<Utc>,
    },
    AwaitingRepeat {
        node: String,
        iteration: u32,
        next_at: DateTime<Utc>,
    },
    Event {
        event_name: String,
        correlation_digest: String,
        expires_at: Option<DateTime<Utc>>,
    },
    ExternalSignal {
        topic: String,
        correlation_digest: String,
        expires_at: Option<DateTime<Utc>>,
    },
    Promise {
        promise_ref: PromiseRef,
        expires_at: Option<DateTime<Utc>>,
    },
    Child {
        child_execution_id: String,
    },
    AwaitingHuman {
        task_id: String,
        form_fingerprint: String,
        deadline_at: Option<DateTime<Utc>>,
    },
    Composite {
        members: Vec<SuspensionCause>,
        mode: CompositionMode,
    },
    BudgetExhausted {
        expired_at: DateTime<Utc>,
        elapsed_ms: u64,
    },
    Debug {
        node_id: String,
        attempt: u32,
        resumed: bool,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CompositionMode {
    All,
    Any,
    FirstSuccess,
    Quorum,
}

impl SuspensionCause {
    pub fn from_suspend_request(
        request: &SuspendRequest,
        node_id: &str,
        now: DateTime<Utc>,
    ) -> Option<Self> {
        let expiry = |timeout: Duration| {
            chrono::Duration::from_std(timeout)
                .ok()
                .map(|span| now + span)
        };

        match request {
            SuspendRequest::Timer { duration }
            | SuspendRequest::WorkflowCallPoll { duration, .. }
            | SuspendRequest::Retry { duration, .. } => {
                expiry(*duration).map(|wake_at| Self::Timer { wake_at })
            }
            SuspendRequest::Repeat {
                iteration, next_at, ..
            } => Some(Self::AwaitingRepeat {
                node: node_id.to_string(),
                iteration: *iteration,
                next_at: *next_at,
            }),
            SuspendRequest::Event {
                event_name,
                correlation_key,
                timeout,
                ..
            } => Some(Self::Event {
                event_name: event_name.clone(),
                correlation_digest: SubscriptionKind::correlation_digest(correlation_key),
                expires_at: expiry(*timeout),
            }),
            SuspendRequest::ExternalSignal {
                topic,
                correlation_key,
                timeout,
                ..
            } => Some(Self::ExternalSignal {
                topic: topic.clone(),
                correlation_digest: SubscriptionKind::correlation_digest(correlation_key),
                expires_at: expiry(*timeout),
            }),
            SuspendRequest::Promise { promise, timeout } => Some(Self::Promise {
                promise_ref: promise.clone(),
                expires_at: timeout.and_then(expiry),
            }),
            SuspendRequest::PromiseComposition { composition, .. } => {
                SuspensionCause::composition_cause(composition)
            }
            SuspendRequest::Lock { .. }
            | SuspendRequest::Control { .. }
            | SuspendRequest::HumanTask { .. } => None,
        }
    }
}

impl AttemptStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Retrying => "retrying",
            Self::Suspended => "suspended",
        }
    }
}

impl Display for AttemptStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    #[default]
    WorkflowStarted,
    WorkflowFinished,
    WorkflowPaused,
    WorkflowResumed,
    WorkflowRerun,
    NodeStarted,
    NodeFinished,
    NodeSkipped,
    NodeRetrying,
    NodeWaiting,
    NodeCompensating,
    NodeCompensated,
    WaitWakeRequested,
    WaitTimedOut,
    WaitWoken,
    ErrorRaised,
    ExecutionSuspended,
    ExecutionCancelled,
    ExecutionTerminated,
    ExecutionPaused,
    NodeFailedTerminal,
    ExecutionRestarted,
    HumanTaskCreated,
    HumanTaskCompleted,
    HumanTaskRejected,
    HumanTaskExpired,
    HumanTaskCancelled,
    DeferRequested,
    DeferScheduled,
    DeferFailed,
    PendingGateHeld,
    PendingGateReleased,
    #[serde(rename = "pins.refreshed")]
    PinsRefreshed,
    #[serde(rename = "history.limit_warning")]
    HistoryLimitWarning,
    ExpressionFunctionResultsRecorded,
    WorkflowCircuitBreakerChanged,
}

impl EventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowStarted => "workflow_started",
            Self::WorkflowFinished => "workflow_finished",
            Self::WorkflowPaused => "workflow_paused",
            Self::WorkflowResumed => "workflow_resumed",
            Self::WorkflowRerun => "workflow_rerun",
            Self::NodeStarted => "node_started",
            Self::NodeFinished => "node_finished",
            Self::NodeSkipped => "node_skipped",
            Self::NodeRetrying => "node_retrying",
            Self::NodeWaiting => "node_waiting",
            Self::NodeCompensating => "node_compensating",
            Self::NodeCompensated => "node_compensated",
            Self::WaitWakeRequested => "wait_wake_requested",
            Self::WaitTimedOut => "wait_timed_out",
            Self::WaitWoken => "wait_woken",
            Self::ErrorRaised => "error_raised",
            Self::ExecutionSuspended => "execution_suspended",
            Self::ExecutionCancelled => "execution_cancelled",
            Self::ExecutionTerminated => "execution_terminated",
            Self::ExecutionPaused => "execution_paused",
            Self::NodeFailedTerminal => "node_failed_terminal",
            Self::ExecutionRestarted => "execution_restarted",
            Self::HumanTaskCreated => "human_task_created",
            Self::HumanTaskCompleted => "human_task_completed",
            Self::HumanTaskRejected => "human_task_rejected",
            Self::HumanTaskExpired => "human_task_expired",
            Self::HumanTaskCancelled => "human_task_cancelled",
            Self::DeferRequested => "defer_requested",
            Self::DeferScheduled => "defer_scheduled",
            Self::DeferFailed => "defer_failed",
            Self::PendingGateHeld => "pending_gate_held",
            Self::PendingGateReleased => "pending_gate_released",
            Self::PinsRefreshed => "pins.refreshed",
            Self::HistoryLimitWarning => "history.limit_warning",
            Self::ExpressionFunctionResultsRecorded => "expression_function_results_recorded",
            Self::WorkflowCircuitBreakerChanged => "workflow_circuit_breaker_changed",
        }
    }
}

impl FromStr for EventKind {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "workflow_started" => Ok(Self::WorkflowStarted),
            "workflow_finished" => Ok(Self::WorkflowFinished),
            "workflow_paused" => Ok(Self::WorkflowPaused),
            "workflow_resumed" => Ok(Self::WorkflowResumed),
            "workflow_rerun" => Ok(Self::WorkflowRerun),
            "node_started" => Ok(Self::NodeStarted),
            "node_finished" => Ok(Self::NodeFinished),
            "node_skipped" => Ok(Self::NodeSkipped),
            "node_retrying" => Ok(Self::NodeRetrying),
            "node_waiting" => Ok(Self::NodeWaiting),
            "node_compensating" => Ok(Self::NodeCompensating),
            "node_compensated" => Ok(Self::NodeCompensated),
            "wait_wake_requested" => Ok(Self::WaitWakeRequested),
            "wait_timed_out" => Ok(Self::WaitTimedOut),
            "wait_woken" => Ok(Self::WaitWoken),
            "error_raised" => Ok(Self::ErrorRaised),
            "execution_suspended" => Ok(Self::ExecutionSuspended),
            "execution_cancelled" => Ok(Self::ExecutionCancelled),
            "execution_terminated" => Ok(Self::ExecutionTerminated),
            "execution_paused" => Ok(Self::ExecutionPaused),
            "node_failed_terminal" => Ok(Self::NodeFailedTerminal),
            "execution_restarted" => Ok(Self::ExecutionRestarted),
            "human_task_created" => Ok(Self::HumanTaskCreated),
            "human_task_completed" => Ok(Self::HumanTaskCompleted),
            "human_task_rejected" => Ok(Self::HumanTaskRejected),
            "human_task_expired" => Ok(Self::HumanTaskExpired),
            "human_task_cancelled" => Ok(Self::HumanTaskCancelled),
            "defer_requested" => Ok(Self::DeferRequested),
            "defer_scheduled" => Ok(Self::DeferScheduled),
            "defer_failed" => Ok(Self::DeferFailed),
            "pending_gate_held" => Ok(Self::PendingGateHeld),
            "pending_gate_released" => Ok(Self::PendingGateReleased),
            "pins.refreshed" => Ok(Self::PinsRefreshed),
            "history.limit_warning" => Ok(Self::HistoryLimitWarning),
            "expression_function_results_recorded" => Ok(Self::ExpressionFunctionResultsRecorded),
            "workflow_circuit_breaker_changed" => Ok(Self::WorkflowCircuitBreakerChanged),
            _other => Err(format!("unknown event kind: {other}", other = "<redacted>")),
        }
    }
}

impl Display for EventKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(self.as_str())
    }
}

impl SuspensionCause {
    fn composition_cause(combinator: &PromiseCombinator) -> Option<SuspensionCause> {
        let composite = |members: &[PromiseCombinator], mode: CompositionMode| {
            Some(SuspensionCause::Composite {
                members: members
                    .iter()
                    .filter_map(SuspensionCause::composition_cause)
                    .collect(),
                mode,
            })
        };

        match combinator {
            PromiseCombinator::Promise(promise_ref) => Some(SuspensionCause::Promise {
                promise_ref: promise_ref.clone(),
                expires_at: None,
            }),
            PromiseCombinator::Timer { wake_at } => {
                Some(SuspensionCause::Timer { wake_at: *wake_at })
            }
            PromiseCombinator::All(members) => composite(members, CompositionMode::All),
            PromiseCombinator::Any(members) => composite(members, CompositionMode::Any),
            PromiseCombinator::FirstSuccess(members) => {
                composite(members, CompositionMode::FirstSuccess)
            }
            PromiseCombinator::Quorum { members, .. } => {
                composite(members, CompositionMode::Quorum)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ObserveFilterError {
    #[error("unknown event kind: <redacted>")]
    UnknownEventKind,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObserveFilter {
    #[serde(default)]
    node_names: Vec<String>,
    #[serde(default)]
    event_kinds: Vec<EventKind>,
}

impl ObserveFilter {
    pub fn try_new(
        node_names: impl IntoIterator<Item = String>,
        event_kinds: impl IntoIterator<Item = String>,
    ) -> Result<Self, ObserveFilterError> {
        let node_names = node_names
            .into_iter()
            .flat_map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|item| !item.is_empty())
                    .map(ToOwned::to_owned)
                    .collect::<Vec<_>>()
            })
            .collect();
        let event_kinds = event_kinds
            .into_iter()
            .flat_map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|item| !item.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .map(|value| {
                value
                    .parse()
                    .map_err(|_| ObserveFilterError::UnknownEventKind)
            })
            .collect::<Result<Vec<EventKind>, ObserveFilterError>>()?;
        Ok(Self {
            node_names,
            event_kinds,
        })
    }

    pub fn allows(&self, node_id: Option<&str>, event_kind: EventKind) -> bool {
        let node_ok = self.node_names.is_empty()
            || node_id
                .is_some_and(|name| self.node_names.iter().any(|candidate| candidate == name));
        let kind_ok = self.event_kinds.is_empty() || self.event_kinds.contains(&event_kind);
        node_ok && kind_ok
    }

    pub fn node_ids(&self) -> &[String] {
        &self.node_names
    }

    pub fn event_kinds(&self) -> &[EventKind] {
        &self.event_kinds
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{
        AttemptStatus, CompositionMode, DateTime, EventKind, NodeExecutionState, NodeStatus,
        ObserveFilter, PromiseCombinator, PromiseRef, SkipReason, SuspendRequest, SuspensionCause,
        Utc, WorkflowStatus,
    };
    use std::time::Duration;

    use serde_json::json;

    use crate::domain::context::ExecutionRef;
    use crate::domain::node::WaitTimeout;

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(seconds, 0).expect("valid timestamp")
    }

    fn promise() -> PromiseRef {
        PromiseRef::new(
            ExecutionRef::new("exec", "run").expect("execution"),
            "approval",
        )
        .expect("promise")
    }

    #[test]
    fn every_workflow_status_renders_parses_and_reports_whether_it_is_terminal() {
        // Arrange
        let statuses = [
            (WorkflowStatus::Running, "running", false),
            (WorkflowStatus::Pausing, "pausing", false),
            (WorkflowStatus::Paused, "paused", false),
            (WorkflowStatus::Compensating, "compensating", false),
            (WorkflowStatus::Compensated, "compensated", true),
            (WorkflowStatus::Succeeded, "succeeded", true),
            (WorkflowStatus::Failed, "failed", true),
            (WorkflowStatus::Cancelled, "cancelled", true),
            (WorkflowStatus::ShortCircuited, "short_circuited", true),
        ];

        // Act
        let parsed: Vec<WorkflowStatus> = statuses
            .iter()
            .map(|(_, text, _)| text.parse().expect("known status"))
            .collect();

        // Assert
        for ((status, text, terminal), back) in statuses.iter().zip(parsed) {
            assert_eq!(status.as_str(), *text);
            assert_eq!(status.to_string(), *text);
            assert_eq!(status.is_terminal(), *terminal);
            assert_eq!(back, *status);
        }
        assert_eq!(WorkflowStatus::default(), WorkflowStatus::Running);
    }

    #[test]
    fn an_unknown_workflow_status_is_rejected() {
        // Arrange
        let raw = "nope";

        // Act
        let result = raw.parse::<WorkflowStatus>();

        // Assert
        assert_eq!(
            result,
            Err("unknown workflow status: <redacted>".to_string())
        );
    }

    #[test]
    fn every_node_status_renders_parses_and_reports_whether_it_is_terminal() {
        // Arrange
        let statuses = [
            (NodeStatus::Pending, "pending", false),
            (NodeStatus::Running, "running", false),
            (NodeStatus::Waiting, "waiting", false),
            (NodeStatus::Succeeded, "succeeded", true),
            (NodeStatus::Compensating, "compensating", false),
            (NodeStatus::Compensated, "compensated", true),
            (NodeStatus::Failed, "failed", true),
            (NodeStatus::Skipped, "skipped", true),
            (NodeStatus::Cancelled, "cancelled", true),
        ];

        // Act
        let parsed: Vec<NodeStatus> = statuses
            .iter()
            .map(|(_, text, _)| text.parse().expect("known status"))
            .collect();

        // Assert
        for ((status, text, terminal), back) in statuses.iter().zip(parsed) {
            assert_eq!(status.as_str(), *text);
            assert_eq!(status.to_string(), *text);
            assert_eq!(status.is_terminal(), *terminal);
            assert_eq!(back, *status);
        }
        assert_eq!(NodeStatus::default(), NodeStatus::Pending);
    }

    #[test]
    fn an_unknown_node_status_is_rejected() {
        // Arrange
        let raw = "nope";

        // Act
        let result = raw.parse::<NodeStatus>();

        // Assert
        assert_eq!(result, Err("unknown node status: <redacted>".to_string()));
    }

    #[test]
    fn a_node_status_maps_onto_its_execution_state() {
        // Arrange
        let statuses = [
            NodeStatus::Pending,
            NodeStatus::Running,
            NodeStatus::Waiting,
            NodeStatus::Succeeded,
            NodeStatus::Failed,
            NodeStatus::Skipped,
            NodeStatus::Cancelled,
            NodeStatus::Compensating,
            NodeStatus::Compensated,
        ];

        // Act
        let states: Vec<NodeExecutionState> = statuses
            .iter()
            .copied()
            .map(NodeExecutionState::from)
            .collect();

        // Assert
        assert_eq!(
            states,
            vec![
                NodeExecutionState::Pending,
                NodeExecutionState::Running,
                NodeExecutionState::Running,
                NodeExecutionState::Succeeded,
                NodeExecutionState::Failed,
                NodeExecutionState::Skipped,
                NodeExecutionState::Skipped,
                NodeExecutionState::Compensating,
                NodeExecutionState::Compensated,
            ]
        );
    }

    #[test]
    fn a_skip_reason_round_trips_through_its_tagged_json_form() {
        // Arrange
        let reasons = [
            SkipReason::Precondition {
                id: "p1".into(),
                index: 0,
            },
            SkipReason::Unreachable,
            SkipReason::Cancelled,
            SkipReason::UpstreamSkipped {
                node: "start".into(),
            },
            SkipReason::Timeout,
            SkipReason::FlowControl {
                policy: "singleton".into(),
            },
            SkipReason::PostApprovalRejected,
        ];

        // Act
        let round_tripped: Vec<SkipReason> = reasons
            .iter()
            .map(|reason| {
                let encoded = serde_json::to_value(reason).expect("serialize");
                serde_json::from_value(encoded).expect("deserialize")
            })
            .collect();

        // Assert
        assert_eq!(round_tripped, reasons.to_vec());
        assert_eq!(
            serde_json::to_value(&reasons[1]).expect("serialize"),
            json!({"kind": "unreachable"})
        );
    }

    #[test]
    fn every_attempt_status_renders_its_wire_name() {
        // Arrange
        let statuses = [
            (AttemptStatus::Succeeded, "succeeded"),
            (AttemptStatus::Failed, "failed"),
            (AttemptStatus::Retrying, "retrying"),
            (AttemptStatus::Suspended, "suspended"),
        ];

        // Act
        let rendered: Vec<String> = statuses
            .iter()
            .map(|(status, _)| status.to_string())
            .collect();

        // Assert
        for ((status, text), actual) in statuses.iter().zip(rendered) {
            assert_eq!(status.as_str(), *text);
            assert_eq!(actual, *text);
        }
        assert_eq!(AttemptStatus::default(), AttemptStatus::Succeeded);
    }

    #[test]
    fn every_event_kind_renders_and_parses_back() {
        // Arrange
        let kinds = [
            EventKind::WorkflowStarted,
            EventKind::WorkflowFinished,
            EventKind::WorkflowPaused,
            EventKind::WorkflowResumed,
            EventKind::WorkflowRerun,
            EventKind::NodeStarted,
            EventKind::NodeFinished,
            EventKind::NodeSkipped,
            EventKind::NodeRetrying,
            EventKind::NodeWaiting,
            EventKind::NodeCompensating,
            EventKind::NodeCompensated,
            EventKind::WaitWakeRequested,
            EventKind::WaitWoken,
            EventKind::WaitTimedOut,
            EventKind::ErrorRaised,
            EventKind::ExecutionSuspended,
            EventKind::ExecutionCancelled,
            EventKind::ExecutionTerminated,
            EventKind::ExecutionPaused,
            EventKind::NodeFailedTerminal,
            EventKind::ExecutionRestarted,
            EventKind::HumanTaskCreated,
            EventKind::HumanTaskCompleted,
            EventKind::HumanTaskRejected,
            EventKind::HumanTaskExpired,
            EventKind::HumanTaskCancelled,
            EventKind::DeferRequested,
            EventKind::DeferScheduled,
            EventKind::DeferFailed,
            EventKind::ExpressionFunctionResultsRecorded,
        ];

        // Act
        let parsed: Vec<EventKind> = kinds
            .iter()
            .map(|kind| kind.as_str().parse().expect("known kind"))
            .collect();

        // Assert
        assert_eq!(parsed, kinds.to_vec());
        assert!(kinds.iter().all(|kind| kind.to_string() == kind.as_str()));
        assert_eq!(EventKind::default(), EventKind::WorkflowStarted);
    }

    #[test]
    fn an_unknown_event_kind_is_rejected() {
        // Arrange
        let raw = "not_an_event";

        // Act
        let result = raw.parse::<EventKind>();

        // Assert
        assert_eq!(result, Err("unknown event kind: <redacted>".to_string()));
    }

    #[test]
    fn a_timer_suspension_wakes_after_its_duration() {
        // Arrange
        let request = SuspendRequest::Timer {
            duration: Duration::from_secs(30),
        };

        // Act
        let cause = SuspensionCause::from_suspend_request(&request, "node", at(0));

        // Assert
        assert_eq!(cause, Some(SuspensionCause::Timer { wake_at: at(30) }));
    }

    #[test]
    fn a_repeat_suspension_records_the_node_and_iteration() {
        // Arrange
        let request = SuspendRequest::Repeat {
            duration: Duration::from_secs(1),
            iteration: 3,
            next_at: at(60),
        };

        // Act
        let cause = SuspensionCause::from_suspend_request(&request, "loop", at(0));

        // Assert
        assert_eq!(
            cause,
            Some(SuspensionCause::AwaitingRepeat {
                node: "loop".into(),
                iteration: 3,
                next_at: at(60),
            })
        );
    }

    #[test]
    fn an_event_or_signal_suspension_digests_its_correlation_key() {
        // Arrange
        let event = SuspendRequest::Event {
            event_name: "approved".into(),
            correlation_key: "order-1".into(),
            timeout: Duration::from_secs(5),
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        };
        let signal = SuspendRequest::ExternalSignal {
            topic: "billing".into(),
            correlation_key: "order-1".into(),
            timeout: Duration::from_secs(5),
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        };

        // Act
        let event_cause = SuspensionCause::from_suspend_request(&event, "node", at(0));
        let signal_cause = SuspensionCause::from_suspend_request(&signal, "node", at(0));

        // Assert
        assert!(matches!(
            event_cause,
            Some(SuspensionCause::Event { ref event_name, ref correlation_digest, expires_at })
                if event_name == "approved" && !correlation_digest.is_empty() && expires_at == Some(at(5))
        ));
        assert!(matches!(
            signal_cause,
            Some(SuspensionCause::ExternalSignal { ref topic, .. }) if topic == "billing"
        ));
    }

    #[test]
    fn a_promise_suspension_keeps_its_reference_and_optional_expiry() {
        // Arrange
        let with_timeout = SuspendRequest::Promise {
            promise: promise(),
            timeout: Some(Duration::from_secs(10)),
        };
        let without_timeout = SuspendRequest::Promise {
            promise: promise(),
            timeout: None,
        };

        // Act
        let bounded = SuspensionCause::from_suspend_request(&with_timeout, "node", at(0));
        let open = SuspensionCause::from_suspend_request(&without_timeout, "node", at(0));

        // Assert
        assert_eq!(
            bounded,
            Some(SuspensionCause::Promise {
                promise_ref: promise(),
                expires_at: Some(at(10)),
            })
        );
        assert_eq!(
            open,
            Some(SuspensionCause::Promise {
                promise_ref: promise(),
                expires_at: None,
            })
        );
    }

    #[test]
    fn a_composition_suspension_reports_every_member_and_its_mode() {
        // Arrange
        let composition = PromiseCombinator::Quorum {
            n: 1,
            members: vec![
                PromiseCombinator::Promise(promise()),
                PromiseCombinator::Timer { wake_at: at(20) },
                PromiseCombinator::All(vec![PromiseCombinator::Promise(promise())]),
                PromiseCombinator::Any(vec![PromiseCombinator::Promise(promise())]),
                PromiseCombinator::FirstSuccess(vec![PromiseCombinator::Promise(promise())]),
            ],
        };
        let request = SuspendRequest::PromiseComposition {
            composition,
            timeout: None,
        };

        // Act
        let cause = SuspensionCause::from_suspend_request(&request, "node", at(0));

        // Assert
        let rendered = serde_json::to_value(&cause).expect("serializes");
        let members = rendered["members"].as_array().expect("members");
        assert_eq!(rendered["cause"], serde_json::json!("composite"));
        assert_eq!(rendered["mode"], serde_json::json!("QUORUM"));
        assert_eq!(
            members
                .iter()
                .map(|member| member["cause"].clone())
                .collect::<Vec<_>>(),
            vec![
                serde_json::json!("promise"),
                serde_json::json!("timer"),
                serde_json::json!("composite"),
                serde_json::json!("composite"),
                serde_json::json!("composite")
            ]
        );
        assert_eq!(
            members[2..]
                .iter()
                .map(|member| member["mode"].clone())
                .collect::<Vec<_>>(),
            vec![
                serde_json::json!("ALL"),
                serde_json::json!("ANY"),
                serde_json::json!("FIRST_SUCCESS")
            ]
        );
    }

    #[test]
    fn a_lock_control_or_human_task_request_has_no_suspension_cause() {
        // Arrange
        let requests = [
            SuspendRequest::Lock {
                lock_key: "k".into(),
                wait_id: "w".into(),
                timeout: Duration::from_secs(1),
            },
            SuspendRequest::Control {
                control_id: "c".into(),
                parent_node: "p".into(),
            },
        ];

        // Act
        let causes: Vec<Option<SuspensionCause>> = requests
            .iter()
            .map(|request| SuspensionCause::from_suspend_request(request, "node", at(0)))
            .collect();

        // Assert
        assert!(causes.iter().all(Option::is_none));
    }

    #[test]
    fn a_suspension_cause_round_trips_through_its_tagged_json_form() {
        // Arrange
        let cause = SuspensionCause::BudgetExhausted {
            expired_at: at(5),
            elapsed_ms: 1_200,
        };

        // Act
        let encoded = serde_json::to_value(&cause).expect("serialize");
        let decoded: SuspensionCause = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["cause"], json!("budgetExhausted"));
        assert_eq!(decoded, cause);
    }

    #[test]
    fn every_composition_mode_round_trips_through_its_screaming_snake_form() {
        // Arrange
        let modes = [
            (CompositionMode::All, "ALL"),
            (CompositionMode::Any, "ANY"),
            (CompositionMode::FirstSuccess, "FIRST_SUCCESS"),
            (CompositionMode::Quorum, "QUORUM"),
        ];

        // Act
        let encoded: Vec<serde_json::Value> = modes
            .iter()
            .map(|(mode, _)| serde_json::to_value(mode).expect("serialize"))
            .collect();

        // Assert
        for ((_, text), value) in modes.iter().zip(encoded) {
            assert_eq!(value, json!(text));
        }
    }

    #[test]
    fn a_child_or_human_suspension_cause_round_trips() {
        // Arrange
        let child = SuspensionCause::Child {
            child_execution_id: "child".into(),
        };
        let human = SuspensionCause::AwaitingHuman {
            task_id: "task".into(),
            form_fingerprint: "sha256:abc".into(),
            deadline_at: Some(at(3)),
        };

        // Act
        let child_decoded: SuspensionCause =
            serde_json::from_value(serde_json::to_value(&child).expect("serialize"))
                .expect("decode");
        let human_decoded: SuspensionCause =
            serde_json::from_value(serde_json::to_value(&human).expect("serialize"))
                .expect("decode");

        // Assert
        assert_eq!(child_decoded, child);
        assert_eq!(human_decoded, human);
    }

    #[test]
    fn event_kind_parsing_is_language_neutral() {
        // Arrange
        let known = "node_skipped";
        let unknown = "not_an_event";

        // Act
        let parsed = known.parse::<EventKind>();
        let rejected = unknown.parse::<EventKind>();

        // Assert
        assert_eq!(parsed, Ok(EventKind::NodeSkipped));
        assert!(rejected.is_err());
    }

    #[test]
    fn observe_filter_uses_and_semantics_and_empty_matches_all() {
        // Arrange
        let all = ObserveFilter::try_new(Vec::new(), Vec::new()).expect("filter");
        let exact = ObserveFilter::try_new(vec!["echo".into()], vec!["node_finished".into()])
            .expect("filter");

        // Act
        let all_allows = all.allows(None, EventKind::WorkflowStarted);
        let exact_allows = exact.allows(Some("echo"), EventKind::NodeFinished);

        // Assert
        assert!(all_allows);
        assert!(exact_allows);
        assert!(!exact.allows(Some("prepare"), EventKind::NodeFinished));
        assert!(!exact.allows(Some("echo"), EventKind::NodeStarted));
        assert!(!exact.allows(None, EventKind::NodeFinished));
    }

    #[test]
    fn the_observe_filter_splits_comma_separated_values_and_reports_them() {
        // Arrange
        let node_names = vec!["a, b".to_string(), " ".to_string()];
        let event_kinds = vec!["node_started,node_finished".to_string()];

        // Act
        let filter = ObserveFilter::try_new(node_names, event_kinds).expect("filter");

        // Assert
        assert_eq!(filter.node_ids(), ["a".to_string(), "b".to_string()]);
        assert_eq!(
            filter.event_kinds(),
            [EventKind::NodeStarted, EventKind::NodeFinished]
        );
    }

    #[test]
    fn the_observe_filter_rejects_an_unknown_event_kind() {
        // Arrange
        let event_kinds = vec!["nope".to_string()];

        // Act
        let result = ObserveFilter::try_new(Vec::new(), event_kinds);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_default_observe_filter_round_trips_through_json() {
        // Arrange
        let filter = ObserveFilter::default();

        // Act
        let encoded = serde_json::to_value(&filter).expect("serialize");
        let decoded: ObserveFilter = serde_json::from_value(encoded).expect("decode");

        // Assert
        assert_eq!(decoded, filter);
        assert!(filter.node_ids().is_empty());
        assert!(filter.event_kinds().is_empty());
    }
}
