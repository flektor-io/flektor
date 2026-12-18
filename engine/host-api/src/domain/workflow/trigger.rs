use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::context::{ExecutionRef, InvocationTarget};
use crate::domain::error::CoreError;
use crate::domain::node::{CancelOn, FlowControl};
use crate::domain::utils::Component;
use crate::domain::utils::JsonMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
/// Event source that can start or replace an invocation-triggered execution.
pub enum TriggerSource {
    Event {
        /// Event name that activates the trigger.
        name: String,
        #[serde(default)]
        /// Optional predicate that filters matching events.
        predicate: Option<JsonMap>,
    },
    Schedule {
        /// Identifier of the schedule that activates the trigger.
        schedule_id: String,
    },
    WorkflowCompleted {
        /// Workflow identifier whose completion activates the trigger.
        workflow: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Declarative trigger that invokes a workflow, service, or entity target.
pub struct InvocationTrigger {
    /// Stable identifier of this trigger within its source.
    pub id: String,
    /// Event, schedule, or workflow completion source.
    pub source: TriggerSource,
    /// Target operation started when the trigger admits an event.
    pub target: InvocationTarget,
    #[serde(default)]
    /// Optional expression used to group or derive invocation identity.
    pub key: Option<ValueExpression>,
    /// Expression that produces the target input value.
    pub input: ValueExpression,
    /// Expression that produces the idempotency key.
    pub idempotency: ValueExpression,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional policy for cancelling this invocation after admission.
    pub cancel_on: Option<CancelOn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional policy for replacing an earlier invocation with the same scope.
    pub cancel_previous: Option<CancelPrevious>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional backpressure policy for trigger admission.
    pub flow_control: Option<FlowControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional coalescing window for grouping trigger events into a batch.
    pub batch: Option<BatchControl>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Maximum number of invocations and delay used to coalesce trigger events.
pub struct BatchControl {
    /// Maximum number of events admitted into one batch.
    pub max_size: u32,
    /// Maximum time to wait for additional events, in milliseconds.
    pub timeout_ms: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional expression used to partition events into batches.
    pub key: Option<ValueExpression>,
    #[serde(rename = "if", default, skip_serializing_if = "Option::is_none")]
    /// Optional predicate that must pass before an event is batched.
    pub predicate: Option<JsonMap>,
}

impl BatchControl {
    /// Smallest supported event count for a batch.
    pub const MIN_SIZE: u32 = 2;
    /// Largest supported event count for a batch.
    pub const MAX_SIZE: u32 = 10_000;
    /// Largest supported batch wait, in milliseconds.
    pub const MAX_TIMEOUT_MS: u32 = 3_600_000;

    #[doc(hidden)]
    pub fn validate_domain(&self) -> Result<(), CoreError> {
        if !(Self::MIN_SIZE..=Self::MAX_SIZE).contains(&self.max_size) {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "trigger batch maxSize must be between {} and {}",
                    Self::MIN_SIZE,
                    Self::MAX_SIZE
                ),
            });
        }
        if self.timeout_ms == 0 || self.timeout_ms > Self::MAX_TIMEOUT_MS {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "trigger batch timeoutMs must be between 1 and {}",
                    Self::MAX_TIMEOUT_MS
                ),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Cancellation policy for a previously admitted invocation in the same scope.
pub struct CancelPrevious {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional scope key used to match the prior invocation.
    pub scope: Option<String>,
    #[serde(default)]
    /// Grace period before cancellation takes effect, in milliseconds.
    pub grace_ms: u64,
}

impl CancelPrevious {
    /// Validates that an explicit scope is non-empty.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self
            .scope
            .as_deref()
            .is_some_and(|scope| scope.trim().is_empty())
        {
            return Err(CoreError::InvalidCommand {
                reason: "cancel_previous scope must not be blank".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TriggerAdmissionState {
    active: Option<ExecutionRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Result of admitting a trigger event for execution.
pub struct TriggerAdmissionReceipt {
    /// Execution selected or created by the admission decision.
    pub execution: ExecutionRef,
    /// Whether the new execution became active, was deferred, or was skipped.
    pub outcome: TriggerAdmissionOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Previous execution replaced by this admission, if any.
    pub replaced: Option<ExecutionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Token used to resume or inspect a deferred admission.
    pub deferred_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Scheduled instant when deferred admission can resume.
    pub wake_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
/// Admission decision for one invocation-triggered execution.
pub enum TriggerAdmissionOutcome {
    #[default]
    /// The execution was admitted as the active invocation.
    Active,
    /// The previous execution was cancelled to admit this one.
    Cancelled,
    /// The event was intentionally ignored by the configured policy.
    Skipped,
    /// The event will be retried at a later wake time.
    Deferred,
}

impl TriggerAdmissionState {
    /// Returns the currently active execution, when one exists.
    pub fn active(&self) -> Option<&ExecutionRef> {
        self.active.as_ref()
    }

    /// Makes an execution active and returns the previously active execution.
    pub fn admit(&mut self, execution: ExecutionRef) -> Option<ExecutionRef> {
        self.active.replace(execution)
    }
}

impl InvocationTrigger {
    /// Computes the stable admission key from the trigger's cancellation policy.
    pub fn admission_key(&self) -> Option<String> {
        self.cancel_previous.as_ref().map(|policy| {
            format!(
                "{}\0{}\0{}",
                self.target.canonical(),
                self.id,
                policy.scope.as_deref().unwrap_or_default()
            )
        })
    }

    #[doc(hidden)]
    pub fn validate_domain(&self) -> Result<(), CoreError> {
        Component::validate(&self.id, "trigger id")?;
        self.target.validate()?;
        if let Some(cancel_on) = &self.cancel_on {
            cancel_on.validate_domain()?;
        }
        if let Some(cancel_previous) = &self.cancel_previous {
            cancel_previous.validate()?;
        }
        if let Some(flow_control) = &self.flow_control {
            flow_control.validate_domain()?;
        }
        if let Some(batch) = &self.batch {
            if !matches!(self.source, TriggerSource::Event { .. }) {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch requires an event source".into(),
                });
            }
            batch.validate_domain()?;
            if self.cancel_on.is_some() {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch cannot be combined with cancelOn".into(),
                });
            }
            if self.flow_control.as_ref().is_some_and(|flow_control| {
                flow_control.debounce.is_some() || flow_control.singleton.is_some()
            }) {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch cannot be combined with debounce or singleton".into(),
                });
            }
        }
        match &self.source {
            TriggerSource::Event { name, .. }
            | TriggerSource::Schedule { schedule_id: name }
            | TriggerSource::WorkflowCompleted { workflow: name } => {
                Component::validate(name, "trigger source")?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "expression", content = "value", rename_all = "snake_case")]
/// Literal JSON value or event path used by an invocation trigger.
pub enum ValueExpression {
    /// Uses the JSON value directly.
    Literal(Value),
    /// Reads a value from the trigger event by path.
    Path(String),
}

impl ValueExpression {
    /// Returns the expression in its serialized JSON representation.
    pub fn raw(&self) -> Value {
        match self {
            Self::Literal(value) => value.clone(),
            Self::Path(path) => Value::String(path.clone()),
        }
    }

    /// Evaluates the expression against a trigger event payload.
    pub fn evaluate(&self, event: &Value) -> Result<Value, CoreError> {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Path(path) => {
                let pointer = path
                    .strip_prefix("$")
                    .unwrap_or(path)
                    .trim_start_matches('.')
                    .replace('.', "/");
                event
                    .pointer(&format!("/{pointer}"))
                    .cloned()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: format!("trigger path not found: {path}"),
                    })
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerInvocation {
    #[serde(default)]
    pub trigger_id: String,
    pub target: InvocationTarget,
    pub key: Option<String>,
    pub input: Value,
    pub idempotency: String,
}
