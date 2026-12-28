//! Workflow node definitions, operations, policies, readiness, and suspension.
//!
//! Node values are authoring and execution inputs. Local child values validate
//! their own invariants here; graph-wide and cross-node validation remains in
//! `core/application`.

mod cache_contract;
mod control_node;
mod definition;
mod duration;
mod event;
mod flow_control;
mod hooks;
mod input;
mod nested_step;
mod node_type;
mod operation;
mod outcome;
mod output;
mod patch;
pub mod policies;
mod promise;
mod readiness;
mod state;
mod subscriptions;
mod suspend;
mod template;

pub use cache_contract::{CacheEffect, CacheMode, NodeCacheContract};
pub use control_node::ControlNode;
pub use definition::{
    Breakpoint, BreakpointMode, CancelOn, LocallyValidatedNodeDefinition, NodeDefinition,
    NodeDispatch, NodeDispatchMode, Precondition,
};
pub use duration::{duration_millis, duration_millis_option};
pub use event::NodeEvent;
pub use flow_control::{
    ConcurrencyControl, ConcurrencyScope, DebounceControl, FlowControl, FlowControlKind,
    RateLimitControl, SingletonControl, SingletonMode, ThrottleControl,
};
pub use hooks::{HookFailurePolicy, HookMoment, HookResult, LifecycleHooks};
pub use input::{ExecutionSnapshot, ResolvedInput};
pub use nested_step::NestedStep;
pub use node_type::NodeType;
pub use operation::Operation;
pub use outcome::{ContinueAsNew, RunOutcome};
pub use output::Output;
pub use patch::{ExtensionStatePatch, ExtensionStatePatches, PatchValidationError, VariablePatch};
pub use policies::{
    CacheErrorPolicy, CacheKeyScope, CachePolicy, CircuitBreakerPolicy, CircuitBreakerPolicyError,
    NodePolicies, OnBudgetExhausted, OnFailure, OnMaxAttempts, OnRepeatLimit, OnSkip, RepeatMode,
    RepeatPolicy, RepeatPolicyError, RetryOn, RetryPolicy, SimulationConfig,
};
pub use promise::{CombinatorLeaf, CombinatorLimits, PromiseCombinator, PromiseRef};
pub use readiness::{ReadinessFormula, ReadinessFormulaError};
pub use state::NodeExecutionState;
pub use subscriptions::{
    EventSubscription, RequestedWake, SubscriptionKind, SubscriptionState, Subscriptions,
    WakeReason,
};
pub use suspend::{ControlRequest, SuspendRequest, WaitTimeout};
pub use template::{NodeTemplate, TemplateBody};

#[cfg(test)]
pub(crate) use crate::domain::state::StateMutation;
#[cfg(test)]
pub(crate) use crate::domain::utils::JsonMap;
#[cfg(test)]
pub(crate) use crate::ports::SecretScope;
#[cfg(test)]
pub(crate) use chrono::DateTime;
#[cfg(test)]
pub(crate) use serde_json::Value;
#[cfg(test)]
pub(crate) use std::cmp::Reverse;
#[cfg(test)]
pub(crate) use std::collections::HashMap;
#[cfg(test)]
pub(crate) use std::sync::Arc;
