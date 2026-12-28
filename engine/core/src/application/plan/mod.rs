//! Deterministic workflow compilation, graph planning, and readiness analysis.
//!
//! A [`ValidatedDocument`](crate::validate::ValidatedDocument) is
//! compiled into a reusable graph and then used to build execution-specific
//! planner state. Runtime mutation and durable transitions are delegated
//! through contracts.

mod compiler;
mod control;
pub(crate) mod control_flow;
mod deferred_input;
#[cfg(test)]
pub(crate) mod fixtures;
mod headless;
mod inline;
mod node_outputs;
mod oracle;
mod plan_state;
mod planner;
mod readiness;
mod readiness_formula;
mod repetition;
mod timeline_facts;
mod transition;
mod types;

pub use compiler::WorkflowCompiler;
pub use control_flow::{
    BatchAggregation, BatchFailurePolicy, BatchPlan, ContinueAsNewPlan, ControlPlan,
    ControlPlanCompiler, ControlPlanError, FlowControlPlan, ForEachAggregate, ForEachAggregateMode,
    ForEachAggregateSource, ForEachErrorMode, ForEachPlan, HumanTaskPlan, LockMode, LockPlan,
    MAX_WHILE_ITERATIONS, MatchCasePlan, MatchDefaultPlan, MatchPlan, PromiseCombinatorMode,
    PromiseCombinatorSpec, PromiseMode, PromisePlan, PublishEventPlan, SignalConflict, SignalPlan,
    StreamPlan, TryPlan, WaitCallbackPlan, WhileLimit, WhilePlan,
};
pub use deferred_input::DeferredInput;
pub use headless::{
    HeadlessExecutor, PartialExecutionError, PartialExecutionLimits, PartialExecutionResult,
    PartialStopReason, PartialTransition, PlannerInspection, PlannerNodeInspection,
};
pub use inline::{InlineEligibility, MAX_INLINE_CHAIN};
pub use plan_state::{PlanState, SkippedNode};
pub use planner::Planner;
pub use timeline_facts::{failure_route_choices_from_timeline, weighted_choices_from_timeline};
pub use transition::{KernelTransition, NodeCompletion, TransitionInput, TransitionKernel};
pub use types::RepeatDecision;
pub use types::{
    CompiledWorkflow, CompiledWorkflowKey, Node, Options, PlanGraph, PlannerResolutionError,
    ScheduledNode, StatusCounts, WorkflowCompilerStats,
};
