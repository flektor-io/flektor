//! Deterministic workflow compilation, graph planning, and readiness analysis.
//!
//! A [`ValidatedDocument`](crate::validate::ValidatedDocument) is
//! compiled into a reusable graph and then used to build execution-specific
//! planner state. Runtime mutation and durable transitions are delegated
//! through contracts.

mod compiler;
mod control;
mod control_flow;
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
pub use headless::{
    HeadlessExecutor, PartialExecutionError, PartialExecutionLimits, PartialExecutionResult,
    PartialStopReason, PartialTransition, PlannerInspection, PlannerNodeInspection,
};
pub use inline::{InlineEligibility, MAX_INLINE_CHAIN};
pub use plan_state::{PlanState, SkippedNode};
pub use planner::Planner;
pub use transition::{KernelTransition, NodeCompletion, TransitionInput, TransitionKernel};
pub use types::RepeatDecision;
pub use types::{
    CompiledWorkflow, CompiledWorkflowKey, Node, Options, PlanGraph, PlannerResolutionError,
    ScheduledNode, StatusCounts, WorkflowCompilerStats,
};

use crate::domain::state::TimelineEntry;
use crate::domain::utils::JsonMap;
use serde_json::Value;
use std::collections::BTreeMap;

pub fn weighted_choices_from_timeline(timeline: &[TimelineEntry]) -> BTreeMap<String, JsonMap> {
    let mut choices = BTreeMap::new();
    for entry in timeline {
        let Some(leaves) = entry
            .matched_trigger
            .get("leaves")
            .and_then(Value::as_array)
        else {
            continue;
        };
        for leaf in leaves {
            let Some(choice) = leaf.get("weightedChoice").and_then(Value::as_object) else {
                continue;
            };
            let Some(menu) = choice.get("menu").and_then(Value::as_str) else {
                continue;
            };
            choices.insert(menu.to_owned(), choice.clone());
        }
    }
    choices
}

pub fn failure_route_choices_from_timeline(timeline: &[TimelineEntry]) -> BTreeMap<String, usize> {
    let mut choices = BTreeMap::new();
    for entry in timeline {
        let Some(leaves) = entry
            .matched_trigger
            .get("leaves")
            .and_then(Value::as_array)
        else {
            continue;
        };
        for leaf in leaves {
            let Some(route) = leaf.get("failureRoute") else {
                continue;
            };
            let (Some(source), Some(edge_index)) = (
                route.get("source").and_then(Value::as_str),
                route.get("edgeIndex").and_then(Value::as_u64),
            ) else {
                continue;
            };
            if let Ok(edge_index) = usize::try_from(edge_index) {
                choices.insert(source.to_owned(), edge_index);
            }
        }
    }
    choices
}
