//! Workflow metrics emitted from newly committed node transitions.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(feature = "metrics")]
use flektor_core::application::workflow_metrics::ResolvedNodeMetrics;
use flektor_core::application::workflow_metrics::WorkflowMetricPlan;
#[cfg(feature = "metrics")]
use serde_json::Value;

#[cfg(feature = "metrics")]
use crate::contracts::telemetry::{BuiltInFamily, CustomMetricKind, WorkflowLabelGuard, names};
use crate::contracts::telemetry::{
    DynamicMetricRegistration, NodeMetricFacts, NodeMetricsObserver, WorkflowMetricsBudgets,
    WorkflowMetricsControl,
};
#[cfg(feature = "metrics")]
use crate::domain::runtime::SecretMode;
use crate::domain::state::{AttemptRecord, ExecutionView, NodeState};
#[cfg(feature = "metrics")]
use crate::expressions::Env;

struct CachedPlan {
    plan: WorkflowMetricPlan,
    _registration: Option<DynamicMetricRegistration>,
}

struct Cache {
    budgets: WorkflowMetricsBudgets,
    plans: HashMap<String, Arc<CachedPlan>>,
}

/// Per-engine policy cache. A budget change invalidates all resolved policies.
pub(crate) struct WorkflowMetricsState(Mutex<Cache>);

impl WorkflowMetricsState {
    pub(crate) fn new(budgets: WorkflowMetricsBudgets) -> Self {
        Self(Mutex::new(Cache {
            budgets,
            plans: HashMap::new(),
        }))
    }

    pub(crate) fn apply(&self, budgets: WorkflowMetricsBudgets) {
        let mut cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.budgets != budgets {
            cache.plans.clear();
            cache.budgets = budgets;
        }
    }

    fn plan(&self, view: &ExecutionView) -> Arc<CachedPlan> {
        let key = view.definition_hash.as_ref();
        let mut cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(plan) = cache.plans.get(key) {
            return Arc::clone(plan);
        }
        let mut plan = WorkflowMetricPlan::resolve(&view.definition, &cache.budgets);
        for issue in &plan.issues {
            tracing::warn!(code = issue.code, "workflow metric disabled by Host budget");
        }
        let registration = match DynamicMetricRegistration::register(&plan.descriptors) {
            Ok(registration) => Some(registration),
            Err(code) => {
                tracing::warn!(code, "workflow metrics disabled by descriptor conflict");
                plan.nodes.clear();
                None
            }
        };
        let plan = Arc::new(CachedPlan {
            plan,
            _registration: registration,
        });
        if cache.plans.len() >= 4096 {
            cache.plans.clear();
        }
        cache.plans.insert(key.into(), Arc::clone(&plan));
        plan
    }

    pub(crate) fn record(
        &self,
        view: &ExecutionView,
        node_id: &str,
        node: &NodeState,
        attempts: &[AttemptRecord],
        observer: Option<&dyn NodeMetricsObserver>,
        control: &WorkflowMetricsControl,
    ) {
        let declared = view.definition.workflow.metrics_policy.is_some()
            || view
                .definition
                .node(node_id)
                .is_some_and(|node| node.metrics.is_some());
        if !declared && observer.is_none() {
            return;
        }
        let duration_seconds = (node.finished_at - node.started_at)
            .num_milliseconds()
            .max(0) as f64
            / 1000.0;
        let queue_wait_seconds = attempts
            .iter()
            .find_map(|a| a.started_at)
            .map(|started| (started - node.started_at).num_milliseconds().max(0) as f64 / 1000.0);
        if let Some(observer) = observer {
            let attempt_seconds: Vec<_> = attempts
                .iter()
                .filter(|a| a.started_at.is_some())
                .filter_map(|a| a.execution_duration_ms.map(|ms| ms.max(0.0) / 1000.0))
                .collect();
            observer.node_completed(&NodeMetricFacts {
                workflow_id: &view.metadata.workflow_id,
                node_id,
                outcome: node.status.as_str(),
                duration_seconds,
                queue_wait_seconds,
                attempt_seconds: &attempt_seconds,
                attempts: node.attempts.max(0) as u64,
            });
        }
        if !declared {
            return;
        }
        self.apply(control.snapshot());
        let plan = self.plan(view);
        let Some(policy) = plan.plan.nodes.get(node_id) else {
            return;
        };
        #[cfg(feature = "metrics")]
        {
            let outcome = match node.status.as_str() {
                "succeeded" => "succeeded",
                "failed" => "failed",
                "cancelled" => "cancelled",
                _ => "other",
            };
            let workflow_id = WorkflowLabelGuard::global().label(&view.metadata.workflow_id);
            for family in &policy.built_in {
                match family {
                    BuiltInFamily::Duration => record_histogram_duration(
                        &workflow_id,
                        &policy.label,
                        outcome,
                        duration_seconds,
                    ),
                    BuiltInFamily::QueueWait => {
                        if let Some(wait) = queue_wait_seconds {
                            record_histogram_wait(&workflow_id, &policy.label, outcome, wait);
                        }
                    }
                    BuiltInFamily::AttemptDuration => {
                        for ms in attempts
                            .iter()
                            .filter(|a| a.started_at.is_some())
                            .filter_map(|a| a.execution_duration_ms)
                        {
                            record_histogram_attempt(
                                &workflow_id,
                                &policy.label,
                                outcome,
                                ms.max(0.0) / 1000.0,
                            );
                        }
                    }
                    BuiltInFamily::Attempts => record_attempts(
                        &workflow_id,
                        &policy.label,
                        outcome,
                        node.attempts.max(0) as u64,
                    ),
                    BuiltInFamily::Retries => record_retries(
                        &workflow_id,
                        &policy.label,
                        outcome,
                        node.attempts.saturating_sub(1).max(0) as u64,
                    ),
                }
            }
            if !policy.custom.is_empty() {
                record_custom(view, policy, outcome, &workflow_id);
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (policy, duration_seconds, queue_wait_seconds);
    }
}

#[cfg(feature = "metrics")]
fn record_histogram_duration(workflow: &str, node: &str, outcome: &str, value: f64) {
    metrics::histogram!(names::WORKFLOW_NODE_DURATION, "workflow_id" => workflow.to_owned(), "node" => node.to_owned(), "outcome" => outcome.to_owned()).record(value);
}

#[cfg(feature = "metrics")]
fn record_histogram_wait(workflow: &str, node: &str, outcome: &str, value: f64) {
    metrics::histogram!(names::WORKFLOW_NODE_QUEUE_WAIT, "workflow_id" => workflow.to_owned(), "node" => node.to_owned(), "outcome" => outcome.to_owned()).record(value);
}

#[cfg(feature = "metrics")]
fn record_histogram_attempt(workflow: &str, node: &str, outcome: &str, value: f64) {
    metrics::histogram!(names::WORKFLOW_NODE_ATTEMPT_DURATION, "workflow_id" => workflow.to_owned(), "node" => node.to_owned(), "outcome" => outcome.to_owned()).record(value);
}

#[cfg(feature = "metrics")]
fn record_attempts(workflow: &str, node: &str, outcome: &str, value: u64) {
    metrics::counter!(names::WORKFLOW_NODE_ATTEMPTS, "workflow_id" => workflow.to_owned(), "node" => node.to_owned(), "outcome" => outcome.to_owned()).increment(value);
}

#[cfg(feature = "metrics")]
fn record_retries(workflow: &str, node: &str, outcome: &str, value: u64) {
    metrics::counter!(names::WORKFLOW_NODE_RETRIES, "workflow_id" => workflow.to_owned(), "node" => node.to_owned(), "outcome" => outcome.to_owned()).increment(value);
}

#[cfg(feature = "metrics")]
fn record_custom(
    view: &ExecutionView,
    policy: &ResolvedNodeMetrics,
    outcome: &str,
    workflow_id: &str,
) {
    use metrics::{Key, Label, Level, Metadata};
    use std::collections::HashMap;

    let outputs: HashMap<_, _> = view
        .nodes
        .iter()
        .map(|(name, node)| (name.clone(), Value::Object(node.output.as_ref().clone())))
        .collect();
    let event = Value::Object(view.event.as_ref().clone());
    let context = Value::Object(view.context.as_ref().clone());
    let env = Env {
        event: &event,
        context: &context,
        outputs: &outputs,
        execution: &view.metadata,
        variables: &view.variables,
        config: &view.config,
        secrets: SecretMode::Deny,
        ..Env::empty()
    };
    const METADATA: Metadata<'static> =
        Metadata::new("flektor_workflow_metrics", Level::INFO, None);
    for metric in &policy.custom {
        let Some(value) = metric.value(&env) else {
            continue;
        };
        let mut labels = vec![
            Label::new("workflow_id", workflow_id.to_owned()),
            Label::new("node", policy.label.clone()),
            Label::new("outcome", outcome.to_owned()),
        ];
        labels.extend(
            metric
                .dimensions
                .iter()
                .map(|dimension| Label::new(dimension.key.clone(), dimension.evaluate(&env))),
        );
        let key = Key::from_parts(metric.name.clone(), labels);
        // Names and labels were checked and registered at admission.
        metrics::with_recorder(|recorder| match metric.kind {
            CustomMetricKind::Counter if value >= 0.0 && value.fract() == 0.0 => {
                recorder
                    .register_counter(&key, &METADATA)
                    .increment(value as u64);
            }
            CustomMetricKind::Histogram => {
                recorder.register_histogram(&key, &METADATA).record(value)
            }
            CustomMetricKind::Counter => {}
        });
    }
}
