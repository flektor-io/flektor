use std::borrow::Cow;

use crate::domain::state::{StreamRunPhase, StreamWindowStatus, Timeline};

use crate::application::plan as planner;
use crate::telemetry::Metrics;

use crate::contracts::platform::MonotonicInstant;

use crate::domain::state::{
    ControlStepPhase, ErrorAttribution, ExpressionFunctionMemoEntry, TryStepStatus,
};

use crate::domain::node::WakeReason;
use crate::domain::workflow::WorkflowStatus;
use crate::engine::{
    DateTime, EventKind, ExecutionView, HashMap, HookMoment, Job, JobKind, JsonMap, JsonOps,
    NodeDefinition, NodeState, NodeStatus, STATE_CLAIMS, StateMapExt, TimelineEntry, Utc, Value,
};

pub(crate) trait RuntimeJobExt {
    fn registration_key(&self) -> String;
    fn node_spec(&self, snapshot: &ExecutionView) -> NodeDefinition;
    fn node_spec_ref<'a>(&'a self, snapshot: &'a ExecutionView) -> Cow<'a, NodeDefinition>;
    fn is_current_in(&self, snapshot: &ExecutionView) -> bool;
    fn current_control_step(&self, snapshot: &ExecutionView) -> Option<bool>;
    fn current_stream_wake(&self, snapshot: &ExecutionView) -> Option<bool>;
    fn current_stream_job(&self, snapshot: &ExecutionView) -> Option<bool>;
    fn current_pending_invocation(&self, snapshot: &ExecutionView) -> bool;
    /// Whether this event wake precedes the suspension of the step that waits for it.
    ///
    /// A step registers its wait before it commits its suspension, so a buffered event can enqueue
    /// the wake first. The wake is not current yet, but it must not be dropped.
    fn precedes_suspension(&self, snapshot: &ExecutionView) -> bool;
}

struct NodeSpecStage(MonotonicInstant);

impl Drop for NodeSpecStage {
    fn drop(&mut self) {
        Metrics::node_spec_observed(self.0.elapsed());
    }
}

impl RuntimeJobExt for Job {
    fn registration_key(&self) -> String {
        format!("{}::{}", self.execution.execution_id, self.invocation_id)
    }

    fn node_spec(&self, snapshot: &ExecutionView) -> NodeDefinition {
        self.node_spec_ref(snapshot).into_owned()
    }

    fn node_spec_ref<'a>(&'a self, snapshot: &'a ExecutionView) -> Cow<'a, NodeDefinition> {
        let _stage = NodeSpecStage(MonotonicInstant::now());
        if let JobKind::Hook { moment } = self.kind
            && let Some(node) = snapshot.definition.hooks.get(moment)
        {
            return Cow::Borrowed(node);
        }
        let found = snapshot
            .definition
            .nodes
            .iter()
            .find(|node| node.id == self.node.id.as_ref());
        if matches!(self.kind, JobKind::Compensate { .. }) {
            let mut node = found.cloned().unwrap_or_else(|| self.node.as_node_def());
            for (key, value) in &self.node.input {
                node.input.insert(key.clone(), value.clone());
            }
            return Cow::Owned(node);
        }
        match found {
            Some(node) => Cow::Borrowed(node),
            None => Cow::Owned(self.node.as_node_def()),
        }
    }

    fn is_current_in(&self, snapshot: &ExecutionView) -> bool {
        if !self.definition_hash.is_empty() && self.definition_hash != snapshot.definition_hash {
            return false;
        }
        if snapshot.generation != self.generation {
            return false;
        }
        if matches!(self.kind, JobKind::CancelOn { .. }) {
            return !snapshot.status.is_terminal();
        }
        if matches!(self.kind, JobKind::PublishEvent) {
            return true;
        }
        if matches!(self.kind, JobKind::WorkflowCallCancellation) {
            return snapshot.control.cancellation_requested
                || snapshot.status == WorkflowStatus::Cancelled;
        }
        if let Some(current) = self.current_control_step(snapshot) {
            return current;
        }
        if let Some(current) = self.current_stream_wake(snapshot) {
            return current;
        }
        if let Some(current) = self.current_stream_job(snapshot) {
            return current;
        }
        self.current_pending_invocation(snapshot)
    }

    fn current_control_step(&self, snapshot: &ExecutionView) -> Option<bool> {
        let JobKind::ControlStep {
            control_id,
            phase,
            index,
            ..
        } = &self.kind
        else {
            return None;
        };
        let Some(try_run) = snapshot.control.try_runs.get(control_id) else {
            return Some(false);
        };
        Some(match phase {
            ControlStepPhase::Body => {
                !try_run.finished
                    && try_run
                        .body
                        .get(*index)
                        .is_some_and(|step| step.status == TryStepStatus::Pending)
            }
            ControlStepPhase::Compensation => {
                !try_run.finished
                    && try_run
                        .compensations
                        .get(*index)
                        .is_some_and(|step| step.status == TryStepStatus::Pending)
            }
            ControlStepPhase::Finally => {
                !try_run.finished
                    && try_run
                        .finally
                        .get(*index)
                        .is_some_and(|step| step.status == TryStepStatus::Pending)
            }
            ControlStepPhase::Resume => try_run.finished,
        })
    }

    fn current_stream_wake(&self, snapshot: &ExecutionView) -> Option<bool> {
        let JobKind::Wake { payload, .. } = &self.kind else {
            return None;
        };
        let control_id = payload
            .stream_delivery
            .as_ref()
            .map(|delivery| delivery.control_id.as_str())
            .or_else(|| payload.event.get("streamControlId").and_then(Value::as_str))?;
        if snapshot.control.pause_requested || snapshot.status.is_terminal() {
            return Some(false);
        }
        let Some(run) = snapshot.control.stream_runs.get(control_id) else {
            return Some(false);
        };
        if run.cancel_requested
            || run.pause_requested
            || !matches!(run.phase, StreamRunPhase::Active | StreamRunPhase::Draining)
        {
            return Some(false);
        }
        let delivery_id = payload
            .stream_delivery
            .as_ref()
            .map(|delivery| delivery.delivery_id.as_str())
            .or_else(|| {
                payload
                    .event
                    .get("streamDeliveryId")
                    .and_then(Value::as_str)
            });
        if let Some(delivery_id) = delivery_id {
            let Some(window) = run.pending_windows.get(delivery_id) else {
                return Some(false);
            };
            return Some(
                window.status == StreamWindowStatus::Pending
                    && payload
                        .stream_delivery
                        .as_ref()
                        .map(|delivery| u64::from(delivery.retry_attempt))
                        .or_else(|| {
                            payload
                                .event
                                .get("streamRetryAttempt")
                                .and_then(Value::as_u64)
                        })
                        .is_none_or(|attempt| u64::from(window.attempts) == attempt),
            );
        }
        Some(
            payload
                .event
                .get("streamPollGeneration")
                .and_then(Value::as_u64)
                .is_some_and(|generation| run.poll_generation == generation),
        )
    }

    fn current_stream_job(&self, snapshot: &ExecutionView) -> Option<bool> {
        match &self.kind {
            JobKind::StreamCoordinator { control_id } => Some(
                !snapshot.control.pause_requested
                    && snapshot
                        .control
                        .stream_runs
                        .get(control_id)
                        .is_some_and(|run| {
                            matches!(
                                run.phase,
                                StreamRunPhase::Active
                                    | StreamRunPhase::Draining
                                    | StreamRunPhase::Finishing
                            ) && !run.pause_requested
                                && !run.cancel_requested
                        }),
            ),
            JobKind::StreamWindow {
                control_id,
                delivery_id,
            } => Some(
                !snapshot.control.pause_requested
                    && snapshot
                        .control
                        .stream_runs
                        .get(control_id)
                        .and_then(|run| run.pending_windows.get(delivery_id))
                        .is_some_and(|window| {
                            snapshot
                                .control
                                .stream_runs
                                .get(control_id)
                                .is_some_and(|run| {
                                    !run.pause_requested
                                        && !run.cancel_requested
                                        && matches!(
                                            run.phase,
                                            StreamRunPhase::Active | StreamRunPhase::Draining
                                        )
                                })
                                && matches!(
                                    window.status,
                                    StreamWindowStatus::Pending | StreamWindowStatus::Running
                                )
                        }),
            ),
            _ => None,
        }
    }

    fn current_pending_invocation(&self, snapshot: &ExecutionView) -> bool {
        let key = match &self.kind {
            JobKind::Hook { moment } => (moment).pending_key(),
            _ => self.node.id.to_string(),
        };
        let Some(invocation_id) = snapshot.pending_invocations.get(&key) else {
            return false;
        };
        if invocation_id != self.invocation_id.as_ref() {
            return false;
        }
        let node_status = snapshot
            .nodes
            .get(self.node.id.as_ref())
            .map(|node| node.status);
        match &self.kind {
            JobKind::Hook { moment } => !snapshot
                .hook_results
                .iter()
                .any(|result| result.moment == *moment),
            JobKind::Run | JobKind::Compensate { .. } => node_status == Some(NodeStatus::Running),
            JobKind::Wake { .. } => node_status == Some(NodeStatus::Waiting),
            JobKind::ExtensionWake { extension_id, .. } => {
                node_status == Some(NodeStatus::Waiting)
                    || (snapshot
                        .program
                        .as_ref()
                        .is_some_and(|program| program.owner_key == *extension_id)
                        && node_status == Some(NodeStatus::Running))
            }
            JobKind::CancelOn { .. } => !snapshot.status.is_terminal(),
            JobKind::ControlStep { .. } => true,
            JobKind::StreamCoordinator { .. }
            | JobKind::StreamWindow { .. }
            | JobKind::WorkflowCallCancellation
            | JobKind::PublishEvent => true,
        }
    }

    fn precedes_suspension(&self, snapshot: &ExecutionView) -> bool {
        matches!(
            self.kind,
            JobKind::Wake {
                reason: WakeReason::Event,
                ..
            }
        ) && (self.definition_hash.is_empty() || self.definition_hash == snapshot.definition_hash)
            && self.generation == snapshot.generation
            && snapshot
                .pending_invocations
                .get(self.node.id.as_ref())
                .is_some_and(|invocation_id| invocation_id == self.invocation_id.as_ref())
            && snapshot
                .nodes
                .get(self.node.id.as_ref())
                .is_some_and(|node| node.status == NodeStatus::Running)
    }
}

pub(crate) fn same_registration(existing: Option<&Value>, candidate: &Value, key: &str) -> bool {
    existing
        .and_then(|value| value.get("registrationKey"))
        .and_then(Value::as_str)
        .is_some_and(|value| value == key)
        && existing == Some(candidate)
}

/// Reserved keys of a lifecycle hook in an execution's pending invocations and node names.
pub(crate) trait HookMomentExt {
    fn pending_key(self) -> String;
    fn node_id(self, name: &str) -> String;
}

impl HookMomentExt for HookMoment {
    fn pending_key(self) -> String {
        format!("__flektor_hook:{self:?}").to_ascii_lowercase()
    }

    fn node_id(self, name: &str) -> String {
        format!("__flektor_hook:{self:?}:{name}").to_ascii_lowercase()
    }
}

pub(crate) trait RuntimeTimelineExt {
    /// Returns the expression function results recorded for the current start of `node_id`: the
    /// latest `ExpressionFunctionResultsRecorded` entry appended after its last `NodeStarted`
    /// entry, or the results carried by that start entry when none was appended.
    fn recorded_expression_function_results(
        &self,
        node_id: &str,
    ) -> Vec<ExpressionFunctionMemoEntry>;
    fn append_node_starts(
        &mut self,
        nodes: &[planner::ScheduledNode],
        at: DateTime<Utc>,
        scheduling_batch_index: i32,
    );
}

impl RuntimeTimelineExt for Timeline {
    fn recorded_expression_function_results(
        &self,
        node_id: &str,
    ) -> Vec<ExpressionFunctionMemoEntry> {
        self.iter()
            .rev()
            .filter(|entry| entry.node_id == node_id)
            .find(|entry| {
                matches!(
                    entry.kind,
                    EventKind::ExpressionFunctionResultsRecorded | EventKind::NodeStarted
                )
            })
            .map(|entry| entry.expression_function_results.clone())
            .unwrap_or_default()
    }

    fn append_node_starts(
        &mut self,
        nodes: &[planner::ScheduledNode],
        at: DateTime<Utc>,
        scheduling_batch_index: i32,
    ) {
        for item in nodes {
            self.push(TimelineEntry {
                kind: EventKind::NodeStarted,
                node_id: item.spec.id.clone(),
                at,
                scheduling_batch_index,
                matched_trigger_rule_index: item.matched_trigger_rule_index,
                matched_trigger: item.matched_trigger.clone().into(),
                ..TimelineEntry::default()
            });
        }
    }
}

pub(crate) trait RuntimeViewExt {
    fn hook_moment_for_invocation(&self, invocation_id: &str) -> Option<HookMoment>;
    /// Applies planner statuses to the typed node map, the only status source read back by claims,
    /// currentness checks, and planner restoration. A pending node without a record stays absent,
    /// which reads the same as pending.
    fn apply_node_statuses(&mut self, statuses: &HashMap<String, NodeStatus>);
    /// Stores the nodes that `completed` made fail before they started, which no job reports.
    ///
    /// The timeline must already contain `transitions`. Returns whether there was such a node.
    fn store_unstarted_failures(&mut self, completed: &str, transitions: &[TimelineEntry]) -> bool;
    /// The recorded claims without the claim of `invocation_id`.
    fn claims_without(&self, invocation_id: &str) -> Value;
    fn node_start_time(&self, name: &str) -> Option<DateTime<Utc>>;
    fn node_started_at(&self, name: &str) -> Option<DateTime<Utc>>;
    fn node_start_entry(&self, node_id: &str) -> Option<&TimelineEntry>;
    fn node_batch_index(&self, node_id: &str) -> i32;
    fn node_trigger_rule_index(&self, node_id: &str) -> i32;
    fn node_trigger(&self, node_id: &str) -> JsonMap;
    /// Batch index, trigger rule index, and trigger of the latest start, read in one scan.
    fn completion_batch_index(&self, node_id: &str) -> (i32, i32, JsonMap);
    /// Keeps an execution running while a subscription is active.
    fn settled_status(&self, status: WorkflowStatus) -> WorkflowStatus;
}

impl RuntimeViewExt for ExecutionView {
    fn hook_moment_for_invocation(&self, invocation_id: &str) -> Option<HookMoment> {
        HookMoment::ALL.into_iter().find(|moment| {
            self.pending_invocations
                .get(&moment.pending_key())
                .is_some_and(|current| current == invocation_id)
        })
    }

    fn apply_node_statuses(&mut self, statuses: &HashMap<String, NodeStatus>) {
        for (name, status) in statuses {
            match self.nodes_mut().get_mut(name) {
                Some(node) => node.status = *status,
                None if *status != NodeStatus::Pending => {
                    self.nodes_mut().insert(
                        name.clone(),
                        NodeState {
                            name: name.clone(),
                            status: *status,
                            ..NodeState::default()
                        },
                    );
                }
                None => {}
            }
        }
    }

    fn store_unstarted_failures(&mut self, completed: &str, transitions: &[TimelineEntry]) -> bool {
        let mut stored = false;
        for entry in transitions {
            let Some(failure) = &entry.failure else {
                continue;
            };
            if entry.kind != EventKind::NodeFinished || entry.node_id == completed {
                continue;
            }
            stored = true;
            let operation = self
                .definition
                .nodes
                .iter()
                .find(|node| node.id == entry.node_id)
                .map(|node| node.operation.to_string())
                .unwrap_or_default();
            let parent = self
                .timeline
                .iter()
                .rev()
                .find_map(|entry| entry.attribution.as_ref().map(|item| item.id.clone()));
            let attribution = ErrorAttribution::from_failure(
                &format!(
                    "{}:{}:{}:0",
                    self.execution.execution_id, self.revision, entry.node_id
                ),
                &operation,
                &entry.node_id,
                failure,
                parent,
            );
            self.timeline_mut().update_last(
                |item| item.kind == EventKind::NodeFinished && item.node_id == entry.node_id,
                |item| item.attribution = Some(attribution.clone()),
            );
            self.nodes_mut().insert(
                entry.node_id.clone(),
                NodeState {
                    name: entry.node_id.clone(),
                    status: NodeStatus::Failed,
                    error: failure.message.clone(),
                    started_at: entry.at,
                    finished_at: entry.at,
                    ..NodeState::default()
                },
            );
        }
        stored
    }

    fn claims_without(&self, invocation_id: &str) -> Value {
        let mut claims = JsonOps::object_map(self.state.get(STATE_CLAIMS));
        claims.remove(invocation_id);
        Value::Object(claims)
    }

    fn node_start_time(&self, name: &str) -> Option<DateTime<Utc>> {
        self.nodes
            .get(name)
            .map(|node| node.started_at)
            .filter(|started_at| *started_at != DateTime::<Utc>::default())
            .or_else(|| self.node_started_at(name))
    }

    fn node_started_at(&self, name: &str) -> Option<DateTime<Utc>> {
        let mut scanned = 0usize;
        let found = self
            .timeline
            .iter()
            .inspect(|_| scanned += 1)
            .find(|entry| entry.node_id == name && entry.kind == EventKind::NodeStarted)
            .map(|entry| entry.at);
        Metrics::timeline_scanned(scanned);
        found
    }

    fn node_start_entry(&self, node_id: &str) -> Option<&TimelineEntry> {
        let mut scanned = 0usize;
        let found = self
            .timeline
            .iter()
            .rev()
            .inspect(|_| scanned += 1)
            .find(|entry| entry.kind == EventKind::NodeStarted && entry.node_id == node_id);
        Metrics::timeline_scanned(scanned);
        found
    }

    fn node_batch_index(&self, node_id: &str) -> i32 {
        self.node_start_entry(node_id)
            .map(|entry| entry.scheduling_batch_index)
            .unwrap_or_default()
    }

    fn node_trigger_rule_index(&self, node_id: &str) -> i32 {
        self.node_start_entry(node_id)
            .map(|entry| entry.matched_trigger_rule_index)
            .unwrap_or_default()
    }

    fn node_trigger(&self, node_id: &str) -> JsonMap {
        self.node_start_entry(node_id)
            .map(|entry| (*entry.matched_trigger).clone())
            .unwrap_or_default()
    }

    fn completion_batch_index(&self, node_id: &str) -> (i32, i32, JsonMap) {
        self.node_start_entry(node_id)
            .map(|entry| {
                (
                    entry.scheduling_batch_index,
                    entry.matched_trigger_rule_index,
                    (*entry.matched_trigger).clone(),
                )
            })
            .unwrap_or_default()
    }

    fn settled_status(&self, status: WorkflowStatus) -> WorkflowStatus {
        let subscriptions = self.state.subscriptions();
        if status.is_terminal() && subscriptions.active_count() > 0 {
            return WorkflowStatus::Running;
        }
        status
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use crate::domain::context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeId, TransitionId,
    };
    use crate::domain::node::WakeReason;
    use crate::domain::state::{ExpressionFunctionMemoEntry, JobNodeRef, NodeState, WakePayload};
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NORMALIZED_SCHEMA_VERSION,
        StreamDelivery,
    };
    use std::sync::Arc;

    use crate::domain::state::{
        ControlStepPhase, StreamRunPhase, StreamRunState, StreamWindowState, StreamWindowStatus,
        TryRunState, TryStepState, TryStepStatus,
    };
    use crate::engine::core::{
        DateTime, EventKind, ExecutionView, HookMoment, Job, JobKind, JsonMap, NodeDefinition,
        NodeStatus, RuntimeJobExt, RuntimeTimelineExt, RuntimeViewExt, STATE_CLAIMS, Timeline,
        TimelineEntry, Utc, same_registration,
    };
    use serde_json::json;

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "core-tests", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "core-tests", "event_schema": {"type": "object"}},
                "nodes": []
            },
            "event": {}, "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
            "state": {}, "status": "running", "revision": 1,
            "pending_invocations": {}, "timeline": [], "nodes": {}
        }))
        .expect("view")
    }

    fn job(kind: JobKind) -> Job {
        Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("core-tests", "run-0").expect("execution"),
            invocation_id: InvocationId::new("inv-0").expect("invocation id"),
            namespace: String::new(),
            environment: String::new(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new("transition-0").expect("transition id"),
            node: JobNodeRef::named("node").expect("node id"),
            kind,
        }
    }

    #[test]
    fn node_spec_ref_borrows_known_nodes_and_hooks_and_owns_synthesized_specs() {
        let mut snapshot = view();
        let node = NodeDefinition {
            id: "node".into(),
            ..NodeDefinition::default()
        };
        let hook = NodeDefinition {
            id: "init".into(),
            ..NodeDefinition::default()
        };
        let mut definition = (*snapshot.definition).clone();
        definition.nodes.push(node);
        definition.hooks.init = Some(Box::new(hook));
        snapshot.definition = Arc::new(definition);
        let known = job(JobKind::Run);
        let mut missing = job(JobKind::Run);
        missing.node.id = NodeId::new("absent").expect("node id");
        let mut hook_job = job(JobKind::Hook {
            moment: HookMoment::Init,
        });
        hook_job.node.id = NodeId::new("init").expect("node id");
        let compensate = job(JobKind::Compensate {
            for_node: "node".into(),
        });

        let known_spec = known.node_spec_ref(&snapshot);
        let missing_spec = missing.node_spec_ref(&snapshot);
        let hook_spec = hook_job.node_spec_ref(&snapshot);
        let compensate_spec = compensate.node_spec_ref(&snapshot);

        assert!(matches!(known_spec, Cow::Borrowed(_)));
        assert!(matches!(hook_spec, Cow::Borrowed(_)));
        assert!(matches!(missing_spec, Cow::Owned(_)));
        assert!(matches!(compensate_spec, Cow::Owned(_)));
        assert_eq!(known_spec.id, "node");
        assert_eq!(known.node_spec(&snapshot), known_spec.into_owned());
    }

    #[test]
    fn core_helpers_resolve_specs_timelines_claims_and_current_job_variants() {
        let mut snapshot = view();
        let now = Utc::now();
        let node = NodeDefinition {
            id: "node".into(),
            input: JsonMap::from_iter([("base".into(), json!(true))]),
            ..NodeDefinition::default()
        };
        let hook = NodeDefinition {
            id: "init".into(),
            ..NodeDefinition::default()
        };
        let mut definition = (*snapshot.definition).clone();
        definition.nodes.push(node);
        definition.hooks.init = Some(Box::new(hook));
        snapshot.definition = Arc::new(definition);

        let mut compensate = job(JobKind::Compensate {
            for_node: "node".into(),
        });
        compensate.node.id = NodeId::new("node").expect("node id");
        compensate.node.input.insert("extra".into(), json!(1));
        assert_eq!(compensate.node_spec(&snapshot).input["extra"], json!(1));
        let mut hook_job = job(JobKind::Hook {
            moment: HookMoment::Init,
        });
        hook_job.node.id = NodeId::new("init").expect("node id");
        assert_eq!(hook_job.node_spec(&snapshot).id, "init");
        assert_eq!(hook_job.registration_key(), "core-tests::inv-0");
        assert_eq!(
            ExecutionView::invocation_id("core-tests", 2, "node"),
            "core-tests:2:node"
        );

        snapshot
            .pending_invocations
            .insert("node".into(), "inv-0".into());
        snapshot.nodes_mut().insert(
            "node".into(),
            NodeState {
                name: "node".into(),
                status: NodeStatus::Running,
                ..NodeState::default()
            },
        );
        assert!(job(JobKind::Run).is_current_in(&snapshot));
        let mut wrong_hash = job(JobKind::Run);
        wrong_hash.definition_hash = DefinitionHash::new("different").expect("definition hash");
        assert!(!wrong_hash.is_current_in(&snapshot));
        let mut wrong_generation = job(JobKind::Run);
        wrong_generation.generation = 1;
        assert!(!wrong_generation.is_current_in(&snapshot));
        let mut wake = job(JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload::default(),
        });
        snapshot
            .nodes_mut()
            .get_mut("node")
            .expect("node state")
            .status = NodeStatus::Waiting;
        assert!(wake.is_current_in(&snapshot));
        snapshot
            .pending_invocations
            .insert("node".into(), "wrong".into());
        assert!(!wake.is_current_in(&snapshot));
        snapshot
            .pending_invocations
            .insert("node".into(), "inv-0".into());
        wake.invocation_id = InvocationId::new("wrong").expect("invocation id");
        assert!(!wake.is_current_in(&snapshot));
        snapshot.pending_invocations.clear();
        assert!(!wake.is_current_in(&snapshot));

        let try_run = TryRunState {
            control_id: "try".into(),
            body: vec![TryStepState {
                status: TryStepStatus::Pending,
                ..TryStepState::default()
            }],
            ..TryRunState::default()
        };
        snapshot.control.try_runs.insert("try".into(), try_run);
        let control = job(JobKind::ControlStep {
            control_id: "try".into(),
            parent_node: "node".into(),
            phase: ControlStepPhase::Body,
            index: 0,
        });
        assert!(control.is_current_in(&snapshot));
        let out_of_range = job(JobKind::ControlStep {
            control_id: "try".into(),
            parent_node: "node".into(),
            phase: ControlStepPhase::Body,
            index: 2,
        });
        assert!(!out_of_range.is_current_in(&snapshot));

        snapshot
            .control
            .try_runs
            .get_mut("try")
            .expect("try")
            .finally = vec![TryStepState {
            status: TryStepStatus::Pending,
            ..TryStepState::default()
        }];
        let finally = job(JobKind::ControlStep {
            control_id: "try".into(),
            parent_node: "node".into(),
            phase: ControlStepPhase::Finally,
            index: 0,
        });
        assert!(finally.is_current_in(&snapshot));
        snapshot
            .control
            .try_runs
            .get_mut("try")
            .expect("try")
            .finally[0]
            .status = TryStepStatus::Completed;
        assert!(!finally.is_current_in(&snapshot));

        snapshot
            .control
            .try_runs
            .get_mut("try")
            .expect("try")
            .finished = true;
        let resume = job(JobKind::ControlStep {
            control_id: "try".into(),
            parent_node: "node".into(),
            phase: ControlStepPhase::Resume,
            index: 0,
        });
        assert!(resume.is_current_in(&snapshot));

        assert!(same_registration(
            Some(&json!({"registrationKey": "k"})),
            &json!({"registrationKey": "k"}),
            "k"
        ));
        assert!(!same_registration(
            None,
            &json!({"registrationKey": "k"}),
            "k"
        ));
        snapshot
            .state
            .insert(STATE_CLAIMS.into(), json!({"inv-0": true, "other": true}));
        let cleared = snapshot.claims_without("inv-0");
        assert_eq!(cleared["other"], json!(true));
        assert!(cleared.get("inv-0").is_none());

        snapshot.nodes_mut().insert(
            "node".into(),
            NodeState {
                started_at: now,
                ..NodeState::default()
            },
        );
        assert_eq!(snapshot.node_start_time("node"), Some(now));
        snapshot
            .nodes_mut()
            .get_mut("node")
            .expect("node")
            .started_at = DateTime::default();
        snapshot.timeline_mut().push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: "node".into(),
            at: now,
            scheduling_batch_index: 4,
            matched_trigger_rule_index: 3,
            matched_trigger: JsonMap::from_iter([("x".into(), json!(1))]).into(),
            ..TimelineEntry::default()
        });
        assert_eq!(snapshot.node_started_at("node"), Some(now));
        assert_eq!(snapshot.node_batch_index("node"), 4);
        assert_eq!(snapshot.node_trigger_rule_index("node"), 3);
        assert_eq!(snapshot.node_trigger("node")["x"], json!(1));
        assert_eq!(snapshot.timeline.next_scheduling_batch_index(), 5);
    }

    #[test]
    fn scheduled_stream_rate_wake_accepts_pending_window_and_rejects_running_window() {
        // Arrange
        let mut snapshot = view();
        let delivery_id = "delivery-1";
        snapshot.control.stream_runs.insert(
            "control-1".into(),
            StreamRunState {
                control_id: "control-1".into(),
                parent_node: "node".into(),
                configuration: json!({"schemaVersion": 1}),
                phase: StreamRunPhase::Active,
                pending_windows: [(
                    delivery_id.into(),
                    StreamWindowState {
                        status: StreamWindowStatus::Pending,
                        attempts: 4,
                        retry_at: Some(Utc::now()),
                        ..StreamWindowState::default()
                    },
                )]
                .into_iter()
                .collect(),
                ..StreamRunState::default()
            },
        );
        let rate_wake = job(JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload {
                stream_delivery: Some(StreamDelivery::new("control-1", delivery_id, 4)),
                ..WakePayload::default()
            },
        });

        // Act / Assert
        assert!(rate_wake.is_current_in(&snapshot));
        snapshot
            .control
            .stream_runs
            .get_mut("control-1")
            .expect("stream run")
            .pending_windows
            .get_mut(delivery_id)
            .expect("pending window")
            .status = StreamWindowStatus::Running;
        assert!(!rate_wake.is_current_in(&snapshot));
        let window = snapshot
            .control
            .stream_runs
            .get_mut("control-1")
            .expect("stream run")
            .pending_windows
            .get_mut(delivery_id)
            .expect("pending window");
        window.status = StreamWindowStatus::Pending;
        window.attempts = 5;
        assert!(!rate_wake.is_current_in(&snapshot));
    }

    #[test]
    fn recorded_expression_function_results_follow_the_latest_node_start() {
        // Arrange
        let memo = |result: i64| ExpressionFunctionMemoEntry {
            call_key: format!("sha256:{result}"),
            name: "app.answer".into(),
            version: "1".into(),
            result: json!(result),
        };
        let entry = |kind: EventKind, node: &str, results: Vec<ExpressionFunctionMemoEntry>| {
            TimelineEntry {
                kind,
                node_id: node.into(),
                expression_function_results: results,
                ..TimelineEntry::default()
            }
        };
        let appended = Timeline::from(vec![
            entry(EventKind::NodeStarted, "a", Vec::new()),
            entry(
                EventKind::ExpressionFunctionResultsRecorded,
                "a",
                vec![memo(1)],
            ),
            entry(
                EventKind::ExpressionFunctionResultsRecorded,
                "b",
                vec![memo(2)],
            ),
        ]);
        let carried = Timeline::from(vec![
            entry(
                EventKind::ExpressionFunctionResultsRecorded,
                "a",
                vec![memo(1)],
            ),
            entry(EventKind::NodeStarted, "a", vec![memo(3)]),
        ]);

        // Act
        let from_appended = appended.recorded_expression_function_results("a");
        let from_start = carried.recorded_expression_function_results("a");
        let missing = appended.recorded_expression_function_results("c");

        // Assert
        assert_eq!(from_appended, vec![memo(1)]);
        assert_eq!(from_start, vec![memo(3)]);
        assert!(missing.is_empty());
    }
}
