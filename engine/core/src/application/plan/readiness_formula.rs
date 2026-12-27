use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::context::DurableRng;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, OnSkip, ReadinessFormula};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::NodeStatus as Status;
use crate::domain::workflow::graph::ReadinessGraph;
use crate::domain::workflow::{EdgeErrorFilter, NodeStatus, SkipReason};
use crate::expressions::{AtReference, Env, ExpressionResolver};
use crate::plan::Planner;
use crate::plan::ScheduledNode;
use crate::plan::types::{NodeId, ReadyNodeSet};
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::iter::{empty as IterEmpty, once as IterOnce};
use std::ptr::eq as PtrEq;
use std::sync::Arc;

pub(crate) const MATCHED_TRIGGER_SCHEMA: u32 = 1;

/// What the planner does with a node whose condition cannot be evaluated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnevaluableCondition {
    /// Schedules nothing and reports the error, so that a start can be rejected.
    Report,
    /// Fails the node, so that the completion that reached it is still saved.
    FailNode,
}

struct AnyChoice<'a> {
    formula: &'a ReadinessFormula,
    child_index: usize,
}

impl Planner {
    #[doc(hidden)]
    pub fn explain_readiness(&self, node_id: &str) -> Result<Value, CoreError> {
        let Some(node) = self.node_of(node_id) else {
            return Err(CoreError::InvalidCommand {
                reason: "readiness node is not part of the compiled workflow".into(),
            });
        };
        let environment = self.expression_environment();
        let (formula, state) = match node.readiness.as_ref() {
            Some(formula) => {
                let (explanation, state) = self.explain_readiness_formula(formula, &environment)?;
                (Some(explanation), state)
            }
            None if self
                .graph
                .id_of(node_id)
                .is_some_and(|id| self.graph.flags.is_entry(id)) =>
            {
                (None, "satisfied")
            }
            None => (None, "waiting"),
        };
        Ok(serde_json::json!({
            "node": node_id,
            "ready": state == "satisfied",
            "state": state,
            "terms": formula,
        }))
    }

    fn explain_readiness_formula(
        &self,
        formula: &ReadinessFormula,
        environment: &Env<'_>,
    ) -> Result<(Value, &'static str), CoreError> {
        match formula {
            ReadinessFormula::All(children) => {
                let mut terms = Vec::with_capacity(children.len());
                let mut states = Vec::with_capacity(children.len());
                for child in children {
                    let (term, state) = self.explain_readiness_formula(child, environment)?;
                    terms.push(term);
                    states.push(state);
                }
                let state = if states.contains(&"impossible") {
                    "impossible"
                } else if states.iter().all(|state| *state == "satisfied") {
                    "satisfied"
                } else {
                    "waiting"
                };
                Ok((serde_json::json!({"all": terms, "state": state}), state))
            }
            ReadinessFormula::Any(children) => {
                let mut terms = Vec::with_capacity(children.len());
                let mut states = Vec::with_capacity(children.len());
                for child in children {
                    let (term, state) = self.explain_readiness_formula(child, environment)?;
                    terms.push(term);
                    states.push(state);
                }
                let state = if states.contains(&"satisfied") {
                    "satisfied"
                } else if states.iter().all(|state| *state == "impossible") {
                    "impossible"
                } else {
                    "waiting"
                };
                Ok((serde_json::json!({"any": terms, "state": state}), state))
            }
            ReadinessFormula::Event { event, .. } => {
                let Some(upstream_event) = event.strip_prefix("node.") else {
                    let state = if self.trigger_satisfied(formula, environment)? {
                        "satisfied"
                    } else {
                        "waiting"
                    };
                    return Ok((serde_json::json!({"event": event, "state": state}), state));
                };
                let Some((upstream, expected_status)) = upstream_event.rsplit_once('.') else {
                    return Ok((
                        serde_json::json!({"event": event, "state": "waiting"}),
                        "waiting",
                    ));
                };
                let upstream_status = self.status(upstream);
                let expected = match expected_status {
                    "succeeded" => Some(NodeStatus::Succeeded),
                    "failed" => Some(NodeStatus::Failed),
                    "skipped" => Some(NodeStatus::Skipped),
                    "timed_out" => Some(NodeStatus::Succeeded),
                    _ => None,
                };
                let state = match (upstream_status, expected) {
                    (Some(status), Some(expected)) if status == expected => {
                        if self.trigger_satisfied(formula, environment)? {
                            "satisfied"
                        } else {
                            "impossible"
                        }
                    }
                    (Some(status), Some(_)) if status.is_terminal() => "impossible",
                    (Some(_), Some(_)) => "waiting",
                    (None, _) => "impossible",
                    _ => "waiting",
                };
                Ok((
                    serde_json::json!({
                        "upstream": upstream,
                        "on": expected_status,
                        "upstreamStatus": upstream_status.map(NodeStatus::as_str),
                        "state": state,
                    }),
                    state,
                ))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn ready_scheduled_full_oracle(&mut self) -> Vec<ScheduledNode> {
        let candidates = (0..self.graph.nodes.len()).map(NodeId::from_index);
        self.ready_scheduled_for(candidates, UnevaluableCondition::FailNode)
    }

    pub(crate) fn ready_scheduled(&mut self) -> Vec<ScheduledNode> {
        let candidates = self.graph.entry_nodes.clone();
        self.ready_scheduled_for(candidates, UnevaluableCondition::Report)
    }

    pub(crate) fn ready_scheduled_from(&mut self, source: &str) -> Vec<ScheduledNode> {
        let Some(id) = self.graph.id_of(source) else {
            Metrics::readiness_observed(0, 0);
            return self.ready_scheduled_for(IterEmpty(), UnevaluableCondition::FailNode);
        };
        let dependents = self.graph.dependents_of(id);
        let dependent_count = dependents.len();
        Metrics::readiness_observed(0, dependent_count);
        match dependent_count {
            0 => self.ready_scheduled_for(IterEmpty(), UnevaluableCondition::FailNode),
            1 => self.ready_scheduled_for(IterOnce(dependents[0]), UnevaluableCondition::FailNode),
            _ => self.ready_scheduled_for(dependents.to_vec(), UnevaluableCondition::FailNode),
        }
    }

    pub(crate) fn ready_scheduled_for(
        &mut self,
        initial_candidates: impl IntoIterator<Item = NodeId>,
        unevaluable: UnevaluableCondition,
    ) -> Vec<ScheduledNode> {
        self.state.last_error = None;
        if self.has_blocking_failure() {
            return Vec::new();
        }

        let mut queue = ReadyNodeSet::new(self.graph.nodes.len());
        for candidate in initial_candidates {
            queue.insert(candidate);
        }
        let mut scheduled = Vec::new();

        let mut candidates_seen = 0usize;
        let mut edges_walked = 0usize;

        while let Some(id) = queue.pop_first() {
            candidates_seen += 1;
            let Some(spec) = self.graph.node(id).map(|node| node.spec.clone()) else {
                continue;
            };

            if self.graph.flags.is_compensation_only(id)
                || !self.is_status(&spec.id, NodeStatus::Pending)
            {
                continue;
            }

            let outcome = self.matched_trigger(id, &spec).and_then(|matched| {
                matched.map_or(Ok(()), |matched_trigger| {
                    self.schedule_or_skip(
                        &spec,
                        &mut queue,
                        &mut scheduled,
                        &mut edges_walked,
                        matched_trigger,
                    )
                })
            });
            let Err(error) = outcome else {
                continue;
            };
            if self.awaits_a_source(id) {
                continue;
            }
            if unevaluable == UnevaluableCondition::Report {
                self.state.last_error = Some(error);
                return Vec::new();
            }
            self.mark_unevaluable(&spec.id, &error);
            if self.has_blocking_failure() {
                self.reset_running_to_pending(&scheduled);
                return Vec::new();
            }
            let dependents = self.graph.dependents_of(id);
            edges_walked += dependents.len();
            for &dependent in dependents {
                queue.insert(dependent);
            }
        }

        Metrics::readiness_observed(candidates_seen, edges_walked);
        scheduled
    }

    /// Returns the record of the trigger that makes a pending node ready, if one is satisfied.
    fn matched_trigger(
        &self,
        id: NodeId,
        spec: &NodeDefinition,
    ) -> Result<Option<JsonMap>, CoreError> {
        let environment = self.expression_environment();
        let readiness = self
            .node_of(&spec.id)
            .and_then(|node| node.readiness.as_ref());
        if let Some(step) = ReadinessGraph::post_gate_step(spec) {
            if !self.is_status(step, NodeStatus::Succeeded) {
                return Ok(None);
            }
            if readiness.is_some() {
                return self.triggered(readiness, &environment);
            }
            return Ok(Some(JsonMap::from_iter([
                ("schemaVersion".into(), Value::from(MATCHED_TRIGGER_SCHEMA)),
                ("postGate".into(), Value::String(step.to_owned())),
            ])));
        }
        if self.graph.flags.is_entry(id) {
            return Ok(Some(JsonMap::new()));
        }
        self.triggered(readiness, &environment)
    }

    /// Reports whether a source of the node can still finish and make its condition readable.
    fn awaits_a_source(&self, id: NodeId) -> bool {
        self.graph
            .node(id)
            .and_then(|node| node.readiness.as_ref())
            .is_some_and(|trigger| self.has_unfinished_source(trigger))
    }

    fn has_unfinished_source(&self, trigger: &ReadinessFormula) -> bool {
        match trigger {
            ReadinessFormula::Event { event, .. } => event
                .strip_prefix("node.")
                .and_then(|rest| rest.rsplit_once('.'))
                .and_then(|(node, _)| self.status(node))
                .is_some_and(|status| !status.is_terminal()),
            ReadinessFormula::All(children) | ReadinessFormula::Any(children) => children
                .iter()
                .any(|child| self.has_unfinished_source(child)),
        }
    }

    fn schedule_or_skip(
        &mut self,
        spec: &Arc<NodeDefinition>,
        queue: &mut ReadyNodeSet,
        scheduled: &mut Vec<ScheduledNode>,
        edges_walked: &mut usize,
        matched_trigger: JsonMap,
    ) -> Result<(), CoreError> {
        match self.failed_precondition(spec)? {
            Some(reason) => {
                let name = spec.id.clone();
                self.mark_skipped(&name, reason);

                let mut skipped = vec![name.clone()];
                self.propagate_skip(&name, &mut skipped);

                for source_name in &skipped {
                    if let Some(source_id) = self.graph.id_of(source_name) {
                        let dependents = self.graph.dependents_of(source_id);
                        *edges_walked += dependents.len();
                        for &dependent in dependents {
                            queue.insert(dependent);
                        }
                    }
                }
            }
            None => {
                self.set_status(&spec.id, NodeStatus::Running);
                scheduled.push(ScheduledNode {
                    spec: Arc::clone(spec),
                    matched_trigger_rule_index: 0,
                    matched_trigger,
                });
            }
        }
        Ok(())
    }

    fn failed_precondition(&self, spec: &NodeDefinition) -> Result<Option<SkipReason>, CoreError> {
        let environment = self.expression_environment();
        for (index, precondition) in spec.preconditions.iter().enumerate() {
            let value = ExpressionResolver::evaluate(
                &Value::Object(precondition.condition.clone()),
                &environment,
            )
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;

            let passed = if precondition.negate { !value } else { value };
            if !passed {
                return Ok(Some(SkipReason::Precondition {
                    id: precondition.id.clone().unwrap_or_else(|| index.to_string()),
                    index,
                }));
            }
        }
        Ok(None)
    }

    pub(crate) fn propagate_skip(&mut self, source: &str, skipped: &mut Vec<String>) {
        let Some(source_id) = self.graph.id_of(source) else {
            return;
        };

        let should_propagate = self
            .graph
            .node(source_id)
            .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::Propagate);

        if !should_propagate {
            return;
        }

        let mut queue: VecDeque<NodeId> = VecDeque::new();
        let mut visited: HashSet<NodeId> = HashSet::new();

        queue.push_back(source_id);
        visited.insert(source_id);

        while let Some(current_id) = queue.pop_front() {
            let Some(current_node) = self.graph.node(current_id) else {
                continue;
            };
            let current_name = current_node.spec.id.clone();

            let dependents = self.graph.dependents_of(current_id).to_vec();

            for dep_id in dependents {
                self.propagate_skip_to_dependent(
                    dep_id,
                    &current_name,
                    &mut visited,
                    &mut queue,
                    skipped,
                );
            }
        }
    }

    fn propagate_skip_to_dependent(
        &mut self,
        dep_id: NodeId,
        current_name: &str,
        visited: &mut HashSet<NodeId>,
        queue: &mut VecDeque<NodeId>,
        skipped: &mut Vec<String>,
    ) {
        if !visited.insert(dep_id) {
            return;
        }

        let Some((dep_name, propagates)) = self.graph.node(dep_id).map(|node| {
            (
                node.spec.id.clone(),
                node.spec.effective_on_skip() == OnSkip::Propagate,
            )
        }) else {
            return;
        };

        if self.is_status(&dep_name, NodeStatus::Pending) {
            self.mark_skipped(
                &dep_name,
                SkipReason::UpstreamSkipped {
                    node: current_name.into(),
                },
            );

            skipped.push(dep_name);

            if propagates {
                queue.push_back(dep_id);
            }
        }
    }

    pub(crate) fn has_blocking_failure(&self) -> bool {
        self.state.index.blocking_failures > 0
    }

    fn triggered(
        &self,
        trigger: Option<&ReadinessFormula>,
        environment: &Env<'_>,
    ) -> Result<Option<JsonMap>, CoreError> {
        let Some(trigger) = trigger else {
            return Ok(None);
        };

        let mut any_choices = Some(Vec::new());
        if !self.trigger_satisfied_with_choices(trigger, environment, &mut any_choices)? {
            return Ok(None);
        }

        let on_value = serde_json::to_value(trigger).map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;

        let mut leaves = Vec::new();
        let mut choice_index = 0;
        self.collect_satisfied_leaves(
            trigger,
            "$",
            any_choices.as_deref().unwrap_or_default(),
            &mut choice_index,
            &mut leaves,
        )?;

        let mut record = JsonMap::with_capacity(3);
        record.insert("schemaVersion".into(), Value::from(MATCHED_TRIGGER_SCHEMA));
        record.insert("on".into(), on_value);
        record.insert("leaves".into(), Value::Array(leaves));

        Ok(Some(record))
    }

    fn collect_satisfied_leaves(
        &self,
        trigger: &ReadinessFormula,
        path: &str,
        any_choices: &[AnyChoice<'_>],
        choice_index: &mut usize,
        out: &mut Vec<Value>,
    ) -> Result<(), CoreError> {
        match trigger {
            ReadinessFormula::Event { id, event, r#match } => {
                let mut leaf = JsonMap::with_capacity(4);
                leaf.insert("id".into(), Value::String(id.clone()));
                leaf.insert("event".into(), Value::String(event.clone()));
                leaf.insert("path".into(), Value::String(path.to_string()));
                leaf.insert(
                    "predicateEvaluated".into(),
                    Value::Bool(r#match.as_ref().is_some_and(|map| !map.is_empty())),
                );
                if let Some(marker) = weighted_marker(r#match.as_ref()) {
                    leaf.insert(
                        "weightedChoice".into(),
                        self.weighted_choice_record(marker)?,
                    );
                }
                if let Some(marker) = error_route_marker_in(r#match.as_ref()) {
                    leaf.insert(
                        "failureRoute".into(),
                        Value::Object(JsonMap::from_iter([
                            (
                                "source".into(),
                                marker.get("source").cloned().unwrap_or(Value::Null),
                            ),
                            (
                                "edgeIndex".into(),
                                marker.get("edgeIndex").cloned().unwrap_or(Value::Null),
                            ),
                        ])),
                    );
                }
                out.push(Value::Object(leaf));
                Ok(())
            }
            ReadinessFormula::All(children) => {
                for (index, child) in children.iter().enumerate() {
                    self.collect_satisfied_leaves(
                        child,
                        &format!("{path}.$and[{index}]"),
                        any_choices,
                        choice_index,
                        out,
                    )?;
                }
                Ok(())
            }
            ReadinessFormula::Any(children) => {
                let choice = any_choices
                    .get(*choice_index)
                    .filter(|choice| PtrEq(choice.formula, trigger))
                    .ok_or_else(|| CoreError::Message {
                        message: "satisfied trigger choice is unavailable".into(),
                    })?;
                *choice_index += 1;
                let index = choice.child_index;
                let child = children.get(index).ok_or_else(|| CoreError::Message {
                    message: "satisfied trigger choice is invalid".into(),
                })?;
                self.collect_satisfied_leaves(
                    child,
                    &format!("{path}.$or[{index}]"),
                    any_choices,
                    choice_index,
                    out,
                )
            }
        }
    }

    pub(crate) fn trigger_satisfied(
        &self,
        trigger: &ReadinessFormula,
        environment: &Env<'_>,
    ) -> Result<bool, CoreError> {
        self.trigger_satisfied_with_choices(trigger, environment, &mut None)
    }

    fn trigger_satisfied_with_choices<'a>(
        &self,
        trigger: &'a ReadinessFormula,
        environment: &Env<'_>,
        any_choices: &mut Option<Vec<AnyChoice<'a>>>,
    ) -> Result<bool, CoreError> {
        match trigger {
            ReadinessFormula::All(children) => {
                if children.is_empty() {
                    return Err(CoreError::Message {
                        message: "trigger '$and' must be a non-empty array".into(),
                    });
                }
                // A predicate can read any source of the join, so every source must finish first.
                if !self.events_satisfied(trigger)? {
                    return Ok(false);
                }
                let choice_start = any_choices.as_ref().map_or(0, Vec::len);
                for child in children {
                    if !self.trigger_satisfied_with_choices(child, environment, any_choices)? {
                        if let Some(choices) = any_choices {
                            choices.truncate(choice_start);
                        }
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            ReadinessFormula::Any(children) => {
                if children.is_empty() {
                    return Err(CoreError::Message {
                        message: "trigger '$or' must be a non-empty array".into(),
                    });
                }
                let choice_start = any_choices.as_ref().map_or(0, Vec::len);
                let own_choice = any_choices.as_mut().map(|choices| {
                    let choice_index = choices.len();
                    choices.push(AnyChoice {
                        formula: trigger,
                        child_index: usize::MAX,
                    });
                    choice_index
                });
                for (index, child) in children.iter().enumerate() {
                    let child_choice_start = any_choices.as_ref().map_or(0, Vec::len);
                    if self.trigger_satisfied_with_choices(child, environment, any_choices)? {
                        if let (Some(choices), Some(choice_index)) = (any_choices, own_choice) {
                            choices[choice_index].child_index = index;
                        }
                        return Ok(true);
                    }
                    if let Some(choices) = any_choices {
                        choices.truncate(child_choice_start);
                    }
                }
                if let Some(choices) = any_choices {
                    choices.truncate(choice_start);
                }
                Ok(false)
            }
            ReadinessFormula::Event { event, r#match, .. } => {
                if !self.event_satisfied(event)? {
                    return Ok(false);
                }
                self.match_satisfied(r#match.as_ref(), environment)
            }
        }
    }

    fn events_satisfied(&self, trigger: &ReadinessFormula) -> Result<bool, CoreError> {
        match trigger {
            ReadinessFormula::Event { event, .. } => self.event_satisfied(event),
            ReadinessFormula::All(children) => {
                for child in children {
                    if !self.events_satisfied(child)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            ReadinessFormula::Any(children) => {
                for child in children {
                    if self.events_satisfied(child)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }

    fn match_satisfied(
        &self,
        predicate: Option<&JsonMap>,
        environment: &Env<'_>,
    ) -> Result<bool, CoreError> {
        if let Some(marker) = weighted_marker(predicate) {
            if !self.match_satisfied(
                marker.get("predicate").and_then(Value::as_object),
                environment,
            )? {
                return Ok(false);
            }
            let selected = self.weighted_choice(marker)?;
            return Ok(marker.get("arm").and_then(Value::as_str) == Some(selected.as_str()));
        }
        if let Some(marker) = error_route_marker(predicate) {
            if !self.error_route_satisfied(marker, environment)? {
                return Ok(false);
            }
            return self.match_satisfied(
                marker.get("predicate").and_then(Value::as_object),
                environment,
            );
        }
        self.predicate_satisfied(predicate, environment)
    }

    fn error_route_satisfied(
        &self,
        marker: &JsonMap,
        environment: &Env<'_>,
    ) -> Result<bool, CoreError> {
        let source = marker
            .get("source")
            .and_then(Value::as_str)
            .ok_or_else(|| CoreError::Message {
                message: "failure route source is missing".into(),
            })?;
        let selected_edge = marker
            .get("edgeIndex")
            .and_then(Value::as_u64)
            .ok_or_else(|| CoreError::Message {
                message: "failure route identity is missing".into(),
            })?;
        let routes = marker
            .get("routes")
            .and_then(Value::as_array)
            .ok_or_else(|| CoreError::Message {
                message: "failure route list is missing".into(),
            })?;
        let Some(error) = environment.errors.get(source) else {
            return Ok(false);
        };
        let selected = if let Some(selected) = self.state.options.failure_route_choices.get(source)
        {
            Some(*selected as u64)
        } else {
            let mut selected = None;
            for route in routes {
                let edge_index =
                    route
                        .get("edgeIndex")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| CoreError::Message {
                            message: "failure route identity is invalid".into(),
                        })?;
                let Some(filter) = route.get("error") else {
                    continue;
                };
                let filter: EdgeErrorFilter =
                    serde_json::from_value(filter.clone()).map_err(|_| CoreError::Message {
                        message: "failure route filter is invalid".into(),
                    })?;
                if filter.matches(error) {
                    selected = Some(edge_index);
                    break;
                }
            }
            if selected.is_none() {
                selected = routes.iter().find_map(|route| {
                    route
                        .get("error")
                        .is_none()
                        .then(|| route.get("edgeIndex").and_then(Value::as_u64))
                        .flatten()
                });
            }
            selected
        };
        Ok(selected == Some(selected_edge))
    }

    fn predicate_satisfied(
        &self,
        predicate: Option<&JsonMap>,
        environment: &Env<'_>,
    ) -> Result<bool, CoreError> {
        let Some(predicate) = predicate.filter(|map| !map.is_empty()) else {
            return Ok(true);
        };
        Metrics::predicate_evaluated();
        ExpressionResolver::evaluate(&Value::Object(predicate.clone()), environment).map_err(
            |error| CoreError::Message {
                message: error.to_string(),
            },
        )
    }

    fn event_satisfied(&self, event: &str) -> Result<bool, CoreError> {
        let Some(rest) = event.strip_prefix("node.") else {
            if Self::is_audit_only(event) {
                return Err(Self::audit_only_error(event));
            }
            return Err(CoreError::Message {
                message: format!("unsupported trigger event \"{event}\""),
            });
        };

        let Some((node, status)) = rest.rsplit_once('.') else {
            return Err(CoreError::Message {
                message: "node trigger requires an node and a status".into(),
            });
        };
        if Self::is_audit_only(event) {
            return Err(Self::audit_only_error(event));
        }
        if node.trim().is_empty() || status.is_empty() {
            return Err(CoreError::Message {
                message: "node trigger requires an node and a status".into(),
            });
        }

        let actual = self.status(node);
        let timed_out = self.is_timed_out(node);
        let mut satisfied = match AtReference::ascii_lowercase(status.trim()).as_ref() {
            "timed_out" => timed_out && actual == Some(NodeStatus::Succeeded),
            "succeeded" if timed_out => false,
            _ => Self::matches_status(actual, status),
        };
        if actual == Some(NodeStatus::Skipped)
            && status.eq_ignore_ascii_case(NodeStatus::Succeeded.as_str())
            && self
                .node_of(node)
                .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::MarkSuccess)
        {
            satisfied = true;
        }
        if actual == Some(NodeStatus::Skipped)
            && status.eq_ignore_ascii_case(NodeStatus::Skipped.as_str())
            && !self
                .node_of(node)
                .is_some_and(|node| node.spec.effective_on_skip() == OnSkip::Continue)
        {
            satisfied = false;
        }
        if satisfied
            && status.eq_ignore_ascii_case(NodeStatus::Failed.as_str())
            && !self.allows_failed_trigger(node)
        {
            satisfied = false;
        }
        Ok(satisfied)
    }

    fn allows_failed_trigger(&self, node: &str) -> bool {
        self.node_of(node)
            .is_some_and(|node| node.spec.allows_failed_triggers())
    }
}

fn weighted_marker(predicate: Option<&JsonMap>) -> Option<&JsonMap> {
    predicate?
        .get("$flektorWeighted")
        .and_then(Value::as_object)
}

fn error_route_marker(predicate: Option<&JsonMap>) -> Option<&JsonMap> {
    predicate?
        .get("$flektorErrorRoute")
        .and_then(Value::as_object)
}

fn error_route_marker_in(predicate: Option<&JsonMap>) -> Option<&JsonMap> {
    error_route_marker(predicate).or_else(|| {
        weighted_marker(predicate)
            .and_then(|marker| marker.get("predicate").and_then(Value::as_object))
            .and_then(|predicate| error_route_marker_in(Some(predicate)))
    })
}

impl Planner {
    fn weighted_choice(&self, marker: &JsonMap) -> Result<String, CoreError> {
        let menu =
            marker
                .get("menu")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted menu identity is missing".into(),
                })?;
        if let Some(record) = self.state.options.weighted_choices.get(menu) {
            let chosen = record
                .get("chosen")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted journal choice is missing".into(),
                })?;
            let valid = marker
                .get("arms")
                .and_then(Value::as_array)
                .is_some_and(|arms| {
                    arms.iter()
                        .any(|arm| arm.get("node").and_then(Value::as_str) == Some(chosen))
                });
            if !valid {
                return Err(CoreError::Message {
                    message: "weighted journal choice is not an arm of the menu".into(),
                });
            }
            return Ok(chosen.to_owned());
        }
        self.weighted_draw(marker)
            .map(|(_, chosen)| chosen.to_owned())
    }

    fn weighted_draw<'a>(&self, marker: &'a JsonMap) -> Result<(u64, &'a str), CoreError> {
        let arms = marker
            .get("arms")
            .and_then(Value::as_array)
            .ok_or_else(|| CoreError::Message {
                message: "weighted menu arms are missing".into(),
            })?;
        let mut total = 0u64;
        for arm in arms {
            let weight = arm
                .get("weight")
                .and_then(Value::as_u64)
                .filter(|weight| *weight > 0)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted menu contains an invalid weight".into(),
                })?;
            total = total
                .checked_add(weight)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted_sum_overflow".into(),
                })?;
        }
        if total == 0 {
            return Err(CoreError::Message {
                message: "weighted menu has no arms".into(),
            });
        }
        let seed =
            self.state.execution.random_seed.unwrap_or_else(|| {
                DurableRng::derive_execution_seed(&self.state.execution.execution)
            });
        let menu =
            marker
                .get("menu")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted menu identity is missing".into(),
                })?;
        let invocation = format!("edge.weighted:{menu}");
        let mut rng = DurableRng::new(DurableRng::derive_node_seed(seed, &invocation, 0));
        let draw = rng.range_u64(0, total);
        let mut cumulative = 0u64;
        for arm in arms {
            let weight = arm.get("weight").and_then(Value::as_u64).unwrap_or(0);
            cumulative = cumulative.saturating_add(weight);
            if draw < cumulative {
                let chosen =
                    arm.get("node")
                        .and_then(Value::as_str)
                        .ok_or_else(|| CoreError::Message {
                            message: "weighted menu arm node is missing".into(),
                        })?;
                return Ok((draw, chosen));
            }
        }
        Err(CoreError::Message {
            message: "weighted menu draw did not select an arm".into(),
        })
    }

    fn weighted_choice_record(&self, marker: &JsonMap) -> Result<Value, CoreError> {
        let menu =
            marker
                .get("menu")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::Message {
                    message: "weighted menu identity is missing".into(),
                })?;
        if let Some(record) = self.state.options.weighted_choices.get(menu) {
            return Ok(Value::Object(record.clone()));
        }
        let (draw, chosen) = self.weighted_draw(marker)?;
        let sum = marker
            .get("arms")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|arm| arm.get("weight").and_then(Value::as_u64))
            .try_fold(0u64, |sum, weight| sum.checked_add(weight))
            .ok_or_else(|| CoreError::Message {
                message: "weighted_sum_overflow".into(),
            })?;
        Ok(Value::Object(JsonMap::from_iter([
            ("kind".into(), Value::String("edge.weighted_choice".into())),
            (
                "edgeIndex".into(),
                marker.get("edgeIndex").cloned().unwrap_or(Value::Null),
            ),
            (
                "edgeDigest".into(),
                marker.get("edgeDigest").cloned().unwrap_or(Value::Null),
            ),
            (
                "menu".into(),
                marker.get("menu").cloned().unwrap_or(Value::Null),
            ),
            ("chosen".into(), Value::String(chosen.into())),
            ("draw".into(), Value::String(format!("0x{draw:016x}"))),
            ("sum".into(), Value::from(sum)),
        ])))
    }
}

impl Planner {
    fn is_audit_only(event: &str) -> bool {
        event.ends_with(".compensating") || event.ends_with(".compensated")
    }

    fn audit_only_error(event: &str) -> CoreError {
        CoreError::Message {
            message: format!(
                "\"{event}\" is an audit-only event and cannot be subscribed to; \
         a trigger on it could push a new step onto the stack being unwound"
            ),
        }
    }

    fn matches_status(actual: Option<NodeStatus>, expected: &str) -> bool {
        let normalized = AtReference::ascii_lowercase(expected.trim());
        match normalized.as_ref() {
            "started" => matches!(
                actual,
                Some(
                    Status::Running
                        | Status::Waiting
                        | Status::Succeeded
                        | Status::Failed
                        | Status::Cancelled
                        | Status::Skipped
                )
            ),
            other => match other.parse::<Status>() {
                Ok(expected_status) => actual == Some(expected_status),
                Err(_) => actual.is_some_and(|status| status.as_str() == expected),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
    use crate::domain::node::{
        NodeDefinition, NodePolicies, OnFailure, Operation, ReadinessFormula,
    };
    use crate::domain::state::{ErrorEvent, TimelineEntry};
    use crate::domain::utils::JsonMap;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        AllEndpoints, AnyEndpoints, Edge, EdgeErrorFilter, EdgeOutcome, EdgeSelection, Endpoint,
        NodeRef, NodeStatus, Workflow, WorkflowDocument,
    };
    use crate::plan;
    use crate::plan::{Options, Planner};
    use crate::validate::ValidatedDocument;
    use serde_json::Value;
    use serde_json::json;

    #[test]
    fn an_all_activation_records_every_leaf_with_its_path() {
        // Arrange
        let planner = planner(
            true,
            &[("A", NodeStatus::Succeeded), ("B", NodeStatus::Succeeded)],
        );
        let trigger = all(vec![event("node.A.succeeded"), event("node.B.succeeded")]);
        let environment = planner.expression_environment();
        // Act
        let record = planner
            .triggered(Some(&trigger), &environment)
            .expect("evaluar")
            .expect("activa");

        // Assert
        assert_eq!(record["schemaVersion"], serde_json::json!(1));
        let leaves = record["leaves"].as_array().expect("hojas");
        assert_eq!(leaves.len(), 2, "$and registra todas sus hojas");
        assert_eq!(leaves[0]["path"], serde_json::json!("$.$and[0]"));
        assert_eq!(leaves[0]["event"], serde_json::json!("node.A.succeeded"));
        assert_eq!(leaves[1]["path"], serde_json::json!("$.$and[1]"));
    }

    #[test]
    fn an_any_activation_records_only_the_leftmost_winning_branch() {
        // Arrange
        let planner = planner(
            true,
            &[("A", NodeStatus::Succeeded), ("B", NodeStatus::Succeeded)],
        );
        let trigger = any(vec![event("node.A.succeeded"), event("node.B.succeeded")]);
        let environment = planner.expression_environment();
        let record = planner
            .triggered(Some(&trigger), &environment)
            .expect("evaluar")
            .expect("activa");

        // Act
        let leaves = record["leaves"].as_array().expect("hojas");
        // Assert
        assert_eq!(leaves.len(), 1, "$or registra la rama ganadora, no todas");
        assert_eq!(leaves[0]["path"], serde_json::json!("$.$or[0]"));
        assert_eq!(leaves[0]["event"], serde_json::json!("node.A.succeeded"));
    }

    #[test]
    fn failure_edges_select_the_first_matching_filter_and_record_the_route() {
        let mut planner = failure_router_planner(ErrorCode::NodeTimeout, None);

        let scheduled = planner.ready_scheduled_full_oracle();

        assert_eq!(scheduled.len(), 1);
        assert_eq!(scheduled[0].spec.id, "retry");
        assert_eq!(
            scheduled[0].matched_trigger["leaves"][0]["failureRoute"]["edgeIndex"],
            json!(0)
        );
    }

    #[test]
    fn replay_reuses_the_journaled_failure_route_without_rematching_the_error() {
        let mut planner = failure_router_planner(ErrorCode::Internal, Some(1));

        let scheduled = planner.ready_scheduled_full_oracle();

        assert_eq!(scheduled.len(), 1);
        assert_eq!(scheduled[0].spec.id, "reject");
        assert_eq!(
            scheduled[0].matched_trigger["leaves"][0]["failureRoute"]["edgeIndex"],
            json!(1)
        );
    }

    #[test]
    fn a_weighted_menu_selects_one_arm_and_records_the_choice_site() {
        // Arrange
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "weighted".into(),
                entry: vec!["classify".into()],
                ..Default::default()
            },
            vec![
                node("classify", None),
                node("canary", None),
                node("standard", None),
            ],
        );
        document.edges = vec![Edge {
            from: Endpoint::node("classify"),
            to: Endpoint::Any(AnyEndpoints {
                any: vec![
                    Endpoint::Reference(NodeRef {
                        node: "canary".into(),
                        on: None,
                        when: None,
                        weight: Some(10),
                    }),
                    Endpoint::Reference(NodeRef {
                        node: "standard".into(),
                        on: None,
                        when: None,
                        weight: Some(90),
                    }),
                ],
                select: Some(EdgeSelection::Weighted),
            }),
            on: None,
            when: None,
            error: None,
        }];
        let document = ValidatedDocument::try_from(document).expect("document");
        let mut planner = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.state.started = true;
        planner.set_status("classify", NodeStatus::Succeeded);
        planner.rebuild_index();

        // Act
        let scheduled = planner.ready_scheduled_full_oracle();

        // Assert
        assert_eq!(scheduled.len(), 1, "weighted routing activates one arm");
        let chosen = &scheduled[0];
        assert!(matches!(chosen.spec.id.as_str(), "canary" | "standard"));
        let leaves = chosen
            .matched_trigger
            .get("leaves")
            .and_then(serde_json::Value::as_array)
            .expect("matched trigger leaves");
        assert_eq!(leaves.len(), 1);
        assert_eq!(leaves[0]["weightedChoice"]["kind"], "edge.weighted_choice");
        assert!(
            leaves[0]["weightedChoice"]["edgeDigest"]
                .as_str()
                .is_some_and(|digest| digest.starts_with("sha256:"))
        );
        assert_eq!(leaves[0]["weightedChoice"]["edgeIndex"], 0);
    }

    #[test]
    fn weighted_replay_uses_the_persisted_choice_record() {
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "weighted-replay".into(),
                entry: vec!["classify".into()],
                ..Default::default()
            },
            vec![node("classify", None), node("standard", None)],
        );
        document.edges = vec![Edge {
            from: Endpoint::node("classify"),
            to: Endpoint::Any(AnyEndpoints {
                any: vec![Endpoint::Reference(NodeRef {
                    node: "standard".into(),
                    on: None,
                    when: None,
                    weight: Some(100),
                })],
                select: Some(EdgeSelection::Weighted),
            }),
            on: None,
            when: None,
            error: None,
        }];
        let menu = format!("edge:0:{}", document.edges[0].digest());
        let choice = JsonMap::from_iter([
            ("kind".into(), json!("edge.weighted_choice")),
            ("menu".into(), json!(&menu)),
            ("chosen".into(), json!("standard")),
            ("draw".into(), json!("0x000000000000000001")),
            ("sum".into(), json!(100)),
        ]);
        let recovered = plan::weighted_choices_from_timeline(&[TimelineEntry {
            matched_trigger: JsonMap::from_iter([(
                "leaves".into(),
                json!([{"weightedChoice": choice}]),
            )])
            .into(),
            ..Default::default()
        }]);

        assert_eq!(recovered.get(&menu), Some(&choice));

        let document = ValidatedDocument::try_from(document).expect("document");
        let options = Options {
            weighted_choices: recovered,
            ..Default::default()
        };
        let mut planner =
            Planner::new_with_options(&document, JsonMap::new(), JsonMap::new(), options)
                .expect("planner");
        planner.state.started = true;
        planner.set_status("classify", NodeStatus::Succeeded);
        planner.rebuild_index();

        let scheduled = planner.ready_scheduled_full_oracle();

        assert_eq!(scheduled.len(), 1);
        assert_eq!(scheduled[0].spec.id, "standard");
        assert_eq!(
            scheduled[0].matched_trigger["leaves"][0]["weightedChoice"],
            Value::Object(choice)
        );
    }

    #[test]
    fn readiness_explanation_describes_all_and_any_upstream_outcomes() {
        let all_planner = readiness_planner(
            Endpoint::All(AllEndpoints {
                all: vec![Endpoint::node("A"), Endpoint::node("B")],
            }),
            &[("A", NodeStatus::Succeeded), ("B", NodeStatus::Waiting)],
        );

        let all = all_planner
            .explain_readiness("join")
            .expect("readiness explanation");

        assert_eq!(all["ready"], json!(false));
        assert_eq!(all["terms"]["all"][0]["state"], json!("satisfied"));
        assert_eq!(all["terms"]["all"][1]["state"], json!("waiting"));
        assert_eq!(all["terms"]["all"][1]["upstream"], json!("B"));
        assert_eq!(all["terms"]["all"][1]["on"], json!("succeeded"));
        assert_eq!(all["terms"]["all"][1]["upstreamStatus"], json!("waiting"));

        let any_planner = readiness_planner(
            Endpoint::Any(AnyEndpoints {
                any: vec![Endpoint::node("A"), Endpoint::node("B")],
                select: None,
            }),
            &[("A", NodeStatus::Failed), ("B", NodeStatus::Succeeded)],
        );

        let any = any_planner
            .explain_readiness("join")
            .expect("readiness explanation");

        assert_eq!(any["ready"], json!(true));
        assert_eq!(any["state"], json!("satisfied"));
        assert_eq!(any["terms"]["any"][0]["state"], json!("impossible"));
        assert_eq!(any["terms"]["any"][1]["state"], json!("satisfied"));
    }

    #[test]
    fn readiness_explanation_marks_unmatched_terminal_outcomes_impossible() {
        let planner = readiness_planner(
            Endpoint::Reference(NodeRef {
                node: "A".into(),
                on: Some(EdgeOutcome::Failed),
                when: None,
                weight: None,
            }),
            &[("A", NodeStatus::Succeeded)],
        );

        let explanation = planner
            .explain_readiness("join")
            .expect("readiness explanation");

        assert_eq!(explanation["ready"], json!(false));
        assert_eq!(explanation["terms"]["state"], json!("impossible"));
        assert_eq!(explanation["terms"]["upstream"], json!("A"));
        assert_eq!(explanation["terms"]["on"], json!("failed"));
        assert_eq!(explanation["terms"]["upstreamStatus"], json!("succeeded"));
    }

    fn node(id: &str, on_failure: Option<OnFailure>) -> NodeDefinition {
        NodeDefinition {
            id: id.into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                on_failure,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn planner(started: bool, statuses: &[(&str, NodeStatus)]) -> Planner {
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "triggers".into(),
                entry: vec!["A".into(), "B".into(), "Continue".into()],
                ..Default::default()
            },
            vec![
                node("A", None),
                node("B", None),
                node("Continue", Some(OnFailure::Continue)),
            ],
        );
        let document = ValidatedDocument::try_from(document).expect("document");
        let mut planner = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.state.started = started;
        for (name, status) in statuses {
            planner.set_status(name, *status);
        }
        planner.rebuild_index();
        planner
    }

    fn readiness_planner(source: Endpoint, statuses: &[(&str, NodeStatus)]) -> Planner {
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "readiness-explanation".into(),
                entry: vec!["A".into(), "B".into()],
                ..Default::default()
            },
            vec![node("A", None), node("B", None), node("join", None)],
        );
        document.edges = vec![Edge {
            from: source,
            to: Endpoint::node("join"),
            on: None,
            when: None,
            error: None,
        }];
        let document = ValidatedDocument::try_from(document).expect("document");
        let mut planner = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        for (name, status) in statuses {
            planner.set_status(name, *status);
        }
        planner.rebuild_index();
        planner
    }

    fn failure_router_planner(error_code: ErrorCode, journaled_route: Option<usize>) -> Planner {
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "failure-routes".into(),
                entry: vec!["charge".into()],
                ..Default::default()
            },
            vec![
                node("charge", Some(OnFailure::Continue)),
                node("retry", None),
                node("reject", None),
            ],
        );
        document.edges = vec![
            Edge {
                from: Endpoint::reference("charge"),
                to: Endpoint::node("retry"),
                on: Some(EdgeOutcome::Failed),
                when: None,
                error: Some(EdgeErrorFilter {
                    http_statuses: None,
                    error_codes: Some(vec!["NODE_TIMEOUT".into()]),
                    transport_kinds: None,
                    domain_codes: None,
                }),
            },
            Edge {
                from: Endpoint::reference("charge"),
                to: Endpoint::node("reject"),
                on: Some(EdgeOutcome::Failed),
                when: None,
                error: None,
            },
        ];
        let document = ValidatedDocument::try_from(document).expect("document");
        let mut timeline = vec![TimelineEntry {
            node_id: "charge".into(),
            terminal_status: "failed".into(),
            error: Some(ErrorEvent {
                code: error_code,
                phase: ErrorPhase::NodeRun,
                message: "failed".into(),
                attempt: 1,
                behavior: None,
                next_attempt_at: None,
                details: JsonMap::new(),
            }),
            ..Default::default()
        }];
        if let Some(edge_index) = journaled_route {
            timeline.push(TimelineEntry {
                node_id: "retry".into(),
                matched_trigger: serde_json::from_value(json!({
                    "schemaVersion": 1,
                    "leaves": [{
                        "failureRoute": {"source": "charge", "edgeIndex": edge_index}
                    }]
                }))
                .expect("matched trigger"),
                ..Default::default()
            });
        }
        let options = Options {
            failure_route_choices: plan::failure_route_choices_from_timeline(&timeline),
            ..Default::default()
        };
        let mut planner =
            Planner::new_with_options(&document, JsonMap::new(), JsonMap::new(), options)
                .expect("planner");
        planner.state.started = true;
        planner.set_status("charge", NodeStatus::Failed);
        planner.rebuild_index();
        planner.restore_timeline_errors(&timeline);
        planner
    }

    fn event(name: &str) -> ReadinessFormula {
        ReadinessFormula::event(name)
    }

    fn all(children: Vec<ReadinessFormula>) -> ReadinessFormula {
        ReadinessFormula::All(children)
    }

    fn any(children: Vec<ReadinessFormula>) -> ReadinessFormula {
        ReadinessFormula::Any(children)
    }

    fn check(planner: &Planner, trigger: &ReadinessFormula) -> Result<bool, CoreError> {
        let environment = planner.expression_environment();
        planner.trigger_satisfied(trigger, &environment)
    }

    fn ok(planner: &Planner, trigger: &ReadinessFormula) -> bool {
        check(planner, trigger).expect("should evaluate")
    }

    #[test]
    fn the_retired_workflow_started_trigger_is_rejected() {
        // Arrange
        let planner = planner(false, &[]);
        let trigger = event("workflow.started");

        // Act
        let err = check(&planner, &trigger).expect_err("should reject");

        // Assert
        let CoreError::Message { message } = &err else {
            panic!("unsupported trigger events return a message error");
        };
        assert!(message.contains("unsupported trigger event"));
        assert_eq!(err.to_string(), "<redacted>");
    }

    #[test]
    fn an_unsupported_event_name_is_an_error() {
        // Arrange
        let planner = planner(false, &[]);
        let trigger = event("order.created");

        // Act
        let err = check(&planner, &trigger).expect_err("should reject");

        // Assert
        let CoreError::Message { message } = &err else {
            panic!("unsupported trigger events return a message error");
        };
        assert!(message.contains("unsupported trigger event"));
        assert!(message.contains("order.created"));
        assert_eq!(err.to_string(), "<redacted>");
    }

    #[test]
    fn an_node_predicate_needs_both_node_and_status() {
        // Arrange
        let planner = planner(true, &[]);
        let incomplete_node = event("node.A");
        let incomplete_status = event("node..succeeded");

        // Act
        let missing_status = check(&planner, &incomplete_node);
        let missing_node = check(&planner, &incomplete_status);

        // Assert
        assert!(missing_status.is_err());
        assert!(missing_node.is_err());
    }

    #[test]
    fn compensation_events_are_audit_only() {
        // Arrange
        let planner = planner(true, &[]);
        let names = [
            "node.A.compensating",
            "node.A.compensated",
            "workflow.compensated",
        ];

        // Act
        let errors = names
            .iter()
            .map(|name| check(&planner, &event(name)).expect_err("should reject"))
            .collect::<Vec<_>>();

        // Assert
        for (name, err) in names.iter().zip(errors) {
            let CoreError::Message { message } = &err else {
                panic!("audit-only events return a message error");
            };
            assert!(message.contains("audit-only"), "{name}");
            assert_eq!(err.to_string(), "<redacted>");
        }
    }

    #[test]
    fn a_failed_trigger_only_counts_when_the_source_allows_it() {
        // Arrange
        let statuses = [("A", NodeStatus::Failed), ("Continue", NodeStatus::Failed)];
        let planner = planner(true, &statuses);
        let blocked = event("node.A.failed");
        let allowed = event("node.Continue.failed");

        // Act
        let blocked_result = ok(&planner, &blocked);
        let allowed_result = ok(&planner, &allowed);

        // Assert
        assert!(!blocked_result);
        assert!(allowed_result);
    }

    #[test]
    fn started_matches_any_post_pending_status() {
        // Arrange
        let planner = planner(true, &[("A", NodeStatus::Succeeded)]);
        let started = event("node.A.started");
        let succeeded = event("node.A.succeeded");
        let missing = event("node.B.started");

        // Act
        let started_result = ok(&planner, &started);
        let succeeded_result = ok(&planner, &succeeded);
        let missing_result = ok(&planner, &missing);

        // Assert
        assert!(started_result);
        assert!(succeeded_result);
        assert!(!missing_result);
    }

    #[test]
    fn a_dotted_node_id_splits_on_the_last_separator() {
        // Arrange
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "dotted".into(),
                entry: vec!["paso.uno".into()],
                ..Default::default()
            },
            vec![node("paso.uno", None)],
        );
        let document = ValidatedDocument::try_from(document).expect("document");
        let mut planner = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.state.started = true;
        planner.set_status("paso.uno", NodeStatus::Succeeded);
        let trigger = event("node.paso.uno.succeeded");

        // Act
        let result = ok(&planner, &trigger);

        // Assert
        assert!(result);
    }

    #[test]
    fn combinators_are_and_or_and_must_not_be_empty() {
        // Arrange
        let planner = planner(true, &[("A", NodeStatus::Succeeded)]);
        let a_done = || event("node.A.succeeded");
        // Act
        let b_done = || event("node.B.succeeded");

        // Assert
        assert!(ok(&planner, &all(vec![a_done(), a_done()])));
        assert!(!ok(&planner, &all(vec![a_done(), b_done()])));
        assert!(ok(&planner, &any(vec![a_done(), b_done()])));
        assert!(!ok(&planner, &any(vec![b_done(), b_done()])));

        assert!(check(&planner, &all(vec![])).is_err());
        assert!(check(&planner, &any(vec![])).is_err());
    }

    fn conditional_event(name: &str, predicate: &serde_json::Value) -> ReadinessFormula {
        ReadinessFormula::event(name).with_match_if_present(predicate.as_object().cloned())
    }

    #[test]
    fn compound_triggers_evaluate_each_leaf_predicate() {
        // Arrange
        let planner = planner(
            true,
            &[("A", NodeStatus::Succeeded), ("B", NodeStatus::Succeeded)],
        );
        let true_a = || conditional_event("node.A.succeeded", &json!({"$eq": [1, 1]}));
        let false_a = || conditional_event("node.A.succeeded", &json!({"$eq": [1, 2]}));
        // Act
        let false_b = || conditional_event("node.B.succeeded", &json!({"$eq": [2, 3]}));

        // Assert
        assert!(ok(&planner, &any(vec![false_a(), true_a()])));
        assert!(!ok(&planner, &any(vec![false_a(), false_b()])));
        assert!(ok(&planner, &all(vec![true_a(), true_a()])));
        assert!(!ok(&planner, &all(vec![true_a(), false_b()])));
    }

    #[test]
    fn a_join_reads_no_predicate_before_every_source_finishes() {
        // Arrange
        let reads_b = json!({"$gte": ["@node.B.output.n", 1]});
        let join = all(vec![
            conditional_event("node.A.succeeded", &reads_b),
            conditional_event("node.B.succeeded", &reads_b),
        ]);
        let nested = any(vec![
            all(vec![event("node.A.succeeded"), join.clone()]),
            event("node.C.succeeded"),
        ]);
        let waiting = planner(true, &[("A", NodeStatus::Succeeded)]);
        let mut finished = planner(
            true,
            &[("A", NodeStatus::Succeeded), ("B", NodeStatus::Succeeded)],
        );
        finished.state.outputs.insert("B".into(), json!({"n": 1}));

        // Act
        let while_waiting = [check(&waiting, &join), check(&waiting, &nested)];
        let after_both = [check(&finished, &join), check(&finished, &nested)];

        // Assert
        assert!(
            while_waiting
                .iter()
                .all(|result| matches!(result, Ok(false)))
        );
        assert!(after_both.iter().all(|result| matches!(result, Ok(true))));
    }

    #[test]
    fn a_predicate_answers_only_from_the_state_it_was_given() {
        // Arrange
        let predicate = || {
            conditional_event(
                "node.A.succeeded",
                &json!({"$eq": ["@node.A.output.ok", true]}),
            )
        };
        let with_output = |ok: bool| {
            let mut planner = planner(true, &[("A", NodeStatus::Succeeded)]);
            planner.state.outputs.insert("A".into(), json!({"ok": ok}));
            planner
        };

        // Act
        let true_state = with_output(true);
        let false_state = with_output(false);
        let true_result = ok(&true_state, &predicate());
        let repeated_result = ok(&true_state, &predicate());
        let false_result = ok(&false_state, &predicate());

        // Assert
        assert!(true_result);

        assert_eq!(true_result, repeated_result);

        assert!(
            !false_result,
            "el predicado debe seguir al estado del planner, no a otra fuente"
        );
    }

    #[test]
    fn the_not_combinator_is_rejected_instead_of_evaluated() {
        // Arrange
        let wire = serde_json::json!({"$not": {"event": "node.A.succeeded"}});
        let error = serde_json::from_value::<ReadinessFormula>(wire)
            .expect_err("$not ya no es un combinador de trigger");
        // Act
        let message = error.to_string();
        // Assert
        assert!(message.contains("$not"), "{message}");
        assert!(
            message.contains("no durable transition"),
            "el rechazo explica por que: {message}"
        );
    }
}
