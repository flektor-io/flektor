use std::collections::{BTreeSet, HashMap};
use std::mem::take;
use std::sync::Arc;

use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::context::{ExecutionContext, NODE_CACHE_METADATA_KEY};
use crate::domain::error::CoreError;
use crate::domain::node::{
    ExecutionSnapshot, ExtensionStatePatches, HookMoment, NodeDefinition, NodeExecutionState,
    Operation, ResolvedInput,
};
use crate::domain::runtime::SecretMode;
use crate::domain::state::NodeCacheRecord;
use crate::domain::state::{SagaOp, TimelineEntry};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::graph::ReadinessGraph;
use crate::domain::workflow::{
    NodeStatus, NullComparisonMode, SchemaValidator, WorkflowFunction, WorkflowStatus,
};
use crate::expressions::{
    Env, ExprError, ExprPlan, ExpressionDependency, ExpressionDependencyKind, FunctionResolver,
    ReferenceSet, SharedObject,
};
use crate::plan::compiler::WorkflowCompiler;
use crate::plan::node_outputs::NodeOutputs;
use crate::plan::plan_state::{PlanState, PlannerIndex};
use crate::plan::timeline_facts::TimelineFacts;
use crate::plan::types::{
    CompiledWorkflow, Node, Options, PlanGraph, PlannerResolutionError, ScheduledNode,
};
use crate::validate::ValidatedDocument;
use serde_json::Value;
use smallvec::SmallVec;

type ScheduledCompletionWithHold = (
    Vec<ScheduledNode>,
    bool,
    WorkflowStatus,
    Option<(String, JsonMap)>,
);

fn node_cache_metadata(execution: &ExecutionContext) -> HashMap<String, Value> {
    execution
        .metadata
        .get(NODE_CACHE_METADATA_KEY)
        .and_then(Value::as_object)
        .map(|nodes| {
            nodes
                .iter()
                .map(|(node, metadata)| (node.clone(), metadata.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// Computes deterministic workflow readiness and effects from an explicit state.
///
/// A planner combines a compiled graph, its [`ValidatedDocument`], the input
/// event, context, and plan options. It describes the next work and state
/// changes; the runtime owns persistence and execution of those effects.
///
/// # Invariants
///
/// - Planning reads only the supplied document, event, context, and state.
/// - Node readiness follows the compiled dependency and readiness graph.
/// - Planning does not perform durable writes or external I/O.
/// - The same inputs and state produce the same scheduling decisions.
/// - A planner is execution-specific; only its immutable compiled graph is
///   shared by [`WorkflowCompiler`].
///
/// # Errors
///
/// Constructors return [`CoreError`] when plan compilation or initialization
/// fails.
///
/// # Examples
///
/// ```
/// use flektor_core::application::operators::BuiltinOperators;
/// use flektor_core::application::plan::Planner;
/// use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;
/// use flektor_contracts::domain::utils::JsonMap;
/// use flektor_contracts::domain::workflow::WorkflowDocument;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let registry = BuiltinOperators::with_builtins()?;
/// let document = WorkflowDocument::from_json_str(
///     r#"{"api_version":"1.0.0","workflow":{"id":"demo","entry":["start"]},
///         "nodes":[{"id":"start","operation":"mapping","input":{}}]}"#,
/// )?;
/// let validated = document.into_validated(&registry)?;
/// let planner = Planner::new(&validated, JsonMap::new(), JsonMap::new())?;
/// assert_eq!(planner.definition_hash(), validated.definition_hash());
/// # Ok(())
/// # }
/// ```
pub struct Planner {
    pub(crate) graph: Arc<PlanGraph>,
    pub(crate) document: Arc<ValidatedDocument>,
    pub(crate) state: PlanState,
}

impl Planner {
    pub fn new(
        document: &ValidatedDocument,
        event: JsonMap,
        context: JsonMap,
    ) -> Result<Self, CoreError> {
        Self::new_with_options(document, event, context, Options::default())
    }

    pub fn new_with_options(
        document: &ValidatedDocument,
        event: JsonMap,
        context: JsonMap,
        options: Options,
    ) -> Result<Self, CoreError> {
        let compiled = WorkflowCompiler::global().get_or_compile(document)?;
        Self::from_compiled(&compiled, Arc::new(event), Arc::new(context), options)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn new_with_compiled(
        compiled: Arc<CompiledWorkflow>,
        event: JsonMap,
        context: JsonMap,
        options: Options,
    ) -> Result<Self, CoreError> {
        Self::from_compiled(&compiled, Arc::new(event), Arc::new(context), options)
    }

    /// Builds the planner of an execution that already has history. The recorded choices, timeouts,
    /// and errors come from one pass over `timeline` and replace those of `options`.
    #[doc(hidden)]
    pub fn resume_from_timeline(
        compiled: &Arc<CompiledWorkflow>,
        event: Arc<JsonMap>,
        context: Arc<JsonMap>,
        mut options: Options,
        timeline: &[TimelineEntry],
    ) -> Result<Self, CoreError> {
        let errors = TimelineFacts::from_timeline(timeline).restore_into(&mut options);
        let mut planner = Self::from_compiled(compiled, event, context, options)?;
        planner.state.errors = errors;
        Ok(planner)
    }

    pub fn set_execution_context(&mut self, execution: ExecutionContext) {
        self.state.execution = execution;
    }

    /// Makes one completed node's journaled cache metadata available to later expressions.
    #[doc(hidden)]
    pub fn set_node_cache_record(&mut self, node: &str, record: &NodeCacheRecord) {
        let mut cache = self
            .state
            .execution
            .metadata
            .get(NODE_CACHE_METADATA_KEY)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        cache.insert(node.to_owned(), record.expression_value());
        self.state
            .execution
            .metadata
            .insert(NODE_CACHE_METADATA_KEY.into(), Value::Object(cache));
    }

    fn from_compiled(
        compiled: &Arc<CompiledWorkflow>,
        event: Arc<JsonMap>,
        context: Arc<JsonMap>,
        mut options: Options,
    ) -> Result<Self, CoreError> {
        let graph = compiled.graph();
        let node_count = graph.nodes.len();
        let compiled_document = compiled.document.clone();
        let planner = Self {
            graph,
            document: compiled_document.clone(),
            state: PlanState {
                strict_null_comparisons: compiled_document.workflow.null_comparison_mode
                    == Some(NullComparisonMode::Strict),
                statuses: vec![NodeStatus::Pending; node_count],
                changed_statuses: BTreeSet::new(),
                outputs: NodeOutputs::default(),
                errors: HashMap::new(),
                event: SharedObject::new(event),
                context: SharedObject::new(context),
                variables: take(&mut options.variables),
                config: take(&mut options.config),
                consts: compiled_document.resolved_consts().shared_map(),
                skip_reasons: HashMap::new(),
                skipped_events: Vec::new(),
                unevaluable_nodes: Vec::new(),
                execution: take(&mut options.execution),
                started: false,
                completed_order: Vec::new(),
                saga_ops: SmallVec::new(),
                options,
                last_error: None,
                index: PlannerIndex::all_pending(node_count),
            },
        };
        Ok(planner)
    }

    pub fn definition_hash(&self) -> &str {
        self.document.definition_hash()
    }

    pub fn is_compensation_only(&self, name: &str) -> bool {
        self.graph
            .id_of(name)
            .is_some_and(|id| self.graph.flags.is_compensation_only(id))
    }

    pub(crate) fn node_of(&self, name: &str) -> Option<&Node> {
        self.graph.id_of(name).and_then(|id| self.graph.node(id))
    }

    pub fn compensator_of(&self, name: &str) -> Option<&str> {
        self.node_of(name)
            .and_then(|node| node.spec.compensate_with())
    }

    pub fn output_validator(&self, node: &str) -> Option<&SchemaValidator> {
        self.document.output_validator(node)
    }

    pub fn hook_output_validator(&self, moment: HookMoment) -> Option<&SchemaValidator> {
        self.document.hook_output_validator(moment)
    }

    pub fn last_error(&self) -> Option<&CoreError> {
        self.state.last_error.as_ref()
    }

    pub fn complete(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
    ) -> Result<(Vec<NodeDefinition>, bool, WorkflowStatus), CoreError> {
        let (scheduled, done, status) = self.complete_scheduled(name, output, run_err)?;
        Ok((
            scheduled
                .into_iter()
                .map(|item| (*item.spec).clone())
                .collect(),
            done,
            status,
        ))
    }

    pub fn complete_scheduled(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
    ) -> Result<(Vec<ScheduledNode>, bool, WorkflowStatus), CoreError> {
        let (scheduled, done, status, _) =
            self.complete_scheduled_internal(name, output, run_err, false)?;
        Ok((scheduled, done, status))
    }

    pub(crate) fn complete_scheduled_with_hold(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
    ) -> Result<ScheduledCompletionWithHold, CoreError> {
        self.complete_scheduled_internal(name, output, run_err, true)
    }

    fn complete_scheduled_internal(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
        hold_output: bool,
    ) -> Result<ScheduledCompletionWithHold, CoreError> {
        if !self.is_status(name, NodeStatus::Running) {
            return Ok((Vec::new(), self.done(), self.workflow_status(), None));
        }
        self.state.saga_ops.clear();
        self.state.completed_order.push(name.to_string());

        if self.is_compensation_only(name) {
            let (scheduled, done, status) = self.complete_compensator(name, run_err);
            return Ok((scheduled, done, status, None));
        }

        let held_output = if run_err.is_none() {
            self.set_status(name, NodeStatus::Succeeded);
            self.state
                .outputs
                .insert(name.to_string(), Value::Object(output));
            hold_output
                .then(|| self.hold_completed_output(name))
                .flatten()
        } else {
            self.set_status(name, NodeStatus::Failed);
            None
        };
        if run_err.is_none()
            && let Some(compensate_with) = self.compensator_of(name)
        {
            self.state.saga_ops.push(SagaOp::Push {
                node: name.to_string(),
                compensate_with: compensate_with.to_string(),
            });
        }
        let ready = self.ready_scheduled_from(name);
        let done = ready.is_empty()
            && !self.has_status(NodeStatus::Running)
            && !self.has_status(NodeStatus::Waiting);
        if done {
            self.skip_pending();
        }
        Ok((ready, done, self.workflow_status(), held_output))
    }

    pub(crate) fn hold_completed_output(&mut self, name: &str) -> Option<(String, JsonMap)> {
        if !self.is_status(name, NodeStatus::Succeeded)
            || !self
                .graph
                .nodes
                .iter()
                .any(|node| ReadinessGraph::post_gate_step(&node.spec) == Some(name))
        {
            return None;
        }
        let output = self.state.outputs.remove(name)?.as_object()?.clone();
        Some((name.to_string(), output))
    }

    fn complete_compensator(
        &mut self,
        name: &str,
        run_err: Option<&str>,
    ) -> (Vec<ScheduledNode>, bool, WorkflowStatus) {
        let Some(compensated) = self.compensated_by(name) else {
            return (Vec::new(), self.done(), self.workflow_status());
        };
        if let Some(error) = run_err {
            self.set_status(name, NodeStatus::Failed);
            self.state.saga_ops.push(SagaOp::MarkFailed {
                node: compensated.clone(),
                error: error.to_string(),
            });
        } else {
            self.set_status(name, NodeStatus::Succeeded);
            self.set_status(&compensated, NodeStatus::Compensated);
            self.state
                .saga_ops
                .push(SagaOp::MarkCompensated { node: compensated });
        }
        (Vec::new(), false, self.workflow_status())
    }

    pub fn take_saga_ops(&mut self) -> Vec<SagaOp> {
        take(&mut self.state.saga_ops).into_vec()
    }

    pub fn compensated_by(&self, compensator: &str) -> Option<String> {
        self.graph
            .nodes
            .iter()
            .find(|node| node.spec.compensate_with() == Some(compensator))
            .map(|node| node.spec.id.clone())
    }

    pub fn is_blocked_by_failure(&self) -> bool {
        self.has_blocking_failure()
    }

    pub fn complete_paused(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
    ) -> Result<(bool, WorkflowStatus), CoreError> {
        if !self.is_status(name, NodeStatus::Running) {
            return Ok((
                !self.has_status(NodeStatus::Running) && !self.has_status(NodeStatus::Waiting),
                self.workflow_status(),
            ));
        }
        self.state.completed_order.push(name.to_string());
        if run_err.is_some() {
            self.set_status(name, NodeStatus::Failed);
        } else {
            self.set_status(name, NodeStatus::Succeeded);
            self.state
                .outputs
                .insert(name.to_string(), Value::Object(output));
        }
        Ok((
            !self.has_status(NodeStatus::Running) && !self.has_status(NodeStatus::Waiting),
            self.workflow_status(),
        ))
    }

    pub fn mark_waiting(&mut self, name: &str) -> Result<(), CoreError> {
        if !self.is_status(name, NodeStatus::Running) {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" is not running"),
            });
        }
        self.set_status(name, NodeStatus::Waiting);
        Ok(())
    }

    pub fn resume_waiting(
        &mut self,
        name: &str,
        output: JsonMap,
        run_err: Option<&str>,
    ) -> Result<(Vec<ScheduledNode>, bool, WorkflowStatus), CoreError> {
        if !self.is_status(name, NodeStatus::Waiting) {
            return Ok((Vec::new(), self.done(), self.workflow_status()));
        }
        self.set_status(name, NodeStatus::Running);
        self.complete_scheduled(name, output, run_err)
    }

    pub fn resolve_input_with(
        &self,
        spec: &NodeDefinition,
        snapshot: Arc<ExecutionSnapshot>,
    ) -> Result<ResolvedInput, CoreError> {
        Ok(ResolvedInput {
            values: self.resolve_values(spec)?,
            snapshot,
            ..ResolvedInput::default()
        })
    }

    pub fn resolve_input_with_generation(
        &self,
        spec: &NodeDefinition,
        snapshot: Arc<ExecutionSnapshot>,
        cache_generation: i64,
    ) -> Result<ResolvedInput, CoreError> {
        Ok(ResolvedInput {
            values: self.resolve_values_with_generation(spec, cache_generation)?,
            snapshot,
            cache_generation,
            ..ResolvedInput::default()
        })
    }

    fn resolve_values(&self, spec: &NodeDefinition) -> Result<JsonMap, CoreError> {
        self.resolve_values_with_generation(spec, self.state.options.cache_generation)
    }

    fn resolve_values_with_generation(
        &self,
        spec: &NodeDefinition,
        cache_generation: i64,
    ) -> Result<JsonMap, CoreError> {
        self.resolve_values_with_function_resolution(
            spec,
            cache_generation,
            self.state.options.function_resolver.as_ref(),
        )
        .map_err(PlannerResolutionError::into_core_error)
    }

    fn resolve_values_with_function_resolution(
        &self,
        spec: &NodeDefinition,
        cache_generation: i64,
        function_resolver: &dyn FunctionResolver,
    ) -> Result<JsonMap, PlannerResolutionError> {
        let (output_references, error_references) = self.dependency_names(spec);
        let _ = self.observe_referenced_outputs(&output_references);
        let errors = self.referenced_values(&error_references, &self.state.errors);

        let environment = Env {
            outputs: self.state.outputs.values(),
            errors: &errors,
            statuses: self,
            secrets: SecretMode::Deny,
            cache_generation,
            variables: &self.state.variables,
            config: &self.state.config,
            consts: self.state.consts.as_ref(),
            execution: &self.state.execution,
            item: None,
            accumulator: None,
            current_output: None,
            strict_null_comparisons: self.state.strict_null_comparisons,
            function_declarations: &self.document.document().functions,
            function_resolver,
            ..Env::empty()
        };

        let preserved_match = (spec.operation == Operation::WaitEvent)
            .then(|| spec.input.get("match").cloned())
            .flatten();
        let preserved_assert = (spec.operation == Operation::Assert)
            .then(|| spec.input.get("condition").cloned())
            .flatten();
        let preserved_while = (spec.operation == Operation::While).then(|| {
            (
                spec.input.get("condition").cloned(),
                spec.input.get("body").cloned(),
            )
        });
        // `output.map` is intentionally evaluated after WORKFLOW_CALL returns.
        // Keeping it out of the ordinary input plan also avoids treating a
        // reference to the call node itself as a scheduling dependency.
        let preserved_output_map = (spec.operation == Operation::WorkflowCall)
            .then(|| {
                let output = spec.input.get("output")?.as_object()?;
                output.get("map")?.as_object().cloned()
            })
            .flatten();
        let mut raw_input_map = spec.input.clone();
        if preserved_match.is_some() {
            raw_input_map.remove("match");
        }
        if preserved_assert.is_some() {
            raw_input_map.remove("condition");
        }
        if preserved_while.is_some() {
            raw_input_map.remove("condition");
            raw_input_map.remove("body");
        }
        if preserved_output_map.is_some()
            && let Some(output) = raw_input_map
                .get_mut("output")
                .and_then(Value::as_object_mut)
        {
            output.remove("map");
            if output.is_empty() {
                raw_input_map.remove("output");
            }
        }
        let raw_input = Value::Object(raw_input_map);
        let plan =
            (preserved_match.is_none() && preserved_assert.is_none() && preserved_while.is_none())
                .then(|| {
                    self.node_of(&spec.id)
                        .filter(|node| node.spec.input == spec.input)
                        .map(|node| Arc::clone(&node.input_plan))
                })
                .flatten();

        let evaluated_value = if let Some(cached_plan) = plan {
            cached_plan.evaluate(&environment)
        } else {
            ExprPlan::compile(&raw_input).and_then(|plan| plan.evaluate(&environment))
        }
        .map_err(|error| match error {
            ExprError::FunctionsPending(calls) => PlannerResolutionError::FunctionsPending(calls),
            error => PlannerResolutionError::Expression(error),
        })?;

        match evaluated_value {
            Value::Object(mut map) => {
                if let Some(match_expression) = preserved_match {
                    map.insert("match".into(), match_expression);
                }
                if let Some(condition) = preserved_assert {
                    map.insert("condition".into(), condition);
                }
                if let Some((Some(condition), Some(body))) = preserved_while {
                    map.insert("condition".into(), condition);
                    map.insert("body".into(), body);
                }
                if let Some(output_map) = preserved_output_map {
                    let output = map
                        .entry("output")
                        .or_insert_with(|| Value::Object(JsonMap::new()));
                    let output = output.as_object_mut().ok_or_else(|| CoreError::Message {
                        message: "WORKFLOW_CALL output must resolve to an object".into(),
                    })?;
                    output.insert("map".into(), Value::Object(output_map));
                }
                Ok(map)
            }
            Value::Null => Ok(JsonMap::new()),
            _ => Err(PlannerResolutionError::Core(CoreError::Message {
                message: format!("node \"{}\" input must resolve to an object", spec.id),
            })),
        }
    }

    pub fn resolve_input(&self, spec: &NodeDefinition) -> Result<ResolvedInput, CoreError> {
        let values = self.resolve_values(spec)?;
        let snapshot = self.execution_snapshot();

        Ok(ResolvedInput {
            values,
            snapshot,
            expression_function_declarations: self.document.document().functions.clone(),
            ..ResolvedInput::default()
        })
    }

    /// Resolves a node input while preserving missing application calls for an async Host loop.
    pub fn resolve_input_with_functions(
        &self,
        spec: &NodeDefinition,
    ) -> Result<ResolvedInput, PlannerResolutionError> {
        self.resolve_input_with_function_resolver(
            spec,
            self.execution_snapshot_for(spec),
            self.state.options.function_resolver.as_ref(),
            self.state.options.cache_generation,
        )
    }

    /// Resolves a node input using a caller-owned resolver for one evaluation attempt.
    pub fn resolve_input_with_function_resolver(
        &self,
        spec: &NodeDefinition,
        snapshot: Arc<ExecutionSnapshot>,
        function_resolver: &dyn FunctionResolver,
        cache_generation: i64,
    ) -> Result<ResolvedInput, PlannerResolutionError> {
        let values = self.resolve_values_with_function_resolution(
            spec,
            cache_generation,
            function_resolver,
        )?;
        Ok(ResolvedInput {
            values,
            snapshot,
            expression_function_declarations: self.document.document().functions.clone(),
            ..ResolvedInput::default()
        })
    }

    /// Returns the Host-installed synchronous function resolver.
    pub fn function_resolver(&self) -> &dyn FunctionResolver {
        self.state.options.function_resolver.as_ref()
    }

    /// Clones the Host-installed resolver for use during asynchronous node execution.
    pub fn function_resolver_arc(&self) -> Arc<dyn FunctionResolver> {
        Arc::clone(&self.state.options.function_resolver)
    }

    #[doc(hidden)]
    pub fn set_function_resolver(&mut self, resolver: Arc<dyn FunctionResolver>) {
        self.state.options.function_resolver = resolver;
    }

    /// Returns the workflow's declared application functions.
    pub fn function_declarations(&self) -> &[WorkflowFunction] {
        &self.document.document().functions
    }

    pub fn execution_snapshot(&self) -> Arc<ExecutionSnapshot> {
        let node_statuses = self
            .graph
            .nodes
            .iter()
            .zip(&self.state.statuses)
            .map(|(node, status)| (node.spec.id.clone(), NodeExecutionState::from(*status)))
            .collect();

        Arc::new(ExecutionSnapshot {
            strict_null_comparisons: self.state.strict_null_comparisons,
            event: self.state.event.share(),
            context: self.state.context.share(),
            config: self.state.config.clone(),
            consts: self.state.consts.as_ref().clone(),
            node_cache: node_cache_metadata(&self.state.execution),
            variables: self.state.variables.clone(),
            extensions_state: self.state.options.extensions_state.clone(),
            node_outputs: self.outputs(),
            node_statuses,
        })
    }

    pub fn execution_snapshot_for(&self, spec: &NodeDefinition) -> Arc<ExecutionSnapshot> {
        let (references, _) = self.dependency_names(spec);
        Arc::new(ExecutionSnapshot {
            strict_null_comparisons: self.state.strict_null_comparisons,
            event: self.state.event.share(),
            context: self.state.context.share(),
            config: self.state.config.clone(),
            consts: self.state.consts.as_ref().clone(),
            node_cache: node_cache_metadata(&self.state.execution),
            variables: self.state.variables.clone(),
            extensions_state: self.state.options.extensions_state.clone(),
            node_outputs: self
                .observe_referenced_outputs(&references)
                .filter_map(|(name, value)| {
                    value
                        .as_object()
                        .map(|object| (name.clone(), object.clone()))
                })
                .collect(),
            node_statuses: self
                .graph
                .nodes
                .iter()
                .zip(&self.state.statuses)
                .map(|(node, status)| (node.spec.id.clone(), NodeExecutionState::from(*status)))
                .collect(),
        })
    }

    pub fn apply_extension_state_patches(
        &mut self,
        patches: &ExtensionStatePatches,
    ) -> Result<(), CoreError> {
        for (extension_id, patch) in patches {
            if extension_id.trim().is_empty() {
                return Err(CoreError::Message {
                    message: "extension state patch requires an extension id".into(),
                });
            }
            let state = self
                .state
                .options
                .extensions_state
                .entry(extension_id.clone())
                .or_default();
            patch
                .apply_validated(state)
                .map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })?;
        }
        self.state
            .options
            .extensions_state
            .retain(|_, state| !state.is_empty());
        Ok(())
    }

    pub fn nodes(&self) -> &[Node] {
        &self.graph.nodes
    }

    #[cfg(feature = "protocol")]
    #[doc(hidden)]
    pub fn seed_node_test_outputs(
        &mut self,
        tested_node: &str,
        outputs: &JsonMap,
    ) -> Result<(), CoreError> {
        for (node, output) in outputs {
            if node == tested_node {
                return Err(CoreError::Message {
                    message: format!(
                        "node test upstream fixture cannot refer to tested node \"{node}\""
                    ),
                });
            }
            let Some(id) = self.graph.id_of(node) else {
                return Err(CoreError::Message {
                    message: format!(
                        "node test upstream fixture refers to unknown node \"{node}\""
                    ),
                });
            };
            if self.graph.node(id).is_none() {
                return Err(CoreError::Message {
                    message: format!(
                        "node test upstream fixture refers to unknown node \"{node}\""
                    ),
                });
            }
            self.state.outputs.insert(node.clone(), output.clone());
            self.state.statuses[id.index()] = NodeStatus::Succeeded;
        }
        Ok(())
    }

    fn referenced_values(
        &self,
        references: &BTreeSet<String>,
        values: &HashMap<String, Value>,
    ) -> HashMap<String, Value> {
        let hydrated: HashMap<String, Value> = references
            .iter()
            .filter_map(|name| values.get(name).cloned().map(|value| (name.clone(), value)))
            .collect();
        let entries = hydrated
            .values()
            .map(|value| value.as_object().map_or(1, serde_json::Map::len))
            .sum();
        Metrics::outputs_hydrated(hydrated.len(), entries);
        hydrated
    }

    /// Records and returns the referenced outputs that exist.
    fn observe_referenced_outputs<'a>(
        &'a self,
        references: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = (&'a String, &'a Value)> {
        let outputs = references
            .iter()
            .filter_map(|name| self.state.outputs.get(name).map(|value| (name, value)));
        let (count, entries) = outputs
            .clone()
            .fold((0, 0), |(count, entries), (_, value)| {
                (
                    count + 1,
                    entries + value.as_object().map_or(1, serde_json::Map::len),
                )
            });
        Metrics::outputs_hydrated(count, entries);
        outputs
    }

    fn dependency_names(&self, spec: &NodeDefinition) -> (BTreeSet<String>, BTreeSet<String>) {
        let plan = self
            .node_of(&spec.id)
            .filter(|node| node.spec.input == spec.input)
            .map(|node| Arc::clone(&node.input_plan));
        let dependencies = plan.map_or_else(
            || {
                ReferenceSet::collect_node_output_refs(&Value::Object(spec.input.clone()))
                    .into_iter()
                    .map(|node| ExpressionDependency {
                        kind: ExpressionDependencyKind::NodeOutput,
                        node,
                        path: String::new(),
                    })
                    .collect()
            },
            |plan| plan.dependencies(),
        );
        let mut outputs = BTreeSet::new();
        let mut errors = BTreeSet::new();
        for dependency in dependencies {
            match dependency.kind {
                ExpressionDependencyKind::NodeOutput => {
                    outputs.insert(dependency.node);
                }
                ExpressionDependencyKind::NodeError => {
                    errors.insert(dependency.node);
                }
                ExpressionDependencyKind::NodeStatus | ExpressionDependencyKind::NodeCache => {}
            }
        }
        (outputs, errors)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::NodeExecutionState;
    use crate::domain::workflow::NodeStatus;
    use crate::domain::workflow::WorkflowFunction;
    use crate::expressions::{
        DiagnosticCode, ExpressionResolver, FunctionFailure, FunctionRegistry,
    };
    use crate::plan::fixtures::{JsonMap, ValidatedDocument, ir, json, names, planner};
    use crate::plan::planner::Planner;
    use crate::plan::types::Options;
    use std::sync::Arc;

    #[test]
    fn registered_strict_null_mode_reaches_workflow_expression_evaluation() {
        let definition = ir(&json!({
            "workflow": {
                "entry": ["start"],
                "null_comparison_mode": "strict"
            },
            "nodes": [{
                "id": "start",
                "operation": "mapping",
                "input": {}
            }]
        }));
        let validated = ValidatedDocument::try_from(definition).expect("validated workflow");
        let planner = Planner::new(&validated, JsonMap::new(), JsonMap::new())
            .expect("planner with strict null mode");
        let expression = json!({"$neq": ["@event.missing", "DECLINED"]});

        let error =
            ExpressionResolver::resolve_owned(&expression, &planner.expression_environment())
                .expect_err("strict null comparisons fail during workflow evaluation");

        assert_eq!(error.code(), DiagnosticCode::StrictNullOperand);
        assert!(planner.execution_snapshot().strict_null_comparisons);
    }

    #[test]
    fn workflow_declared_expression_functions_resolve_in_planner_inputs() {
        let document = ir(&json!({
            "workflow": {"entry": ["start"]},
            "functions": [{"name": "app.double", "version": "1", "args": 1}],
            "nodes": [{
                "id": "start",
                "operation": "mapping",
                "input": {"values": {
                    "total": {"$call": {"fn": "app.double", "args": ["@event.value"]}}
                }}
            }]
        }));
        let validated = ValidatedDocument::try_from(document).expect("validated workflow");
        let mut functions = FunctionRegistry::default();
        functions
            .register(
                WorkflowFunction {
                    name: "app.double".into(),
                    version: "1".into(),
                    args: 1,
                    args_schema: None,
                    result_schema: None,
                },
                |args| {
                    args[0]
                        .as_i64()
                        .map(|value| json!(value * 2))
                        .ok_or_else(|| FunctionFailure::new("INVALID_ARGUMENT"))
                },
            )
            .expect("registered function");
        let options = Options {
            function_resolver: Arc::new(functions),
            ..Options::default()
        };
        let planner = Planner::new_with_options(
            &validated,
            JsonMap::from_iter([("value".into(), json!(21))]),
            Default::default(),
            options,
        )
        .expect("planner");
        let node = validated.nodes.first().expect("start node");

        let resolved = planner.resolve_input(node).expect("input resolves");

        assert_eq!(resolved.values["values"]["total"], json!(42));
    }

    #[test]
    fn resolve_input_carries_the_event_context_and_upstream_outputs() {
        // Arrange
        let definition = ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {
                        "values": {}
                    }
                },
                {
                    "id": "use",
                    "operation": "mapping",
                    "input": {
                        "values": {
                            "from": "@node.start.output.total",
                            "duplicate": "@node.start.output.total"
                        }
                    }
                }
            ],
            "edges": [{"from": "start", "to": "use"}],
            "workflow": {
                "entry": [
                    "start"
                ]
            }
        }));
        let event = json!({"orderId": "A-1"}).as_object().cloned().unwrap();
        let context = json!({"tenant": "acme"}).as_object().cloned().unwrap();
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, event.clone(), context.clone()).expect("planner");
        planner.initial_scheduled();

        let output = json!({"total": 7}).as_object().cloned().unwrap();
        // Act
        let (ready, _, _) = planner
            .complete_scheduled("start", output.clone(), None)
            .expect("complete");

        // Act
        let input = planner.resolve_input(&ready[0].spec).expect("resolve");
        // Assert
        assert_eq!(*input.event(), event);
        assert_eq!(*input.context(), context);
        assert_eq!(input.node_outputs().get("start"), Some(&output));
        assert_eq!(
            input.node_statuses().get("start"),
            Some(&NodeExecutionState::Succeeded)
        );
        assert_eq!(input.values["values"]["from"], json!(7));
    }

    #[test]
    fn workflow_call_output_map_stays_authored_until_the_child_returns() {
        // Arrange
        let definition = ir(&json!({
            "nodes": [{
                "id": "call",
                "operation": "workflow_call",
                "input": {
                    "workflowId": "child",
                    "output": {
                        "map": {
                            "status": "@node.call.output.statusCode"
                        }
                    }
                }
            }],
            "workflow": {"entry": ["call"]}
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        let scheduled = planner.initial_scheduled();

        // Act
        let input = planner.resolve_input(&scheduled[0].spec).expect("resolve");

        // Assert
        assert_eq!(
            input.values["output"]["map"]["status"],
            "@node.call.output.statusCode"
        );
    }

    #[test]
    fn execution_snapshots_share_the_event_and_the_context_with_the_planner() {
        // Arrange
        let definition = ir(&json!({
            "event_schema": {"type": "object"},
            "nodes": [{"id": "start", "operation": "mapping", "input": {}}],
            "edges": [],
            "workflow": {"entry": ["start"]}
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let event = json!({"order": 1}).as_object().unwrap().clone();
        let context = json!({"tenant": "a"}).as_object().unwrap().clone();
        let planner = Planner::new(&definition, event.clone(), context.clone()).expect("planner");

        // Act
        let first = planner.execution_snapshot_for(&definition.nodes[0]);
        let second = planner.execution_snapshot();

        // Assert
        assert_eq!((&*first.event, &*first.context), (&event, &context));
        assert!(Arc::ptr_eq(&first.event, &second.event));
        assert!(Arc::ptr_eq(&first.context, &second.context));
    }

    #[test]
    fn execution_snapshot_for_node_only_hydrates_referenced_outputs() {
        // Arrange
        let definition = ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "unused",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "use",
                    "operation": "mapping",
                    "input": {
                        "values": {
                            "from": "@node.start.output.total",
                            "duplicate": "@node.start.output.total"
                        }
                    }
                }
            ],
            "edges": [{"from": "start", "to": "use"}],
            "workflow": {
                "entry": [
                    "start",
                    "unused"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let mut planner =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        planner.restore(
            &[
                ("start".into(), NodeStatus::Succeeded),
                ("unused".into(), NodeStatus::Succeeded),
                ("use".into(), NodeStatus::Pending),
            ]
            .into_iter()
            .collect(),
            [
                (
                    "start".into(),
                    json!({"total": 7}).as_object().unwrap().clone(),
                ),
                (
                    "unused".into(),
                    json!({"large": "not needed"}).as_object().unwrap().clone(),
                ),
            ]
            .into_iter()
            .collect(),
        );

        let use_node = definition
            .nodes
            .iter()
            .find(|node| node.id == "use")
            .expect("use node");
        // Act
        let snapshot = planner.execution_snapshot_for(use_node);

        // Assert
        assert_eq!(snapshot.node_outputs.len(), 1);
        assert_eq!(
            snapshot.node_outputs.get("start"),
            Some(&json!({"total": 7}).as_object().unwrap().clone())
        );
        assert!(!snapshot.node_outputs.contains_key("unused"));
    }

    #[test]
    fn an_unknown_node_is_ignored_rather_than_fatal() {
        // Arrange
        let mut planner = planner();
        planner.initial_scheduled();

        let (ready, _, _) = planner
            .complete_scheduled("ghost", JsonMap::new(), None)
            .expect("an unknown name is not fatal");
        // Assert
        assert!(names(&ready).is_empty());
        assert!(planner.last_error().is_none());
        assert_eq!(planner.status("start"), Some(NodeStatus::Running));
        assert_eq!(planner.status("ghost"), None);
    }
}
