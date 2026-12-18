#[derive(Default)]
pub(super) struct NodeSlot {
    pub(super) id: Arc<str>,
    pub(super) operation: String,
    pub(super) hermetic: bool,
    pub(super) input: BTreeMap<String, ValueExpr>,
    pub(super) flow_control: Option<AuthoringFlowControl>,
    pub(super) breakpoint: Option<Breakpoint>,
    pub(super) timeout: Option<u64>,
    pub(super) retries: Option<RetryPolicy>,
    pub(super) cache: Option<CachePolicy>,
    pub(super) circuit_breaker: Option<CircuitBreakerPolicy>,
    pub(super) compensate_with: Option<String>,
    pub(super) acknowledge_duplicate_effects: bool,
    pub(super) costly_subject_call: bool,
    pub(super) on_failure: Option<OnFailure>,
    pub(super) on_skip: Option<OnSkip>,
    pub(super) repeat: Option<RepeatPolicy>,
    pub(super) precondition: Option<ValueExpr>,
    pub(super) output_schema: Option<Value>,
    pub(super) placement: Option<WorkerSelector>,
    pub(super) dispatch: Option<NodeDispatch>,
    pub(super) trace: Option<NodeTracePolicy>,
    pub(super) metrics: Option<NodeMetricsPolicy>,
    pub(super) simulation: Option<SimulationConfig>,
}
pub(super) fn node_to_authoring(node: &NodeSlot) -> Result<AuthoringNode, ValueExprError> {
    let mut input = serde_json::Map::new();
    for (key, value) in &node.input {
        input.insert(key.clone(), value.to_json()?);
    }
    let input = Value::Object(input);
    Ok(AuthoringNode {
        id: node.id.to_string(),
        operation: node.operation.clone(),
        fragment: None,
        with: BTreeMap::new(),
        hermetic: node.hermetic,
        input,
        cancel_on: None,
        flow_control: node.flow_control.clone(),
        breakpoint: node.breakpoint,
        timeout: node.timeout,
        retries: node.retries.clone(),
        retry: None,
        cache: node.cache.clone(),
        circuit_breaker: node.circuit_breaker.clone(),
        compensate_with: node.compensate_with.clone(),
        acknowledge_duplicate_effects: node.acknowledge_duplicate_effects,
        costly_subject_call: node.costly_subject_call,
        on_failure: node.on_failure,
        on_skip: node.on_skip,
        repeat: node.repeat.clone(),
        precondition: node
            .precondition
            .as_ref()
            .map(ValueExpr::to_json)
            .transpose()?,
        output_schema: node.output_schema.clone(),
        placement: node.placement.clone(),
        dispatch: node.dispatch.clone(),
        trace: node.trace.clone(),
        metrics: node.metrics.clone(),
        simulation: node.simulation.clone(),
    })
}
#[non_exhaustive]
/// Fluent configuration interface for one workflow node.
pub struct NodeBuilder<'w> {
    pub(super) workflow: &'w mut WorkflowBuilder,
    pub(super) index: usize,
}

impl<'w> NodeBuilder<'w> {
    /// Sets whether the node is declared hermetic.
    pub fn hermetic(self, enabled: bool) -> Self {
        self.workflow.nodes[self.index].hermetic = enabled;
        self
    }

    /// Adds expressions that produce the operator's input fields.
    pub fn input(
        self,
        fields: impl IntoIterator<Item = (impl Into<String>, ValueExpr)>,
    ) -> NodeHandle {
        for (key, value) in fields {
            self.workflow.nodes[self.index]
                .input
                .insert(key.into(), value);
        }
        self.workflow.node_handle(self.index)
    }

    /// Sets the node timeout in milliseconds.
    pub fn timeout(self, milliseconds: u64) -> Self {
        self.workflow.nodes[self.index].timeout = Some(milliseconds);
        self
    }

    /// Sets the node's flow-control policy.
    pub fn flow_control(self, policy: AuthoringFlowControl) -> Self {
        self.workflow.nodes[self.index].flow_control = Some(policy);
        self
    }

    /// Pauses execution at this node for the selected outcome.
    pub fn breakpoint(self, on: BreakpointMode) -> Self {
        self.workflow.nodes[self.index].breakpoint = Some(Breakpoint { on });
        self
    }

    /// Sets the retry policy for failed invocations.
    pub fn retries(self, policy: RetryPolicy) -> Self {
        self.workflow.nodes[self.index].retries = Some(policy);
        self
    }

    /// Sets the cache policy for reusable node output.
    pub fn cache(self, policy: CachePolicy) -> Self {
        self.workflow.nodes[self.index].cache = Some(policy);
        self
    }

    /// Sets the circuit-breaker policy for operator calls.
    pub fn circuit_breaker(self, policy: CircuitBreakerPolicy) -> Self {
        self.workflow.nodes[self.index].circuit_breaker = Some(policy);
        self
    }

    /// Names the node that compensates for this node's completed work.
    pub fn compensate_with(self, node: impl Into<String>) -> Self {
        self.workflow.nodes[self.index].compensate_with = Some(node.into());
        self
    }

    /// Records the author's acknowledgement of possible duplicate external effects.
    pub fn acknowledge_duplicate_effects(self) -> Self {
        self.workflow.nodes[self.index].acknowledge_duplicate_effects = true;
        self
    }

    /// Marks this external call as costly enough to recommend result caching by subject.
    pub fn costly_subject_call(self, enabled: bool) -> Self {
        self.workflow.nodes[self.index].costly_subject_call = enabled;
        self
    }

    /// Sets the policy applied when the node fails.
    pub fn on_failure(self, policy: OnFailure) -> Self {
        self.workflow.nodes[self.index].on_failure = Some(policy);
        self
    }

    /// Sets the policy applied when the node is skipped.
    pub fn on_skip(self, policy: OnSkip) -> Self {
        self.workflow.nodes[self.index].on_skip = Some(policy);
        self
    }

    /// Sets the repeated-execution policy for this node.
    pub fn repeat(self, policy: RepeatPolicy) -> Self {
        self.workflow.nodes[self.index].repeat = Some(policy);
        self
    }

    /// Sets a predicate that must pass before the node runs.
    pub fn precondition(self, predicate: ValueExpr) -> Self {
        self.workflow.nodes[self.index].precondition = Some(predicate);
        self
    }

    /// Sets the schema used to validate the node's output.
    pub fn output_schema(self, schema: Value) -> Self {
        self.workflow.nodes[self.index].output_schema = Some(schema);
        self
    }

    /// Sets the worker selector used to place remote work.
    pub fn placement(self, selector: WorkerSelector) -> Self {
        self.workflow.nodes[self.index].placement = Some(selector);
        self
    }

    /// Explicitly selects local execution for this node.
    pub fn local(self) -> Self {
        self.workflow.nodes[self.index].dispatch = Some(NodeDispatch {
            mode: NodeDispatchMode::Local,
            capabilities: Default::default(),
        });
        self
    }

    /// Explicitly selects remote execution for this node.
    pub fn remote(self) -> Self {
        self.workflow.nodes[self.index].dispatch = Some(NodeDispatch {
            mode: NodeDispatchMode::Remote,
            capabilities: Default::default(),
        });
        self
    }

    /// Requires capabilities from the selected remote worker.
    pub fn requires(self, capabilities: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let dispatch = self.workflow.nodes[self.index]
            .dispatch
            .get_or_insert_with(|| NodeDispatch {
                mode: NodeDispatchMode::Remote,
                capabilities: Default::default(),
            });
        dispatch.mode = NodeDispatchMode::Remote;
        dispatch
            .capabilities
            .extend(capabilities.into_iter().map(Into::into));
        self
    }

    /// Sets this node's metric declarations and selections.
    pub fn metrics(self, metrics: NodeMetricsPolicy) -> Self {
        self.workflow.nodes[self.index].metrics = Some(metrics);
        self
    }

    /// Sets trace capture policy for this node.
    pub fn trace(self, trace: NodeTracePolicy) -> Self {
        self.workflow.nodes[self.index].trace = Some(trace);
        self
    }

    /// Configures a trace span, serializing its attributes into the workflow document.
    pub fn span(self, span: Span) -> Result<Self, ValueExprError> {
        let attributes = span
            .attributes
            .iter()
            .map(|(name, value)| Ok((name.clone(), value.to_json()?)))
            .collect::<Result<_, ValueExprError>>()?;
        self.workflow.nodes[self.index].trace = Some(NodeTracePolicy {
            name: Some(span.name),
            record_input: Some(span.record_input),
            attributes: Some(attributes),
            ..NodeTracePolicy::default()
        });
        Ok(self)
    }

    /// Sets the simulation configuration used by local operator tests.
    pub fn simulation(self, config: SimulationConfig) -> Self {
        self.workflow.nodes[self.index].simulation = Some(config);
        self
    }

    /// Returns a handle for referring to this node in later authoring calls.
    pub fn handle(self) -> NodeHandle {
        self.workflow.node_handle(self.index)
    }
}
