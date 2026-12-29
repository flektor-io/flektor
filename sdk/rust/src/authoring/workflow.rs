#[cfg(feature = "yaml")]
use serde::de::EnumAccess as DeEnumAccess;
#[cfg(feature = "yaml")]
use serde::de::Error as DeError;
#[cfg(feature = "yaml")]
use serde::de::MapAccess as DeMapAccess;
#[cfg(feature = "yaml")]
use serde::de::SeqAccess as DeSeqAccess;
#[cfg(feature = "yaml")]
use serde::de::Visitor as DeVisitor;
#[cfg(feature = "yaml")]
use std::fmt::Formatter as FmtFormatter;
use std::iter::empty as IterEmpty;
use std::str::from_utf8 as StrFromUtf8;
#[non_exhaustive]
/// Builder for a workflow definition, its metadata, nodes, and control-flow edges.
pub struct WorkflowBuilder {
    builder: u64,
    id: String,
    name: Option<String>,
    input_schema: Option<Value>,
    output_schema: Option<Value>,
    sensitive_data: Option<Vec<String>>,
    completion_policy: Option<CompletionPolicy>,
    response_node: Option<String>,
    output_mode: Option<String>,
    metrics_policy: Option<MetricsPolicy>,
    policies: WorkflowPolicies,
    runtime_profile: Option<ProfileSelector>,
    placement: Option<WorkerSelector>,
    queue: Option<String>,
    decision_budget_ms: Option<u32>,
    timeout_ms: Option<u64>,
    on_budget_exhausted: Option<OnBudgetExhausted>,
    trace: Option<WorkflowTracePolicy>,
    consts: Vec<BTreeMap<String, Value>>,
    lets: Vec<BTreeMap<String, Value>>,
    includes: Vec<DocumentInclude>,
    tools: BTreeMap<String, ToolPin>,
    functions: Vec<WorkflowFunction>,
    defers: Vec<DeferSpec>,
    max_fan_out: Option<u32>,
    pub(super) nodes: Vec<NodeSlot>,
    edges: Vec<Edge>,
    entry: Vec<NodeHandle>,
    event_catalog: EventCatalog,
    diagnostics: Vec<Diagnostic>,
}

impl WorkflowBuilder {
    fn new(id: &str) -> Self {
        Self {
            builder: NEXT_BUILDER.fetch_add(1, Ordering::Relaxed),
            id: id.to_string(),
            name: None,
            input_schema: None,
            output_schema: None,
            sensitive_data: None,
            completion_policy: None,
            response_node: None,
            output_mode: None,
            metrics_policy: None,
            policies: WorkflowPolicies::default(),
            runtime_profile: None,
            placement: None,
            queue: None,
            decision_budget_ms: None,
            timeout_ms: None,
            on_budget_exhausted: None,
            trace: None,
            consts: Vec::new(),
            lets: Vec::new(),
            includes: Vec::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            max_fan_out: None,
            nodes: Vec::new(),
            edges: Vec::new(),
            entry: Vec::new(),
            event_catalog: EventCatalog::new("1"),
            diagnostics: Vec::new(),
        }
    }

    /// Returns a reference to the triggering event payload.
    pub fn input(&self) -> ValueExpr {
        ValueExpr::InputRef(Path::new())
    }

    /// Sets the human-readable workflow name.
    pub fn name(&mut self, name: impl Into<String>) -> &mut Self {
        self.name = Some(name.into());
        self
    }

    /// Adds an immutable named JSON constant to the workflow.
    pub fn constant(&mut self, name: impl Into<String>, value: Value) -> &mut Self {
        self.consts.push(BTreeMap::from([(name.into(), value)]));
        self
    }

    /// Pins a tool name to a versioned tool reference.
    pub fn tool(&mut self, name: impl Into<String>, pin: &str) -> &mut Self {
        let name = name.into();
        match ToolPin::parse(pin) {
            Ok(tool) if tool.name == name => {
                self.tools.insert(name, tool);
            }
            Ok(tool) => {
                let mut diagnostic = Diagnostic::new("invalid_document", "tools");
                diagnostic.reference = Some(format!(
                    "tool pin name {} does not match declaration {}",
                    tool.name, name
                ));
                self.diagnostics.push(diagnostic);
            }
            Err(error) => {
                let mut diagnostic = Diagnostic::new("invalid_document", "tools");
                diagnostic.reference = Some(error.to_string());
                self.diagnostics.push(diagnostic);
            }
        }
        self
    }

    /// Declares an application function that expressions in this workflow may call.
    pub fn function(
        &mut self,
        name: impl Into<String>,
        version: impl Into<String>,
        args: u8,
    ) -> &mut Self {
        self.functions.push(WorkflowFunction {
            name: name.into(),
            version: version.into(),
            args,
            args_schema: None,
            result_schema: None,
        });
        self
    }

    /// Declares an application function with optional JSON Schema validation.
    pub fn function_with_schemas(
        &mut self,
        name: impl Into<String>,
        version: impl Into<String>,
        args: u8,
        args_schema: Option<Vec<Value>>,
        result_schema: Option<Value>,
    ) -> &mut Self {
        self.functions.push(WorkflowFunction {
            name: name.into(),
            version: version.into(),
            args,
            args_schema,
            result_schema,
        });
        self
    }

    /// Adds a deferred workflow invocation declaration.
    pub fn defer(&mut self, declaration: DeferSpec) -> &mut Self {
        self.defers.push(declaration);
        self
    }

    /// Sets the maximum number of items accepted by fan-out operators.
    pub fn max_fan_out(&mut self, max_fan_out: u32) -> &mut Self {
        self.max_fan_out = Some(max_fan_out);
        self
    }

    /// Sets the JSON schema used to validate workflow input.
    pub fn input_schema(&mut self, schema: Value) -> &mut Self {
        self.input_schema = Some(schema);
        self
    }

    /// Sets the JSON schema used to validate workflow output.
    pub fn output_schema(&mut self, schema: Value) -> &mut Self {
        self.output_schema = Some(schema);
        self
    }

    /// Adds a named immutable workflow variable.
    pub fn let_value(&mut self, name: impl Into<String>, value: Value) -> &mut Self {
        self.lets.push(BTreeMap::from([(name.into(), value)]));
        self
    }

    /// Includes selected sections from another workflow document.
    pub fn include(
        &mut self,
        reference: impl Into<String>,
        bring: impl IntoIterator<Item = IncludeSection>,
    ) -> &mut Self {
        self.includes.push(DocumentInclude {
            reference: reference.into(),
            bring: bring.into_iter().collect(),
        });
        self
    }

    /// Adds a named event schema to the workflow event catalog.
    pub fn event(&mut self, name: impl Into<String>, schema: Value) -> &mut Self {
        match EventSchema::new(schema) {
            Ok(schema) => {
                if let Err(error) = self.event_catalog.insert(name, schema) {
                    let mut diagnostic = Diagnostic::new("invalid_event_catalog", "eventCatalog");
                    diagnostic.reference = Some(error.to_string());
                    self.diagnostics.push(diagnostic);
                }
            }
            Err(error) => {
                let mut diagnostic = Diagnostic::new("unsupported_event_schema", "eventCatalog");
                diagnostic.reference = Some(error.to_string());
                self.diagnostics.push(diagnostic);
            }
        }
        self
    }

    /// Adds a node that waits for an event matching the correlation key and timeout.
    pub fn wait_for(
        &mut self,
        id: &str,
        event_name: &str,
        correlation_key: &str,
        timeout_ms: u64,
    ) -> NodeHandle {
        self.node_named(id, "core.wait_event").input([
            (
                "eventName",
                ValueExpr::Literal(Value::String(event_name.into())),
            ),
            (
                "correlationKey",
                ValueExpr::Literal(Value::String(correlation_key.into())),
            ),
            (
                "timeoutMs",
                ValueExpr::Literal(Value::Number(timeout_ms.into())),
            ),
        ])
    }

    /// Adds a node that waits for the supplied duration.
    pub fn delay(&mut self, id: &str, duration_ms: u64) -> NodeHandle {
        self.node_named(id, "core.delay").input([(
            "durationMs",
            ValueExpr::Literal(Value::Number(duration_ms.into())),
        )])
    }

    /// Adds a node that invokes another workflow.
    pub fn workflow_call(
        &mut self,
        id: &str,
        workflow_id: impl Into<String>,
        version: Option<impl Into<String>>,
        event: Option<ValueExpr>,
    ) -> NodeHandle {
        let mut fields: Vec<(String, ValueExpr)> = vec![(
            "workflowId".to_string(),
            ValueExpr::Literal(Value::String(workflow_id.into())),
        )];
        if let Some(version) = version {
            fields.push((
                "version".into(),
                ValueExpr::Literal(Value::String(version.into())),
            ));
        }
        if let Some(event) = event {
            fields.push(("event".into(), event));
        }
        self.node_named(id, "core.workflow_call").input(fields)
    }

    /// Adds a workflow call with an explicit input mapping and optional variable binding.
    pub fn workflow_call_with_input<I, K>(
        &mut self,
        id: &str,
        workflow_id: impl Into<String>,
        version: Option<impl Into<String>>,
        event: Option<ValueExpr>,
        input_map: I,
        bind_variables: bool,
    ) -> NodeHandle
    where
        I: IntoIterator<Item = (K, ValueExpr)>,
        K: Into<String>,
    {
        self.workflow_call_with_bindings(
            id,
            workflow_id,
            version,
            event,
            input_map,
            IterEmpty::<(String, ValueExpr)>(),
            bind_variables,
        )
    }

    /// Adds a workflow call with explicit input and output mappings.
    #[allow(clippy::too_many_arguments)]
    pub fn workflow_call_with_bindings<I, K, O, P>(
        &mut self,
        id: &str,
        workflow_id: impl Into<String>,
        version: Option<impl Into<String>>,
        event: Option<ValueExpr>,
        input_map: I,
        output_map: O,
        bind_variables: bool,
    ) -> NodeHandle
    where
        I: IntoIterator<Item = (K, ValueExpr)>,
        K: Into<String>,
        O: IntoIterator<Item = (P, ValueExpr)>,
        P: Into<String>,
    {
        let mut fields = vec![(
            "workflowId".to_string(),
            ValueExpr::Literal(Value::String(workflow_id.into())),
        )];
        if let Some(version) = version {
            fields.push((
                "version".into(),
                ValueExpr::Literal(Value::String(version.into())),
            ));
        }
        if let Some(event) = event {
            fields.push(("event".into(), event));
        }
        let input = input_map
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<BTreeMap<_, _>>();
        fields.push((
            "input".into(),
            ValueExpr::Object(BTreeMap::from_iter([(
                "map".into(),
                ValueExpr::Object(input),
            )])),
        ));
        let output = output_map
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<BTreeMap<_, _>>();
        if !output.is_empty() {
            fields.push((
                "output".into(),
                ValueExpr::Object(BTreeMap::from_iter([(
                    "map".into(),
                    ValueExpr::Object(output),
                )])),
            ));
        }
        if bind_variables {
            fields.push((
                "bindVariables".into(),
                ValueExpr::Literal(Value::Bool(true)),
            ));
        }
        self.node_named(id, "core.workflow_call").input(fields)
    }

    /// Adds a node that invokes a configured entity target.
    pub fn entity_call(
        &mut self,
        id: &str,
        target: InvocationTarget,
        input: ValueExpr,
    ) -> NodeHandle {
        let target = serde_json::to_value(target).unwrap_or(Value::Null);
        self.node_named(id, "core.entity_call")
            .input([("target", ValueExpr::Literal(target)), ("input", input)])
    }

    /// Adds a node that emits a signal with the supplied payload.
    pub fn signal(&mut self, id: &str, name: impl Into<String>, payload: ValueExpr) -> NodeHandle {
        self.node_named(id, "signal").input([
            ("name", ValueExpr::Literal(Value::String(name.into()))),
            ("payload", payload),
        ])
    }

    /// Adds a node that creates or waits on a durable promise.
    pub fn promise(
        &mut self,
        id: &str,
        promise_id: impl Into<String>,
        input: ValueExpr,
    ) -> NodeHandle {
        self.node_named(id, "promise").input([
            (
                "promiseId",
                ValueExpr::Literal(Value::String(promise_id.into())),
            ),
            ("input", input),
        ])
    }

    /// Adds a node that fans out over the supplied item expression.
    pub fn fan_out(&mut self, id: &str, items: ValueExpr) -> NodeHandle {
        self.node_named(id, "for_each").input([("items", items)])
    }

    /// Adds a try node with compensation steps for failed work.
    pub fn try_compensation(
        &mut self,
        id: &str,
        steps: ValueExpr,
        compensation: ValueExpr,
    ) -> NodeHandle {
        self.node_named(id, "try")
            .input([("steps", steps), ("compensation", compensation)])
    }

    /// Marks the supplied input or workflow fields as sensitive data.
    pub fn sensitive_data(&mut self, fields: Vec<String>) -> &mut Self {
        self.sensitive_data = Some(fields);
        self
    }

    /// Sets the policy used to determine when workflow execution completes.
    pub fn completion_policy(&mut self, policy: CompletionPolicy) -> &mut Self {
        self.completion_policy = Some(policy);
        self
    }

    /// Selects the node whose output becomes the workflow response.
    pub fn response_node(&mut self, node: impl Into<String>) -> &mut Self {
        self.response_node = Some(node.into());
        self
    }

    /// Sets how the workflow response output is shaped.
    pub fn output_mode(&mut self, mode: impl Into<String>) -> &mut Self {
        self.output_mode = Some(mode.into());
        self
    }

    /// Sets the workflow's typed metric declarations.
    pub fn metrics(&mut self, policy: MetricsPolicy) -> &mut Self {
        self.metrics_policy = Some(policy);
        self
    }

    /// Sets the workflow-level circuit-breaker policy.
    pub fn workflow_circuit_breaker(&mut self, policy: WorkflowCircuitBreakerPolicy) -> &mut Self {
        self.policies.circuit_breaker = Some(policy);
        self
    }

    /// Selects the runtime profile required by workflow execution.
    pub fn runtime_profile(&mut self, profile: ProfileSelector) -> &mut Self {
        self.runtime_profile = Some(profile);
        self
    }

    /// Selects worker placement constraints for this workflow.
    pub fn placement(&mut self, selector: WorkerSelector) -> &mut Self {
        self.placement = Some(selector);
        self
    }

    /// Selects the queue used for workflow activations.
    pub fn queue(&mut self, queue: impl Into<String>) -> &mut Self {
        self.queue = Some(queue.into());
        self
    }

    /// Sets the decision budget in milliseconds.
    pub fn decision_budget_ms(&mut self, budget: u32) -> &mut Self {
        self.decision_budget_ms = Some(budget);
        self
    }

    /// Sets the maximum execution duration in milliseconds.
    pub fn timeout_ms(&mut self, timeout_ms: u64) -> &mut Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Selects the behavior applied when the decision budget is exhausted.
    pub fn on_budget_exhausted(&mut self, policy: OnBudgetExhausted) -> &mut Self {
        self.on_budget_exhausted = Some(policy);
        self
    }

    /// Sets workflow trace attributes and sampling policy.
    pub fn trace(&mut self, trace: WorkflowTracePolicy) -> &mut Self {
        self.trace = Some(trace);
        self
    }

    /// Converts typed trace attributes into the workflow trace policy.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn trace_spec(&mut self, trace: Trace) -> Result<&mut Self, ValueExprError> {
        let attributes = trace
            .attributes
            .iter()
            .map(|(name, value)| Ok((name.clone(), value.to_json()?)))
            .collect::<Result<_, ValueExprError>>()?;
        self.trace = Some(WorkflowTracePolicy {
            attributes: Some(attributes),
            ..WorkflowTracePolicy::default()
        });
        Ok(self)
    }

    #[track_caller]
    /// Starts a node whose identifier is derived from the operation name.
    pub fn node(&mut self, operation: &str) -> NodeBuilder<'_> {
        self.node_named(last_segment(operation), operation)
    }

    #[track_caller]
    /// Starts a node with an explicit identifier and operation kind.
    pub fn node_named(&mut self, id: &str, operation: &str) -> NodeBuilder<'_> {
        let id: Arc<str> = Arc::from(id);
        let index = self.nodes.len();
        if self.nodes.iter().any(|node| node.id == id) {
            self.diagnostics.push(
                Diagnostic::new("duplicate_node_id", format!("nodes[{index}].id"))
                    .with_subject(id.as_ref())
                    .at_origin(),
            );
        }
        self.nodes.push(NodeSlot {
            id,
            operation: operation.to_string(),
            ..NodeSlot::default()
        });
        NodeBuilder {
            workflow: self,
            index,
        }
    }

    #[track_caller]
    /// Sets the workflow entry nodes.
    pub fn entry(&mut self, handles: impl IntoIterator<Item = NodeHandle>) {
        for handle in handles {
            if handle.builder != self.builder {
                self.diagnostics.push(
                    Diagnostic::new(
                        "foreign_handle",
                        format!("workflow.entry[{}]", self.entry.len()),
                    )
                    .with_subject(handle.id.as_ref()),
                );
            } else {
                self.entry.push(handle);
            }
        }
    }

    /// Validates workflow structure without compiling expressions or consulting a catalog.
    pub fn validate(&self) -> Report {
        let mut diagnostics = self.diagnostics.clone();
        match self.build_authoring() {
            Ok(document) => diagnostics.extend(structural_validate(&document)),
            Err(build) => diagnostics.extend(build),
        }
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: true,
            compaction: None,
            diagnostics,
            levels_run: vec![ValidationLevel::Structural],
        }
    }

    /// Validates structure and the embedded operation catalog without compiling expressions.
    pub fn validate_catalog(&self) -> Report {
        let Some(catalog) = generated_operation_catalog() else {
            return catalog_load_report();
        };
        self.validate_with(catalog)
    }

    /// Validates structure and semantics against the supplied operation catalog.
    pub fn validate_with(&self, catalog: &OperationCatalog) -> Report {
        let mut diagnostics = self.diagnostics.clone();
        match self.build_authoring() {
            Ok(document) => {
                diagnostics.extend(structural_validate(&document));
                diagnostics.extend(semantic_validate(&document, catalog));
            }
            Err(build) => diagnostics.extend(build),
        }
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            compaction: None,
            diagnostics,
            levels_run: vec![ValidationLevel::Structural, ValidationLevel::Catalog],
        }
    }

    /// Validates expressions, references, operation inputs, and dependency order using the
    /// generated operation catalog.
    pub fn validate_semantic(&self) -> Report {
        self.validate_semantic_with_options(&AuthoringValidationOptions::default())
    }

    /// Runs full offline semantic validation with optional diagnostic code suppression.
    pub fn validate_semantic_with_options(&self, options: &AuthoringValidationOptions) -> Report {
        let mut diagnostics = self.diagnostics.clone();
        let mut compaction = None;
        match self.build_authoring() {
            Ok(document) => {
                if let Some(catalog) = generated_operation_catalog() {
                    let (semantic, summary) =
                        semantic_diagnostics(&document, catalog, None, options);
                    diagnostics.extend(semantic);
                    compaction = summary;
                } else {
                    diagnostics.push(
                        Diagnostic::new("catalog_digest_mismatch", "catalog.digest")
                            .with_expected("the embedded operation catalog has a valid digest")
                            .with_docs("features/24#contract-owners")
                            .with_severity(DiagnosticSeverity::Error),
                    );
                }
            }
            Err(build) => diagnostics.extend(build),
        }
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            diagnostics,
            levels_run: vec![
                ValidationLevel::Structural,
                ValidationLevel::Catalog,
                ValidationLevel::Semantic,
            ],
            compaction,
        }
    }

    /// Validates with an explicit operation catalog and optional Host name profile.
    pub fn validate_semantic_with(
        &self,
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
    ) -> Report {
        self.validate_semantic_with_catalog_and_options(
            catalog,
            profile,
            &AuthoringValidationOptions::default(),
        )
    }

    /// Validates against a catalog, profile, and optional diagnostic suppression list.
    pub fn validate_semantic_with_catalog_and_options(
        &self,
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
        options: &AuthoringValidationOptions,
    ) -> Report {
        let mut diagnostics = self.diagnostics.clone();
        let mut compaction = None;
        match self.build_authoring() {
            Ok(document) => {
                let (semantic, summary) =
                    semantic_diagnostics(&document, catalog, profile, options);
                diagnostics.extend(semantic);
                compaction = summary;
            }
            Err(build) => diagnostics.extend(build),
        }
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            diagnostics,
            levels_run: vec![
                ValidationLevel::Structural,
                ValidationLevel::Catalog,
                ValidationLevel::Semantic,
            ],
            compaction,
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: validated document builds."
    )]
    /// Builds a workflow after structural validation succeeds.
    pub fn build(&self) -> Result<Workflow, Report> {
        let report = self.validate();
        if report.valid() {
            let workflow = self.build_authoring().expect("validated document builds");
            Ok(Workflow { workflow })
        } else {
            Err(report)
        }
    }

    pub(super) fn node_handle(&self, index: usize) -> NodeHandle {
        NodeHandle {
            builder: self.builder,
            index: index as u32,
            id: Arc::clone(&self.nodes[index].id),
        }
    }

    fn build_authoring(&self) -> Result<AuthoringWorkflow, Vec<Diagnostic>> {
        let mut diagnostics = Vec::new();
        let mut nodes = Vec::new();
        for (index, node) in self.nodes.iter().enumerate() {
            match node_to_authoring(node) {
                Ok(node) => nodes.push(node),
                Err(_) => diagnostics.push(Diagnostic::new(
                    "invalid_document",
                    format!("nodes[{index}].input"),
                )),
            }
        }
        if !diagnostics.is_empty() {
            return Err(diagnostics);
        }
        let mut defers = Vec::with_capacity(self.defers.len());
        for (index, defer) in self.defers.iter().enumerate() {
            match defer.clone().into_engine() {
                Ok(defer) => defers.push(defer),
                Err(error) => {
                    let mut diagnostic =
                        Diagnostic::new("invalid_document", format!("defers[{index}]"));
                    diagnostic.reference = Some(error.to_string());
                    diagnostics.push(diagnostic);
                }
            }
        }
        if !diagnostics.is_empty() {
            return Err(diagnostics);
        }
        Ok(AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.to_string(),
            workflow: WorkflowMetadata {
                id: self.id.clone(),
                entry: self
                    .entry
                    .iter()
                    .map(|handle| handle.id.to_string())
                    .collect(),
                name: self.name.clone(),
                input_schema: self.input_schema.clone(),
                output_schema: self.output_schema.clone(),
                sensitive_data: self.sensitive_data.clone(),
                completion_policy: self.completion_policy,
                response_node: self.response_node.clone(),
                output_mode: self.output_mode.clone(),
                metrics_policy: self.metrics_policy.clone(),
                policies: self.policies.clone(),
                runtime_profile: self.runtime_profile.clone(),
                placement: self.placement.clone(),
                guardrails: None,
                null_comparison_mode: None,
                decision_contract: None,
                queue: self.queue.clone(),
                decision_budget_ms: self.decision_budget_ms,
                timeout_ms: self.timeout_ms,
                on_budget_exhausted: self.on_budget_exhausted.clone(),
                trace: self.trace.clone(),
                invocation_triggers: Vec::new(),
                max_fan_out: self.max_fan_out,
            },
            event_catalog: (!self.event_catalog.events.is_empty())
                .then(|| self.event_catalog.clone()),
            consts: if self.consts.is_empty() {
                None
            } else {
                Some(self.consts.clone())
            },
            lets: self.lets.clone(),
            includes: self.includes.clone(),
            fragments: Default::default(),
            defers,
            handlers: Vec::new(),
            tools: self.tools.clone(),
            functions: self.functions.clone(),
            retry_profiles: Default::default(),
            edges: self.edges.clone(),
            edges_exhaustive: None,
            nodes,
        })
    }
}

fn structural_validate(document: &AuthoringWorkflow) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, node) in document.nodes.iter().enumerate() {
        if !seen.insert(node.id.as_str()) {
            diagnostics.push(
                Diagnostic::new("duplicate_node_id", format!("nodes[{index}].id"))
                    .with_subject(&node.id),
            );
        }
    }
    if document.workflow.entry.is_empty() {
        diagnostics.push(Diagnostic::new("missing_entry", "workflow.entry"));
    }
    let declared: BTreeSet<&str> = document.nodes.iter().map(|node| node.id.as_str()).collect();
    for (index, node) in document.nodes.iter().enumerate() {
        let steps = node.body_step_ids();
        let mut visible = declared.clone();
        visible.extend(steps.iter().map(String::as_str));
        collect_unresolved(
            &node.input,
            &format!("nodes[{index}].input"),
            &visible,
            &mut diagnostics,
        );
    }
    if let Some(max_fan_out) = document.workflow.max_fan_out
        && (max_fan_out == 0 || max_fan_out > DEFAULT_MAX_DEFER_FAN_OUT)
    {
        let mut diagnostic = Diagnostic::new("invalid_document", "workflow.maxFanOut");
        diagnostic.reference = Some(format!(
            "maxFanOut must be between 1 and {}",
            DEFAULT_MAX_DEFER_FAN_OUT
        ));
        diagnostics.push(diagnostic);
    }
    let max_fan_out = document
        .workflow
        .max_fan_out
        .unwrap_or(DEFAULT_MAX_DEFER_FAN_OUT);
    if document.defers.len() > max_fan_out as usize {
        diagnostics.push(Diagnostic::new("invalid_document", "defers"));
    }
    let mut defer_ids = BTreeSet::new();
    for (index, defer) in document.defers.iter().enumerate() {
        if let Err(error) = defer.validate() {
            let mut diagnostic = Diagnostic::new("invalid_document", format!("defers[{index}]"));
            diagnostic.reference = Some(error.to_string());
            diagnostics.push(diagnostic);
        }
        if !defer_ids.insert(&defer.id) {
            diagnostics.push(Diagnostic::new(
                "invalid_document",
                format!("defers[{index}].id"),
            ));
        }
    }
    diagnostics
}

fn collect_unresolved(
    value: &Value,
    path: &str,
    declared: &BTreeSet<&str>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    match value {
        Value::String(reference) => {
            if let Some(node) = reference_node(reference)
                && !declared.contains(node.as_str())
            {
                diagnostics.push(Diagnostic::new("unresolved_reference", path).with_subject(node));
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_unresolved(item, &format!("{path}[{index}]"), declared, diagnostics);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                collect_unresolved(item, &format!("{path}.{key}"), declared, diagnostics);
            }
        }
        _ => {}
    }
}

fn reference_node(reference: &str) -> Option<String> {
    let parsed = AtReference::parse(reference).ok()?;
    match parsed.kind {
        ReferenceKind::NodeOutput
        | ReferenceKind::NodeError
        | ReferenceKind::NodeStatus
        | ReferenceKind::NodeCache => parsed.node.map(ToString::to_string),
        _ => None,
    }
}

fn semantic_validate(document: &AuthoringWorkflow, catalog: &OperationCatalog) -> Vec<Diagnostic> {
    semantic_validate_mode(document, catalog, false)
}

fn semantic_validate_full(
    document: &AuthoringWorkflow,
    catalog: &OperationCatalog,
) -> Vec<Diagnostic> {
    semantic_validate_mode(document, catalog, true)
}

fn semantic_validate_mode(
    document: &AuthoringWorkflow,
    catalog: &OperationCatalog,
    full_input_validation: bool,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    if catalog.digest != catalog.recompute_digest() {
        let mut diagnostic = Diagnostic::new("catalog_digest_mismatch", "catalog.digest");
        diagnostic.expected = Some(catalog.recompute_digest());
        diagnostic.actual = Some(catalog.digest.clone());
        diagnostics.push(diagnostic);
    }
    for (index, node) in document.nodes.iter().enumerate() {
        let Some(entry) = catalog.find(&node.operation) else {
            let mut diagnostic =
                Diagnostic::new("unknown_operation", format!("nodes[{index}].operation"));
            diagnostic.subject = Some(node.operation.clone());
            diagnostic.expected = Some("operation in catalog".into());
            diagnostic.suggestions = semantic::operation_suggestions(&node.operation, catalog);
            diagnostic.docs = Some("features/07#validation-and-compilation".into());
            diagnostics.push(diagnostic);
            continue;
        };
        if !full_input_validation && input_mismatch(&node.input, &entry.input_schema) {
            let mut diagnostic =
                Diagnostic::new("operation_input_mismatch", format!("nodes[{index}].input"));
            diagnostic.subject = Some(node.operation.clone());
            diagnostics.push(diagnostic);
        }
        if entry.effect_class(&node.input) == Some(EffectClass::AtLeastOnce) {
            let max_attempts = node
                .retries
                .as_ref()
                .map(|policy| policy.max_attempts)
                .or_else(|| {
                    let retry = node.retry.as_ref()?;
                    let profile = document.retry_profiles.get(&retry.profile)?;
                    Some(
                        retry
                            .overrides
                            .as_ref()
                            .and_then(|overrides| overrides.max_attempts)
                            .unwrap_or(profile.max_attempts),
                    )
                });
            if max_attempts.is_some_and(|attempts| attempts > 1)
                && !node.acknowledge_duplicate_effects
            {
                diagnostics.push(
                    Diagnostic::new("effect_retry_unsafe", format!("nodes[{index}].retries"))
                        .with_severity(DiagnosticSeverity::Error),
                );
            } else if node.retries.is_none() && node.retry.is_none() {
                diagnostics.push(
                    Diagnostic::new(
                        "effect_redelivery_possible",
                        format!("nodes[{index}].retries"),
                    )
                    .with_severity(DiagnosticSeverity::Warning),
                );
            }
        }
    }
    diagnostics
}

fn input_mismatch(input: &Value, schema: &Value) -> bool {
    let Value::Object(schema) = schema else {
        return false;
    };
    if schema.get("type").and_then(Value::as_str) != Some("object") {
        return false;
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    let additional = schema.get("additionalProperties");
    match input {
        Value::Object(input) => match (properties, additional) {
            (Some(properties), Some(Value::Bool(false))) => {
                input.keys().any(|key| !properties.contains_key(key))
            }
            _ => false,
        },
        _ => properties.is_some() || additional.is_some(),
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Validated workflow document with canonical JSON/YAML and digest helpers.
pub struct Workflow {
    workflow: AuthoringWorkflow,
}

/// Decodes a JSON or strict YAML authoring value into JSON bytes.
pub fn decode_authoring_bytes(bytes: &[u8]) -> Result<Vec<u8>, Report> {
    if serde_json::from_slice::<Value>(bytes).is_ok() {
        return Ok(bytes.to_vec());
    }
    let _text = StrFromUtf8(bytes).map_err(|error| Report {
        structural_only: true,
        compaction: None,
        levels_run: vec![ValidationLevel::Structural],
        diagnostics: vec![Diagnostic {
            code: "invalid_document".into(),
            path: "$".into(),
            subject: None,
            expected: None,
            actual: None,
            reference: Some(error.to_string()),
            severity: None,
            origin: None,
            suggestions: Vec::new(),
            docs: None,
        }],
    })?;
    #[cfg(feature = "yaml")]
    if contains_yaml_alias(_text) {
        return Err(yaml_format_error(
            "YAML aliases and anchors are not supported",
        ));
    }
    #[cfg(feature = "yaml")]
    let value: StrictYamlValue = serde_norway::from_str(_text).map_err(|error| Report {
        structural_only: true,
        compaction: None,
        levels_run: vec![ValidationLevel::Structural],
        diagnostics: vec![Diagnostic {
            code: "invalid_document".into(),
            path: "$".into(),
            subject: None,
            expected: None,
            actual: None,
            reference: Some(error.to_string()),
            severity: None,
            origin: None,
            suggestions: Vec::new(),
            docs: None,
        }],
    })?;
    #[cfg(feature = "yaml")]
    {
        serde_json::to_vec(&value.0).map_err(|error| Report {
            structural_only: true,
            compaction: None,
            levels_run: vec![ValidationLevel::Structural],
            diagnostics: vec![Diagnostic {
                code: "invalid_json".into(),
                path: "$".into(),
                subject: None,
                expected: None,
                actual: None,
                reference: Some(error.to_string()),
                severity: None,
                origin: None,
                suggestions: Vec::new(),
                docs: None,
            }],
        })
    }
    #[cfg(not(feature = "yaml"))]
    {
        Err(yaml_format_error(
            "YAML authoring requires the `yaml` feature",
        ))
    }
}

fn yaml_format_error(message: &str) -> Report {
    Report {
        structural_only: true,
        compaction: None,
        levels_run: vec![ValidationLevel::Structural],
        diagnostics: vec![Diagnostic {
            code: "invalid_document".into(),
            path: "$".into(),
            subject: None,
            expected: None,
            actual: None,
            reference: Some(message.into()),
            severity: None,
            origin: None,
            suggestions: Vec::new(),
            docs: None,
        }],
    }
}

/// Converts YAML directly into JSON values while rejecting structures that
/// cannot be represented without ambiguity in the shared authoring model.
#[cfg(feature = "yaml")]
struct StrictYamlValue(Value);

#[cfg(feature = "yaml")]
impl<'de> serde::Deserialize<'de> for StrictYamlValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(StrictYamlVisitor)
    }
}

#[cfg(feature = "yaml")]
struct StrictYamlVisitor;

#[cfg(feature = "yaml")]
impl<'de> DeVisitor<'de> for StrictYamlVisitor {
    type Value = StrictYamlValue;

    fn expecting(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter.write_str("a JSON-compatible YAML value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::Bool(value)))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::Number(value.into())))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::Number(value.into())))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        serde_json::Number::from_f64(value)
            .map(|number| StrictYamlValue(Value::Number(number)))
            .ok_or_else(|| E::custom("non-finite YAML numbers are not supported"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::String(value.into())))
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::String(value)))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::Null))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(StrictYamlValue(Value::Null))
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: DeSeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element::<StrictYamlValue>()? {
            values.push(value.0);
        }
        Ok(StrictYamlValue(Value::Array(values)))
    }

    fn visit_map<A>(self, mut mapping: A) -> Result<Self::Value, A::Error>
    where
        A: DeMapAccess<'de>,
    {
        let mut values = serde_json::Map::new();
        while let Some(key) = mapping.next_key::<Value>()? {
            let Value::String(key) = key else {
                return Err(DeError::custom("YAML mapping keys must be strings"));
            };
            if key == "<<" {
                return Err(DeError::custom("YAML merge keys are not supported"));
            }
            if values.contains_key(&key) {
                return Err(DeError::custom(
                    "duplicate YAML mapping keys are not supported",
                ));
            }
            let value = mapping.next_value::<StrictYamlValue>()?;
            values.insert(key, value.0);
        }
        Ok(StrictYamlValue(Value::Object(values)))
    }

    fn visit_enum<A>(self, _data: A) -> Result<Self::Value, A::Error>
    where
        A: DeEnumAccess<'de>,
    {
        Err(DeError::custom("YAML tags are not supported"))
    }
}

/// Finds YAML anchor/alias tokens outside quoted strings and comments before
/// deserialization can expand them into ordinary mappings or sequences.
#[cfg(feature = "yaml")]
fn contains_yaml_alias(source: &str) -> bool {
    let mut quote = None;
    let mut escaped = false;
    let mut previous = b'\n';
    let mut previous_significant = b'\n';
    let bytes = source.as_bytes();
    let mut index = 0;
    let mut block_scalar: Option<(usize, Option<usize>)> = None;

    while index < bytes.len() {
        let line_start = index;
        let line_end = bytes[index..]
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(bytes.len(), |offset| index + offset);
        let line = &source[line_start..line_end];

        if let Some((header_indent, content_indent)) = block_scalar {
            let indent = line.bytes().take_while(|byte| *byte == b' ').count();
            if line.trim().is_empty() {
                index = if line_end < bytes.len() {
                    line_end + 1
                } else {
                    line_end
                };
                previous = b'\n';
                previous_significant = b'\n';
                continue;
            }
            let content_indent =
                content_indent.or_else(|| (indent > header_indent).then_some(indent));
            if content_indent.is_some_and(|content_indent| indent >= content_indent) {
                block_scalar = Some((header_indent, content_indent));
                index = if line_end < bytes.len() {
                    line_end + 1
                } else {
                    line_end
                };
                previous = b'\n';
                previous_significant = b'\n';
                continue;
            } else {
                block_scalar = None;
            }
        }

        for cursor in line_start..line_end {
            let byte = bytes[cursor];
            if let Some(active_quote) = quote {
                if active_quote == b'"' && byte == b'\\' && !escaped {
                    escaped = true;
                } else if byte == active_quote && !escaped {
                    if active_quote == b'\'' && bytes.get(cursor + 1) == Some(&b'\'') {
                        continue;
                    }
                    quote = None;
                } else {
                    escaped = false;
                }
                previous = byte;
                previous_significant = byte;
                continue;
            }

            if byte == b'#' && (previous.is_ascii_whitespace() || previous == b'\n') {
                break;
            }
            if matches!(byte, b'\'' | b'"') {
                quote = Some(byte);
            } else if matches!(byte, b'&' | b'*')
                && matches!(
                    previous_significant,
                    b'\n' | b'[' | b'{' | b',' | b':' | b'?' | b'-'
                )
                && bytes.get(cursor + 1).is_some_and(|next| {
                    !next.is_ascii_whitespace() && !matches!(next, b',' | b']' | b'}')
                })
            {
                return true;
            }
            if !byte.is_ascii_whitespace() {
                previous_significant = byte;
            }
            previous = byte;
        }

        if quote.is_none()
            && let Some((header_indent, explicit_indent)) = yaml_block_scalar_header(line)
        {
            block_scalar = Some((
                header_indent,
                explicit_indent.map(|indent| header_indent + indent),
            ));
        }
        if line_end < bytes.len() {
            index = line_end + 1;
            previous = b'\n';
            previous_significant = b'\n';
        } else {
            break;
        }
    }

    false
}

#[cfg(feature = "yaml")]
fn yaml_block_scalar_header(line: &str) -> Option<(usize, Option<usize>)> {
    let line_indent = line.bytes().take_while(|byte| *byte == b' ').count();
    let bytes = line.as_bytes();
    let mut quote = None;
    let mut escaped = false;
    let mut previous = b'\n';
    let mut content_end = bytes.len();

    for (index, byte) in bytes.iter().copied().enumerate() {
        if let Some(active_quote) = quote {
            if active_quote == b'"' && byte == b'\\' && !escaped {
                escaped = true;
            } else if byte == active_quote && !escaped {
                if active_quote == b'\'' && bytes.get(index + 1) == Some(&b'\'') {
                    continue;
                }
                quote = None;
            } else {
                escaped = false;
            }
            previous = byte;
            continue;
        }
        if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b'#' && (previous.is_ascii_whitespace() || previous == b'\n') {
            content_end = index;
            break;
        }
        previous = byte;
    }

    let content = line[..content_end].trim_end();
    let (indicator_index, indicator) = content
        .char_indices()
        .rev()
        .find(|(_, character)| matches!(character, '|' | '>'))?;
    let suffix = &content[indicator_index + indicator.len_utf8()..];
    if suffix.len() > 2
        || !suffix
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'+' | b'-'))
        || suffix.bytes().filter(u8::is_ascii_digit).count() > 1
        || suffix
            .bytes()
            .filter(|byte| matches!(byte, b'+' | b'-'))
            .count()
            > 1
    {
        return None;
    }
    let prefix = content[..indicator_index].trim_end();
    if !(prefix.is_empty()
        || prefix.ends_with(':')
        || prefix.ends_with('-')
        || prefix.ends_with('?'))
    {
        return None;
    }
    let header_indent =
        yaml_block_scalar_parent_indent(&line[line_indent..indicator_index], line_indent);
    let explicit_indent = suffix
        .bytes()
        .find(u8::is_ascii_digit)
        .map(|digit| usize::from(digit - b'0'));
    Some((header_indent, explicit_indent))
}

#[cfg(feature = "yaml")]
fn yaml_block_scalar_parent_indent(prefix: &str, line_indent: usize) -> usize {
    let Some(compact_mapping) = prefix.strip_prefix("- ") else {
        return line_indent;
    };

    let bytes = compact_mapping.as_bytes();
    let mut quote = None;
    let mut escaped = false;
    let mut previous_mapping_separator = None;
    let mut last_mapping_separator = None;

    for (index, byte) in bytes.iter().copied().enumerate() {
        if let Some(active_quote) = quote {
            if active_quote == b'"' && byte == b'\\' && !escaped {
                escaped = true;
            } else if byte == active_quote && !escaped {
                if active_quote == b'\'' && bytes.get(index + 1) == Some(&b'\'') {
                    continue;
                }
                quote = None;
            } else {
                escaped = false;
            }
            continue;
        }

        if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b':' && bytes.get(index + 1).is_none_or(u8::is_ascii_whitespace) {
            previous_mapping_separator = last_mapping_separator;
            last_mapping_separator = Some(index);
        }
    }

    if last_mapping_separator.is_none() {
        return line_indent;
    }
    let Some(parent_separator) = previous_mapping_separator else {
        return line_indent + 2;
    };
    let key_start = parent_separator + 1;
    line_indent
        + 2
        + key_start
        + bytes[key_start..]
            .iter()
            .take_while(|byte| byte.is_ascii_whitespace())
            .count()
}

fn generated_contract_is_consistent() -> bool {
    authoring_semantic::API_VERSION == AUTHORING_API_VERSION
        && !authoring_semantic::CATALOG_VERSION.is_empty()
        && authoring_semantic::AUTHORING_SCHEMA_DIGEST.starts_with("sha256:")
        && !authoring_semantic::CANONICALIZATION.is_empty()
        && !authoring_semantic::DOCUMENT_KEYS.is_empty()
        && !authoring_semantic::WORKFLOW_KEYS.is_empty()
        && !authoring_semantic::NODE_KEYS.is_empty()
        && !authoring_semantic::OPERATION_KINDS.is_empty()
        && !authoring_semantic::EXPRESSION_OPERATORS.is_empty()
        && !authoring_semantic::REFERENCE_PREFIXES.is_empty()
        && !authoring_semantic::OPERATIONS_JSON.is_empty()
}

impl Workflow {
    /// Starts a workflow builder with the supplied workflow ID.
    pub fn create(id: &str) -> WorkflowBuilder {
        WorkflowBuilder::new(id)
    }

    /// Parses a workflow document, automatically detecting JSON or YAML.
    pub fn parse(bytes: &[u8]) -> Result<Self, Report> {
        Self::parse_document(bytes)
    }

    /// Validates raw JSON or YAML bytes at all offline levels with the embedded catalog.
    pub fn validate_semantic_bytes(bytes: &[u8], profile: Option<&AuthoringProfile>) -> Report {
        Self::validate_semantic_bytes_with_options(
            bytes,
            profile,
            &AuthoringValidationOptions::default(),
        )
    }

    /// Validates raw JSON or YAML bytes while suppressing selected warning codes.
    pub fn validate_semantic_bytes_with_options(
        bytes: &[u8],
        profile: Option<&AuthoringProfile>,
        options: &AuthoringValidationOptions,
    ) -> Report {
        let Some(catalog) = generated_operation_catalog() else {
            return catalog_load_report();
        };
        Self::validate_semantic_bytes_with_catalog_and_options(bytes, catalog, profile, options)
    }

    /// Validates raw JSON or YAML bytes at all offline levels with a supplied catalog.
    pub fn validate_semantic_bytes_with(
        bytes: &[u8],
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
    ) -> Report {
        Self::validate_semantic_bytes_with_catalog_and_options(
            bytes,
            catalog,
            profile,
            &AuthoringValidationOptions::default(),
        )
    }

    /// Validates raw JSON or YAML bytes against a supplied catalog with warning suppression.
    pub fn validate_semantic_bytes_with_catalog_and_options(
        bytes: &[u8],
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
        options: &AuthoringValidationOptions,
    ) -> Report {
        let workflow = match Self::parse_authoring_document(bytes) {
            Ok(workflow) => workflow,
            Err(report) => return report,
        };
        let (mut diagnostics, compaction) =
            semantic_diagnostics(&workflow, catalog, profile, options);
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            diagnostics,
            levels_run: vec![
                ValidationLevel::Structural,
                ValidationLevel::Catalog,
                ValidationLevel::Semantic,
            ],
            compaction,
        }
    }

    /// Parses a JSON workflow document.
    pub fn from_json(source: &str) -> Result<Self, Report> {
        if let Err(error) = from_str::<Value>(source) {
            return Err(Report {
                structural_only: true,
                compaction: None,
                levels_run: vec![ValidationLevel::Structural],
                diagnostics: vec![Diagnostic {
                    code: "invalid_document".into(),
                    path: "$".into(),
                    subject: None,
                    expected: None,
                    actual: None,
                    reference: Some(error.to_string()),
                    severity: None,
                    origin: None,
                    suggestions: Vec::new(),
                    docs: None,
                }],
            });
        }
        Self::parse_document(source.as_bytes())
    }

    /// Parses a YAML workflow document.
    #[cfg(feature = "yaml")]
    #[cfg_attr(docsrs, doc(cfg(feature = "yaml")))]
    pub fn from_yaml(source: &str) -> Result<Self, Report> {
        Self::parse_document(source.as_bytes())
    }

    fn parse_document(bytes: &[u8]) -> Result<Self, Report> {
        let workflow = Self::parse_workflow(bytes)?;
        let mut diagnostics = structural_validate(&workflow);
        sort_and_dedup(&mut diagnostics);
        if diagnostics.is_empty() {
            Ok(Self { workflow })
        } else {
            Err(Report {
                structural_only: true,
                compaction: None,
                diagnostics,
                levels_run: vec![ValidationLevel::Structural],
            })
        }
    }

    fn parse_workflow(bytes: &[u8]) -> Result<AuthoringWorkflow, Report> {
        let workflow = Self::parse_authoring_document(bytes)?;
        let mut diagnostics = structural_validate(&workflow);
        sort_and_dedup(&mut diagnostics);
        if diagnostics.is_empty() {
            Ok(workflow)
        } else {
            Err(Report {
                structural_only: true,
                compaction: None,
                diagnostics,
                levels_run: vec![ValidationLevel::Structural],
            })
        }
    }

    fn parse_authoring_document(bytes: &[u8]) -> Result<AuthoringWorkflow, Report> {
        if !generated_contract_is_consistent() {
            return Err(Report {
                structural_only: true,
                compaction: None,
                diagnostics: vec![Diagnostic::new("invalid_document", "$")],
                levels_run: vec![ValidationLevel::Structural],
            });
        }
        let bytes = decode_authoring_bytes(bytes)?;
        let source: Value = serde_json::from_slice(&bytes).map_err(|_| Report {
            structural_only: true,
            compaction: None,
            diagnostics: vec![Diagnostic::new("invalid_document", "$")],
            levels_run: vec![ValidationLevel::Structural],
        })?;
        let outcome_diagnostics = invalid_edge_outcomes(&source);
        if !outcome_diagnostics.is_empty() {
            return Err(Report {
                structural_only: true,
                compaction: None,
                diagnostics: outcome_diagnostics,
                levels_run: vec![ValidationLevel::Structural],
            });
        }
        AuthoringWorkflow::parse(&bytes, ResourceLimits::default()).map_err(|diagnostics| Report {
            structural_only: true,
            compaction: None,
            diagnostics: diagnostics.into_iter().map(Diagnostic::from).collect(),
            levels_run: vec![ValidationLevel::Structural],
        })
    }

    /// Returns the canonical serialized bytes of the workflow document.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        self.workflow.canonical_bytes()
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: document is serializable."
    )]
    /// Returns the workflow document as a JSON value.
    pub fn json(&self) -> Value {
        serde_json::to_value(&self.workflow).expect("document is serializable")
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: document is serializable as YAML."
    )]
    #[cfg(feature = "yaml")]
    #[cfg_attr(docsrs, doc(cfg(feature = "yaml")))]
    /// Serializes the workflow document as YAML.
    pub fn yaml(&self) -> String {
        serde_norway::to_string(&self.json()).expect("document is serializable as YAML")
    }

    /// Returns the domain-separated digest of the canonical workflow bytes.
    pub fn digest(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(b"flektor.authoring.v1\0");
        digest.update(self.canonical_bytes());
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    /// Borrows the validated authoring workflow representation.
    pub fn workflow(&self) -> &AuthoringWorkflow {
        &self.workflow
    }

    /// Validates the structure of this workflow document.
    pub fn validate(&self) -> Report {
        let mut diagnostics = structural_validate(&self.workflow);
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: true,
            compaction: None,
            diagnostics,
            levels_run: vec![ValidationLevel::Structural],
        }
    }

    /// Validates structure and the embedded operation catalog without compiling expressions.
    pub fn validate_catalog(&self) -> Report {
        let Some(catalog) = generated_operation_catalog() else {
            return catalog_load_report();
        };
        self.validate_with(catalog)
    }

    /// Validates the workflow structure and semantics against an operation catalog.
    pub fn validate_with(&self, catalog: &OperationCatalog) -> Report {
        let mut diagnostics = structural_validate(&self.workflow);
        diagnostics.extend(semantic_validate(&self.workflow, catalog));
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            compaction: None,
            diagnostics,
            levels_run: vec![ValidationLevel::Structural, ValidationLevel::Catalog],
        }
    }

    /// Runs the full offline semantic validation on this workflow.
    pub fn validate_semantic(&self) -> Report {
        self.validate_semantic_with_options(&AuthoringValidationOptions::default())
    }

    /// Runs offline semantic validation with optional diagnostic code suppression.
    pub fn validate_semantic_with_options(&self, options: &AuthoringValidationOptions) -> Report {
        self.validate_semantic_with_profile_and_options(None, options)
    }

    /// Runs full offline semantic validation with an optional Host name profile.
    pub fn validate_semantic_with_profile(&self, profile: Option<&AuthoringProfile>) -> Report {
        self.validate_semantic_with_profile_and_options(
            profile,
            &AuthoringValidationOptions::default(),
        )
    }

    /// Runs offline semantic validation with a profile and optional warning suppression.
    pub fn validate_semantic_with_profile_and_options(
        &self,
        profile: Option<&AuthoringProfile>,
        options: &AuthoringValidationOptions,
    ) -> Report {
        let Some(catalog) = generated_operation_catalog() else {
            return catalog_load_report();
        };
        self.validate_semantic_with_catalog_and_options(catalog, profile, options)
    }

    /// Runs full offline semantic validation against a supplied operation catalog.
    pub fn validate_semantic_with(
        &self,
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
    ) -> Report {
        self.validate_semantic_with_catalog_and_options(
            catalog,
            profile,
            &AuthoringValidationOptions::default(),
        )
    }

    /// Runs semantic validation with an explicit catalog and warning suppression.
    pub fn validate_semantic_with_catalog_and_options(
        &self,
        catalog: &OperationCatalog,
        profile: Option<&AuthoringProfile>,
        options: &AuthoringValidationOptions,
    ) -> Report {
        let (mut diagnostics, compaction) =
            semantic_diagnostics(&self.workflow, catalog, profile, options);
        sort_and_dedup(&mut diagnostics);
        bound_codes(&mut diagnostics);
        Report {
            structural_only: false,
            diagnostics,
            levels_run: vec![
                ValidationLevel::Structural,
                ValidationLevel::Catalog,
                ValidationLevel::Semantic,
            ],
            compaction,
        }
    }
}

fn semantic_diagnostics(
    document: &AuthoringWorkflow,
    catalog: &OperationCatalog,
    profile: Option<&AuthoringProfile>,
    options: &AuthoringValidationOptions,
) -> (Vec<Diagnostic>, Option<CompactionSummary>) {
    let mut diagnostics = structural_validate(document)
        .into_iter()
        .filter(|diagnostic| diagnostic.code != "unresolved_reference")
        .collect::<Vec<_>>();
    diagnostics.extend(semantic_validate_full(document, catalog));
    diagnostics.extend(semantic::validate(document, catalog, profile));
    if (document.workflow.metrics_policy.is_some()
        || document.nodes.iter().any(|node| node.metrics.is_some()))
        && let Ok(definition) = AuthoringConverter::convert(document)
    {
        for issue in WorkflowMetricPlan::resolve(&definition, &WorkflowMetricsBudgets::default()).issues {
            let mut diagnostic = Diagnostic::new(issue.code, issue.path);
            if let Some(count) = issue.count { diagnostic = diagnostic.with_actual(count.to_string()); }
            if let Some(limit) = issue.limit { diagnostic = diagnostic.with_expected(limit.to_string()); }
            diagnostics.push(diagnostic);
        }
    }
    diagnostics.extend(
        document
            .validate_guardrails_with_catalog(catalog)
            .into_iter()
            .map(Diagnostic::from),
    );
    let analysis = document.graph_compaction_analysis();
    let warnings = analysis
        .warnings
        .into_iter()
        .filter(|warning| !options.allow.iter().any(|code| code == warning.code))
        .collect::<Vec<_>>();
    let summary = if warnings.is_empty() {
        None
    } else {
        let foldable_nodes = warnings.iter().map(|warning| warning.folded_nodes).sum();
        let chains = warnings
            .iter()
            .filter(|warning| warning.code == "foldable_mapping_chain")
            .count();
        Some(CompactionSummary {
            foldable_nodes,
            chains,
            nodes_after_folding: document.nodes.len().saturating_sub(foldable_nodes),
        })
    };
    diagnostics.extend(warnings.into_iter().map(|warning| {
        Diagnostic::new(warning.code, warning.path)
            .with_subject(warning.subject)
            .with_expected(warning.suggestion.clone())
            .with_suggestions(vec![warning.suggestion])
            .with_docs("features/07#folding-transformations-and-conditions")
            .with_severity(DiagnosticSeverity::Warning)
    }));
    (diagnostics, summary)
}

fn generated_operation_catalog() -> Option<&'static OperationCatalog> {
    static CATALOG: OnceLock<Option<OperationCatalog>> = OnceLock::new();
    CATALOG
        .get_or_init(|| {
            let catalog: OperationCatalog = serde_json::from_str(include_str!(
                "../../resources/operation-catalog.json"
            ))
            .ok()?;
            (catalog.version == "1.0.0" && catalog.digest == catalog.recompute_digest())
                .then_some(catalog)
        })
        .as_ref()
}

fn catalog_load_report() -> Report {
    Report {
        structural_only: false,
        compaction: None,
        diagnostics: vec![
            Diagnostic::new("catalog_digest_mismatch", "catalog.digest")
                .with_expected("the embedded operation catalog has a valid digest")
                .with_docs("features/24#contract-owners")
                .with_severity(DiagnosticSeverity::Error),
        ],
        levels_run: vec![
            ValidationLevel::Structural,
            ValidationLevel::Catalog,
            ValidationLevel::Semantic,
        ],
    }
}

fn invalid_edge_outcomes(document: &Value) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    let Some(edges) = document.get("edges").and_then(Value::as_array) else {
        return diagnostics;
    };
    for (index, edge) in edges.iter().enumerate() {
        for (location, endpoint) in [
            ("on", Some(edge)),
            ("from.on", edge.get("from")),
            ("to.on", edge.get("to")),
        ] {
            let Some(outcome) = endpoint
                .and_then(|endpoint| endpoint.get(location.rsplit('.').next().unwrap_or("on")))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if semantic::VALID_EDGE_OUTCOMES.contains(&outcome) {
                continue;
            }
            diagnostics.push(
                Diagnostic::new("invalid_edge_outcome", format!("edges[{index}].{location}"))
                    .with_subject(outcome)
                    .with_expected("a supported edge outcome")
                    .with_suggestions(semantic::edge_outcome_suggestions(outcome))
                    .with_docs("features/07#validation-and-compilation")
                    .with_severity(DiagnosticSeverity::Error),
            );
        }
    }
    sort_and_dedup(&mut diagnostics);
    diagnostics
}

impl WorkflowBuilder {
    /// Adds a conditional edge between workflow nodes.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn edge(&mut self, from: Condition, to: NodeHandle) -> &mut Self {
        self.check_target(&to, self.edges.len());
        self.push_edge(&from, Endpoint::node(to.id.to_string()), None, None)
    }

    /// Adds an edge from a failed node, filtered by its error classification.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn edge_on_error(
        &mut self,
        from: NodeHandle,
        to: NodeHandle,
        error: EdgeErrorFilter,
    ) -> &mut Self {
        self.check_target(&to, self.edges.len());
        self.push_edge(
            &from.failed(),
            Endpoint::node(to.id.to_string()),
            None,
            Some(error),
        )
    }

    /// Adds an edge that waits for every target node to complete.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn edge_all(
        &mut self,
        from: Condition,
        targets: impl IntoIterator<Item = NodeHandle>,
    ) -> &mut Self {
        let targets = targets
            .into_iter()
            .map(|target| {
                self.check_target(&target, self.edges.len());
                Endpoint::node(target.id.to_string())
            })
            .collect();
        self.push_edge(&from, Endpoint::all(targets), None, None)
    }

    /// Adds an edge that proceeds when any target node completes.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn edge_any(
        &mut self,
        from: Condition,
        targets: impl IntoIterator<Item = NodeHandle>,
    ) -> &mut Self {
        let targets = targets
            .into_iter()
            .map(|target| {
                self.check_target(&target, self.edges.len());
                Endpoint::node(target.id.to_string())
            })
            .collect();
        self.push_edge(&from, Endpoint::any(targets), None, None)
    }

    /// Adds an edge that selects one target according to the supplied weights.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn edge_weighted(
        &mut self,
        from: Condition,
        targets: impl IntoIterator<Item = (NodeHandle, u64)>,
    ) -> &mut Self {
        let edge_index = self.edges.len();
        let targets = targets
            .into_iter()
            .map(|(target, weight)| {
                self.check_target(&target, edge_index);
                if weight == 0 {
                    self.diagnostics.push(Diagnostic::new(
                        "invalid_weight",
                        format!("edges[{edge_index}].to.any[].weight"),
                    ));
                }
                Endpoint::Reference(NodeRef {
                    node: target.id.to_string(),
                    on: None,
                    when: None,
                    weight: Some(weight),
                })
            })
            .collect();
        self.push_edge(
            &from,
            Endpoint::Any(AnyEndpoints {
                any: targets,
                select: Some(EdgeSelection::Weighted),
            }),
            None,
            None,
        )
    }

    fn push_edge(
        &mut self,
        from: &Condition,
        to: Endpoint,
        when: Option<serde_json::Map<String, Value>>,
        error: Option<EdgeErrorFilter>,
    ) -> &mut Self {
        let path = format!("edges[{}]", self.edges.len());
        if let Some(builder) = condition_builder(from)
            && builder != self.builder
        {
            self.diagnostics
                .push(Diagnostic::new("foreign_handle", format!("{path}.from")));
        }
        self.edges.push(Edge {
            from: condition_to_endpoint(from),
            to,
            on: None,
            when,
            error,
        });
        self
    }

    fn check_target(&mut self, target: &NodeHandle, edge_index: usize) {
        if target.builder != self.builder {
            self.diagnostics.push(
                Diagnostic::new("foreign_handle", format!("edges[{edge_index}].to"))
                    .with_subject(target.id.as_ref()),
            );
        }
    }
}
