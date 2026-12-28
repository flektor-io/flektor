use std::collections::HashMap;

use crate::contracts::ports::{
    Error, NodeOperator, NodeRuntime, WorkflowCallRequest, WorkflowCallResponse,
};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome, SuspendRequest};
use crate::domain::runtime::SecretMode;
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use crate::domain::workflow::WorkflowStatus;
use crate::expressions::{Env, ExprError, ExpressionResolver, FunctionResolver};
use crate::operators::config::WorkflowCallConfig;
use crate::operators::executors::ExecutorSupport;
use crate::operators::helpers::OperatorInput;
use async_trait::async_trait;
use serde_json::Value;

pub struct WorkflowCall {
    spec: NodeDefinition,
}

impl WorkflowCall {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("WORKFLOW_CALL", input),
        }
    }

    pub fn with_config(config: WorkflowCallConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let input = OperatorInput::config_map(config)?;
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for WorkflowCall {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "WORKFLOW_CALL")
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;

        let workflow = runtime
            .ports
            .workflow
            .as_ref()
            .ok_or_else(|| Error::Message("WORKFLOW_CALL port is required".into()))?;
        let resource =
            JsonOps::resource_name(&input.values).map_err(ExecutorSupport::core_err_to_node)?;

        let workflow_id = input
            .values
            .get("workflowId")
            .map(JsonOps::json_string)
            .unwrap_or_default()
            .trim()
            .to_string();
        if workflow_id.is_empty() {
            return Err(Error::Message(
                "WORKFLOW_CALL workflowId is required".into(),
            ));
        }
        let mapped_event = input
            .values
            .get("input")
            .and_then(Value::as_object)
            .and_then(|binding| binding.get("map"))
            .and_then(Value::as_object)
            .cloned();
        let variables = if input
            .values
            .get("bindVariables")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            mapped_event.clone().unwrap_or_default()
        } else {
            JsonMap::new()
        };
        let async_ =
            OperatorInput::bool_value(input.values.get("async").unwrap_or(&Value::Bool(false)));
        let detached =
            OperatorInput::bool_value(input.values.get("detached").unwrap_or(&Value::Bool(false)));
        if detached && !async_ {
            return Err(Error::Message(
                "WORKFLOW_CALL detached requires async".into(),
            ));
        }
        let version = match input.values.get("version") {
            Some(Value::String(version)) => version.trim().to_owned(),
            Some(_) => {
                return Err(Error::Message(
                    "WORKFLOW_CALL version expression must resolve to a string".into(),
                ));
            }
            None => String::new(),
        };
        let request = WorkflowCallRequest {
            parent: context
                .execution
                .execution_ref()
                .map_err(ExecutorSupport::core_err_to_node)?,
            workflow_id,
            version,
            version_tag: input
                .values
                .get("versionTag")
                .map(JsonOps::json_string)
                .filter(|value| !value.trim().is_empty())
                .map(|value| value.trim().to_string()),
            context: Self::with_trace_context(
                OperatorInput::map_value(input.values.get("context").unwrap_or(&Value::Null))
                    .unwrap_or_default(),
                context,
            ),
            event: mapped_event.unwrap_or_else(|| {
                OperatorInput::map_value(input.values.get("event").unwrap_or(&Value::Null))
                    .unwrap_or_default()
            }),
            variables,
            async_,
            detached,
            principal: context.execution.principal.clone(),
            baggage: context.execution.baggage.clone(),
            headers: context
                .execution
                .outgoing_headers(&context.execution.invocation_id),
        };

        let poll_interval = workflow.fallback_poll_interval();
        let call = workflow.call(context, resource.as_deref(), request);
        let response = call.await.map_err(workflow_call_error_to_node)?;
        if detached && !response.started {
            return Ok(Output {
                values: Self::project_node_values(response)?,
                variables: Default::default(),
                extension_state: Default::default(),
            }
            .into_outcome());
        }
        let status = response
            .workflow_status
            .parse::<WorkflowStatus>()
            .map_err(|error| Error::Message(format!("WORKFLOW_CALL response: {error}")))?;
        if !async_ && !status.is_terminal() {
            return Ok(RunOutcome::Suspend(SuspendRequest::WorkflowCallPoll {
                duration: poll_interval,
                child_execution: Some(response.execution),
            }));
        }
        let values = Self::project_node_values(response)?;
        Ok(Output {
            values,
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

fn workflow_call_error_to_node(error: CoreError) -> Error {
    match error {
        CoreError::Structured(error) if error.code == ErrorCode::WorkflowCircuitOpen.as_str() => {
            Error::Classified(Box::new(NodeFailure::new(
                ErrorCode::WorkflowCircuitOpen,
                error.message,
                FailureBehavior::Fail,
            )))
        }
        error => ExecutorSupport::core_err_to_node(error),
    }
}

impl WorkflowCall {
    fn project_node_values(response: WorkflowCallResponse) -> Result<JsonMap, Error> {
        let mut values = response.output;
        values.insert("workflowId".into(), Value::String(response.workflow_id));
        if response.started {
            values.insert(
                "executionId".into(),
                Value::String(response.execution.execution_id.to_string()),
            );
            values.insert(
                "runId".into(),
                Value::String(response.execution.run_id.to_string()),
            );
        }
        values.insert("started".into(), Value::Bool(response.started));
        if let Some(reason) = response.reason {
            values.insert("reason".into(), Value::String(reason));
        }
        values.insert("version".into(), Value::String(response.version));
        values.insert(
            "workflowStatus".into(),
            Value::String(response.workflow_status),
        );
        values.insert("variables".into(), Value::Object(response.variables));
        values.insert(
            "receiptOutcome".into(),
            serde_json::to_value(response.receipt_outcome).map_err(|error| {
                Error::Message(format!("invalid workflow call receipt: {error}"))
            })?,
        );
        Ok(values)
    }

    #[doc(hidden)]
    pub fn evaluate_output_map(
        values: JsonMap,
        output_map: &JsonMap,
        input: &ResolvedInput,
        context: &NodeContext,
        function_resolver: &dyn FunctionResolver,
    ) -> Result<JsonMap, ExprError> {
        let event = Value::Object(input.event().clone());
        let context_value = Value::Object(input.context().clone());
        let outputs = input
            .node_outputs()
            .iter()
            .map(|(name, value)| (name.clone(), Value::Object(value.clone())))
            .collect::<HashMap<_, _>>();
        let statuses = input
            .node_statuses()
            .iter()
            .map(|(name, status)| (name.clone(), status.to_string()))
            .collect::<HashMap<String, String>>();
        let variables = input.variables();
        let config = input.config();
        let current = Value::Object(values);
        let environment = Env {
            event: &event,
            context: &context_value,
            outputs: &outputs,
            errors: &input.snapshot.node_errors,
            statuses: &statuses,
            secrets: SecretMode::Deny,
            cache_generation: input.cache_generation,
            variables,
            config,
            consts: &input.snapshot.consts,
            execution: &context.execution,
            item: input.snapshot.item.as_ref(),
            item_bindings: &input.snapshot.item_bindings,
            accumulator: None,
            current_output: Some((input.node.id.as_str(), &current)),
            strict_null_comparisons: input.strict_null_comparisons,
            function_declarations: &input.expression_function_declarations,
            function_resolver,
        };
        let mapped =
            ExpressionResolver::resolve_owned(&Value::Object(output_map.clone()), &environment)?;
        mapped.as_object().cloned().ok_or_else(|| {
            ExprError::Message("WORKFLOW_CALL output.map must resolve to an object".into())
        })
    }

    #[cfg(test)]
    fn apply_output_map(
        values: JsonMap,
        output_map: &JsonMap,
        input: &ResolvedInput,
        context: &NodeContext,
    ) -> Result<JsonMap, Error> {
        Self::evaluate_output_map(
            values,
            output_map,
            input,
            context,
            Env::empty().function_resolver,
        )
        .map_err(|_error| {
            Error::Message(format!(
                "WORKFLOW_CALL output.map: {error}",
                error = "<redacted>"
            ))
        })
    }

    fn with_trace_context(mut child_context: JsonMap, context: &NodeContext) -> JsonMap {
        let trace = context
            .execution
            .trace_context()
            .child(&context.execution.invocation_id);
        for (name, value) in trace.headers() {
            child_context
                .entry(name.to_string())
                .or_insert(Value::String(value));
        }
        if !context.execution.baggage.is_empty() {
            child_context
                .entry("baggage")
                .or_insert(Value::String(context.execution.baggage.to_header()));
        }
        child_context
    }
}

#[cfg(test)]
mod trace_tests {
    use crate::contracts::ports::{
        Error, NodeOperator, NodeRuntime, RuntimePorts, WorkflowCallPort, WorkflowCallRequest,
        WorkflowCallResponse,
    };
    use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
    use crate::domain::error::{CoreError, ErrorCode, StructuredError};
    use crate::domain::node::{
        ExecutionSnapshot, NodeDefinition, Operation, ResolvedInput, RunOutcome, SuspendRequest,
    };
    use crate::domain::runtime::TraceParent;
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::ReceiptOutcome;
    use crate::operators::config::WorkflowCallConfig;
    use crate::operators::executors::workflow_call::{WorkflowCall, workflow_call_error_to_node};
    use serde_json::Value;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct SequencedWorkflowCall {
        calls: AtomicUsize,
        statuses: Vec<&'static str>,
    }

    #[async_trait::async_trait]
    impl WorkflowCallPort for SequencedWorkflowCall {
        async fn call(
            &self,
            _context: &NodeContext,
            _resource: Option<&str>,
            _request: WorkflowCallRequest,
        ) -> Result<WorkflowCallResponse, CoreError> {
            let index = self.calls.fetch_add(1, Ordering::SeqCst);
            let status = self.statuses[index.min(self.statuses.len() - 1)];
            Ok(WorkflowCallResponse {
                workflow_id: "child".into(),
                execution: ExecutionRef::new("exec-child", "run-0").expect("execution"),
                version: "1.0.0".into(),
                workflow_status: status.into(),
                output: JsonMap::from_iter([("saved".into(), Value::Bool(true))]),
                variables: JsonMap::new(),
                receipt_outcome: ReceiptOutcome::Deduplicated,
                started: true,
                reason: None,
            })
        }
    }

    fn workflow_call_input(async_: bool) -> (WorkflowCall, ResolvedInput) {
        let config = WorkflowCallConfig {
            workflow_id: "child".into(),
            version: Some("1.0.0".into()),
            async_,
            ..Default::default()
        };
        let operator = WorkflowCall::with_config(config.clone()).expect("operator");
        let values = serde_json::to_value(config)
            .expect("encode config")
            .as_object()
            .expect("config object")
            .clone();
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition {
                id: "call-child".into(),
                operation: Operation::WorkflowCall,
                ..NodeDefinition::default()
            }),
            values,
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };
        (operator, input)
    }

    fn runtime(statuses: Vec<&'static str>) -> (NodeRuntime, Arc<SequencedWorkflowCall>) {
        let workflow = Arc::new(SequencedWorkflowCall {
            calls: AtomicUsize::new(0),
            statuses,
        });
        let runtime = NodeRuntime::with_ports(RuntimePorts {
            workflow: Some(workflow.clone()),
            ..RuntimePorts::default()
        });
        (runtime, workflow)
    }

    fn context() -> NodeContext {
        let mut ctx = NodeContext::new();
        ctx.execution = ExecutionContext {
            execution: ExecutionRef::new("exec-parent", "run-0").unwrap(),
            invocation_id: "inv-1".into(),
            ..ExecutionContext::default()
        };
        ctx
    }

    #[test]
    fn the_child_inherits_the_trace_with_its_own_span() {
        // Arrange
        let parent = context();
        let child = WorkflowCall::with_trace_context(JsonMap::new(), &parent);

        let header = child["traceparent"].as_str().expect("traceparent");
        let propagated = TraceParent::parse(header).expect("valid header");
        // Act
        let own = parent.execution.trace_context();
        // Assert
        assert_eq!(propagated.trace_id(), own.traceparent.trace_id());
        assert_ne!(propagated.span_id(), own.traceparent.span_id());
    }

    #[test]
    fn a_context_that_already_carries_a_trace_is_not_overwritten() {
        // Arrange
        let declared = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let mut given = JsonMap::new();
        given.insert("traceparent".into(), Value::String(declared.into()));

        // Act
        let child = WorkflowCall::with_trace_context(given, &context());
        // Assert
        assert_eq!(child["traceparent"], Value::String(declared.into()));
    }

    #[test]
    fn workflow_call_with_config_builds_a_valid_operator_spec() {
        // Arrange
        let config = WorkflowCallConfig {
            workflow_id: "child".into(),
            version_tag: Some("production".into()),
            async_: true,
            ..Default::default()
        };

        // Act
        let operator = WorkflowCall::with_config(config).expect("WORKFLOW_CALL operator");

        // Assert
        assert!(operator.validate().is_ok());
        assert_eq!(operator.spec().input["versionTag"], "production");
        assert_eq!(operator.spec().execution_kind(), "WORKFLOW_CALL");
    }

    #[tokio::test]
    async fn synchronous_workflow_call_suspends_until_child_is_terminal_and_replays() {
        // Arrange
        let (operator, input) = workflow_call_input(false);
        let (runtime, workflow) = runtime(vec!["running", "succeeded"]);
        let context = context();

        // Act
        let first = operator
            .run(&context, input.clone(), &runtime)
            .await
            .expect("first call outcome");
        let second = operator
            .run(&context, input, &runtime)
            .await
            .expect("replayed call outcome");

        // Assert
        assert!(matches!(
            first,
            RunOutcome::Suspend(SuspendRequest::WorkflowCallPoll {
                duration,
                child_execution: Some(child),
            }) if duration == Duration::from_millis(250)
                && child.execution_id.as_str() == "exec-child"
        ));
        assert_eq!(
            second.as_complete().expect("terminal child").values["saved"],
            true
        );
        assert_eq!(workflow.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn asynchronous_workflow_call_returns_while_child_is_running() {
        // Arrange
        let (operator, input) = workflow_call_input(true);
        let (runtime, workflow) = runtime(vec!["running"]);

        // Act
        let outcome = operator
            .run(&context(), input, &runtime)
            .await
            .expect("asynchronous call outcome");

        // Assert
        assert_eq!(
            outcome.as_complete().expect("completed call node").values["workflowStatus"],
            "running"
        );
        assert_eq!(workflow.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn workflow_circuit_open_child_errors_keep_the_stable_node_failure_code() {
        let error = CoreError::Structured(Box::new(StructuredError::new(
            "FLEKTOR.WORKFLOW.CIRCUIT_OPEN",
            "workflow version circuit breaker is open",
        )));

        let node_error = workflow_call_error_to_node(error);

        assert!(matches!(
            node_error,
            Error::Classified(failure)
                if failure.code == ErrorCode::WorkflowCircuitOpen
        ));
    }

    #[test]
    fn projected_node_values_flatten_child_payload_under_reserved_metadata() {
        use crate::contracts::ports::WorkflowCallResponse;
        use crate::domain::context::ExecutionRef;
        use crate::domain::workflow::ReceiptOutcome;

        // Arrange
        let mut child = JsonMap::new();
        child.insert("terminal".into(), Value::Bool(true));
        child.insert("statusCode".into(), Value::from(200));
        child.insert("workflowId".into(), Value::String("from-child".into()));
        child.insert("executionId".into(), Value::String("from-child".into()));

        let response = WorkflowCallResponse {
            workflow_id: "child-wf".into(),
            execution: ExecutionRef::new("exec-1", "run-1").unwrap(),
            version: "1.0.0".into(),
            workflow_status: "succeeded".into(),
            output: child,
            variables: JsonMap::from_iter([("k".into(), Value::from(1))]),
            receipt_outcome: ReceiptOutcome::Created,
            started: true,
            reason: None,
        };

        // Act
        let values = WorkflowCall::project_node_values(response).expect("project");

        // Assert
        assert_eq!(values["terminal"], Value::Bool(true));
        assert_eq!(values["statusCode"], Value::from(200));
        assert_eq!(values["workflowId"], Value::String("child-wf".into()));
        assert_eq!(values["executionId"], Value::String("exec-1".into()));
        assert_eq!(values["runId"], Value::String("run-1".into()));
        assert_eq!(values["version"], Value::String("1.0.0".into()));
        assert_eq!(values["workflowStatus"], Value::String("succeeded".into()));
        assert!(values.get("output").is_none());
        assert_eq!(values["variables"]["k"], Value::from(1));
        assert_eq!(values["receiptOutcome"], Value::String("Created".into()));
    }

    #[test]
    fn output_map_reads_the_flat_child_projection_through_the_call_node() {
        // Arrange
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition {
                id: "call".into(),
                operation: Operation::WorkflowCall,
                ..NodeDefinition::default()
            }),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };
        let values = JsonMap::from_iter([
            ("statusCode".into(), Value::from(200)),
            ("workflowStatus".into(), Value::String("succeeded".into())),
        ]);
        let output_map = JsonMap::from_iter([
            (
                "status".into(),
                Value::String("@node.call.output.statusCode".into()),
            ),
            (
                "result".into(),
                serde_json::json!({"state": "@node.call.output.workflowStatus"}),
            ),
        ]);

        // Act
        let mapped = WorkflowCall::apply_output_map(values, &output_map, &input, &context())
            .expect("mapped output");

        // Assert
        assert_eq!(mapped["status"], Value::from(200));
        assert_eq!(mapped["result"]["state"], "succeeded");
        assert!(mapped.get("statusCode").is_none());
    }
}
