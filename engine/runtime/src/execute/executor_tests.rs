use super::resolve_workflow_call_output_map;
use crate::domain::node::NodeCacheContract;
use crate::domain::runtime::SecretError;
use crate::domain::utils::{JsonMap, Version};
use crate::execute::executor::{
    Arc, CoreError, Error, ErrorCode, ExecutorError, FailureBehavior, HashMap, NodeContext,
    NodeDefinition, NodeFactory, NodeFailure, NodeRuntime, OnMaxAttempts, RemoteNode,
    ResolvedInput, RetryPolicy, RunOutcome, RuntimeProfileBinding, SchemaMode, SchemaValidator,
    SchemaViolation, SecretDelivery, SecretScope, SuspendRequest, TEST_NODE_DEFAULT_TIMEOUT_MS,
    TEST_NODE_MAX_TIMEOUT_MS, TEST_NODE_UNSUPPORTED_KINDS, TestNodeOptions, Value,
    cache_generation_for, execute_with_resilience, execute_with_resilience_resolving,
    lookup_factory, materialize_node_secrets, materialize_secret_value, output_schema_failure,
    prepare_input, prepare_test_node, redact_attempt_result, redact_suspend_request, resilience,
    resolve_input_for_attempt_with, resolve_input_for_attempt_with_expression_functions,
    run_test_node,
};
use std::future::Future as FutureFuture;
use std::pin::Pin as PinPin;

use super::admit_circuit_breaker;
use crate::application::operators::BuiltinOperators;
use crate::application::plan::Planner;
use crate::application::validate::WorkflowDocumentIntoValidatedExt;
use crate::contracts::ports::{
    CacheControlPort, CatalogEntry, CircuitBreakerStore, ExpressionFunctionConnectorKey,
    ExpressionFunctionInvocation, ExpressionFunctionPort, ExpressionFunctionResult,
    GRAPH_NODE_CONTRACT_KIND, GraphNodeActivationConnectorKey, GraphNodeActivationPort,
    GraphNodeActivationRequest, GraphNodeActivationResponse, GraphNodeResult, ImplementationState,
    OperatorDescriptor,
};
use crate::contracts::ports::{EffectClass, EffectDeclaration};
use crate::contracts::ports::{NodeOperator, Registry, RuntimePorts, SecretProvider};
use crate::domain::context::{ExecutionRef, ProductScope};
use crate::domain::deployment::{DeploymentId, RolloutDecision};
use crate::domain::node::{
    CircuitBreakerPolicy, ContinueAsNew, ControlRequest, ExecutionSnapshot, ExtensionStatePatch,
    Operation, Output, PromiseCombinator, PromiseRef, WaitTimeout,
};
use crate::domain::runtime::SecretString;
use crate::domain::state::{StateMutation, StateScope, WorkflowStateScope};
use crate::domain::workflow::ToolPin;
use crate::domain::workflow::{NodeStatus, SchemaLimits, WorkflowFunction};
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::execute::panic;
use crate::execute::retry::RetryFailure;
use crate::internal::InMemoryCircuitBreakerStore;
use crate::operator_fixtures::OperatorFixtures;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

struct AsyncExpressionFunctions {
    batches: Mutex<Vec<Vec<ExpressionFunctionInvocation>>>,
}

#[async_trait::async_trait]
impl ExpressionFunctionPort for AsyncExpressionFunctions {
    async fn resolve_batch(
        &self,
        _context: &NodeContext,
        calls: &[ExpressionFunctionInvocation],
    ) -> Result<Vec<ExpressionFunctionResult>, CoreError> {
        self.batches
            .lock()
            .expect("function batch lock")
            .push(calls.to_vec());
        calls
            .iter()
            .map(|call| {
                let value = call.args[0]
                    .as_i64()
                    .map(|value| json!(value + 1))
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "test function expected an integer argument".into(),
                    })?;
                Ok(ExpressionFunctionResult {
                    call_key: call.call_key.clone(),
                    value: Some(value),
                    error_code: None,
                })
            })
            .collect()
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        function.name == "app.addOne" && function.version == "1" && function.args == 1
    }
}

struct RecordingGraphNodeActivation {
    pin: Mutex<Option<RolloutDecision>>,
}

#[async_trait::async_trait]
impl GraphNodeActivationPort for RecordingGraphNodeActivation {
    async fn activate(
        &self,
        _request: GraphNodeActivationRequest,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "deployment-aware graph activation".into(),
        })
    }

    async fn activate_with_deployment_pin(
        &self,
        request: GraphNodeActivationRequest,
        deployment_pin: Option<RolloutDecision>,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        *self.pin.lock().expect("deployment pin lock") = deployment_pin;
        let task = &request.task;
        Ok(GraphNodeActivationResponse {
            result: GraphNodeResult {
                kind: GRAPH_NODE_CONTRACT_KIND.into(),
                workflow_id: task.workflow_id.clone(),
                execution_id: task.execution_id.clone(),
                run_id: task.run_id.clone(),
                node_id: task.node_id.clone(),
                node_digest: task.node_digest.clone(),
                operation: task.operation.clone(),
                activation_id: request.activation_id,
                fence: 1,
                attempt: task.attempt,
                output: Some(json!({"ok": true})),
                error: None,
            },
            delivery_attempt: 1,
        })
    }
}

struct TestSecretProvider;

#[async_trait::async_trait]
impl SecretProvider for TestSecretProvider {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        Ok(SecretString::new(format!("value-for-{name}")))
    }
}

struct FailingNode {
    spec: NodeDefinition,
}

struct OutcomeNode {
    spec: NodeDefinition,
    outcome: RunOutcome,
}

#[async_trait::async_trait]
impl NodeOperator for FailingNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        _input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        Err(Error::Message("breaker failure".into()))
    }
}

#[async_trait::async_trait]
impl NodeOperator for OutcomeNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        _input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        Ok(self.outcome.clone())
    }
}

fn spec(kind: &str) -> NodeDefinition {
    NodeDefinition {
        id: "Probe".into(),
        operation: match kind {
            "MAPPING" => Operation::Mapping,
            "WAIT_EVENT" => Operation::WaitEvent,
            "WORKFLOW_CALL" => Operation::WorkflowCall,
            "STATE" => Operation::State,
            other => Operation::Custom(other.to_ascii_lowercase()),
        },
        ..NodeDefinition::default()
    }
}

fn map(value: serde_json::Value) -> JsonMap {
    match value {
        serde_json::Value::Object(value) => value,
        _ => JsonMap::new(),
    }
}

fn attempt_planner() -> Planner {
    let registry = BuiltinOperators::with_builtins().expect("built-in registry");
    let mut node = spec("MAPPING");
    node.id = "Probe".into();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "executor-tests".into(),
            entry: vec!["Probe".into()],
            ..Workflow::default()
        },
        vec![node],
    );
    let validated = document
        .into_validated(&registry)
        .expect("valid mapping workflow");
    Planner::new(&validated, map(json!({"id": "event-123"})), JsonMap::new()).expect("planner")
}

#[tokio::test]
async fn async_expression_functions_batch_independent_calls_and_rerun_dependencies() {
    let mut node = spec("MAPPING");
    node.input = map(json!({
        "values": {
            "nested": {"$call": {"fn": "app.addOne", "args": [
                {"$call": {"fn": "app.addOne", "args": ["@event.value"]}}
            ]}},
            "independent": {"$call": {"fn": "app.addOne", "args": ["@event.other"]}}
        }
    }));
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "async-expression-functions".into(),
            entry: vec!["Probe".into()],
            ..Workflow::default()
        },
        vec![node.clone()],
    );
    document.functions.push(WorkflowFunction {
        name: "app.addOne".into(),
        version: "1".into(),
        args: 1,
        args_schema: None,
        result_schema: None,
    });
    let registry = BuiltinOperators::with_builtins().expect("built-in registry");
    let validated = document
        .into_validated(&registry)
        .expect("valid function workflow");
    let planner = Planner::new(
        &validated,
        map(json!({"value": 20, "other": 5})),
        JsonMap::new(),
    )
    .expect("planner");
    let node = Arc::new(node);
    let port = Arc::new(AsyncExpressionFunctions {
        batches: Mutex::new(Vec::new()),
    });
    let context = NodeContext::new();
    let resolved = resolve_input_for_attempt_with_expression_functions(
        &planner,
        &node,
        &SecretDelivery::default(),
        planner.execution_snapshot_for(&node),
        None,
        &context,
        Some(port.clone()),
        &[],
    )
    .await
    .expect("async functions resolve");

    assert_eq!(resolved.values["values"]["nested"], json!(22));
    assert_eq!(resolved.values["values"]["independent"], json!(6));
    {
        let batches = port.batches.lock().expect("function batch lock");
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), 2);
        assert_eq!(batches[1].len(), 1);
    }
    let recorded_results = resolved.expression_function_results.clone();

    let replay_port = Arc::new(AsyncExpressionFunctions {
        batches: Mutex::new(Vec::new()),
    });
    let replayed = resolve_input_for_attempt_with_expression_functions(
        &planner,
        &node,
        &SecretDelivery::default(),
        planner.execution_snapshot_for(&node),
        None,
        &context,
        Some(replay_port.clone()),
        &recorded_results,
    )
    .await
    .expect("recorded results replay");
    assert_eq!(replayed.values, resolved.values);
    assert!(
        replay_port
            .batches
            .lock()
            .expect("function batch lock")
            .is_empty()
    );

    let diverged = resolve_input_for_attempt_with_expression_functions(
        &planner,
        &node,
        &SecretDelivery::default(),
        planner.execution_snapshot_for(&node),
        None,
        &context,
        Some(replay_port.clone()),
        &recorded_results[..1],
    )
    .await
    .expect_err("missing recorded result must fail replay");
    let diverged_message = match diverged {
        CoreError::Message { message } => message,
        error => format!("{error:?}"),
    };
    assert!(
        diverged_message.contains("FUNCTION_REPLAY_DIVERGED"),
        "{diverged_message}"
    );
}

#[tokio::test]
async fn workflow_call_output_map_resolves_async_functions_and_returns_journal_memos() {
    let declaration = WorkflowFunction {
        name: "app.addOne".into(),
        version: "1".into(),
        args: 1,
        args_schema: None,
        result_schema: None,
    };
    let input = ResolvedInput {
        node: Arc::new(spec("WORKFLOW_CALL")),
        expression_function_declarations: vec![declaration],
        ..ResolvedInput::default()
    };
    let port = Arc::new(AsyncExpressionFunctions {
        batches: Mutex::new(Vec::new()),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<ExpressionFunctionConnectorKey>(port.clone());
    let runtime = NodeRuntime {
        ports,
        ..NodeRuntime::default()
    };
    let outcome = RunOutcome::Complete(Output {
        values: map(json!({"raw": 10})),
        ..Output::default()
    });
    let output_map = map(json!({
        "mapped": {"$call": {"fn": "app.addOne", "args": [1]}}
    }));

    let (outcome, memos) = resolve_workflow_call_output_map(
        &NodeContext::new(),
        &output_map,
        &input,
        outcome,
        &runtime,
        None,
    )
    .await
    .expect("resolve output map function");

    let RunOutcome::Complete(output) = outcome else {
        panic!("workflow call should complete");
    };
    assert_eq!(output.values, map(json!({"mapped": 2})));
    assert_eq!(memos.len(), 1);
    assert_eq!(memos[0].result, json!(2));
    assert_eq!(port.batches.lock().expect("function batches").len(), 1);
}

async fn resolve_attempt(
    node: Arc<NodeDefinition>,
    delivery: SecretDelivery,
) -> (ResolvedInput, Arc<NodeDefinition>, Arc<ExecutionSnapshot>) {
    let planner = attempt_planner();
    let context = NodeContext::new();
    let snapshot = planner.execution_snapshot_for(node.as_ref());
    let expected_snapshot = Arc::clone(&snapshot);
    let resolved =
        resolve_input_for_attempt_with(&planner, &node, &delivery, snapshot, None, &context)
            .await
            .expect("input resolves");
    (resolved, node, expected_snapshot)
}

#[tokio::test]
async fn remote_graph_node_forwards_the_execution_deployment_pin() {
    // Arrange
    let expected_pin = RolloutDecision {
        deployment: DeploymentId::new(
            ProductScope::new("orders-org", "orders", "prod").expect("scope"),
            "default",
        )
        .expect("deployment"),
        build_id: "orders-build-a".into(),
        policy_revision: 4,
        bucket: 17,
    };
    let graph_activation = Arc::new(RecordingGraphNodeActivation {
        pin: Mutex::new(None),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<GraphNodeActivationConnectorKey>(graph_activation.clone());
    let runtime = NodeRuntime::with_ports(ports);
    let node = spec("MAPPING");
    let remote = RemoteNode::new(node.clone());
    let mut context = NodeContext::new();
    context.execution.execution =
        ExecutionRef::new("orders-execution", "run-0").expect("execution reference");
    context.execution.workflow_id = "orders".into();
    context.execution.version = "1.0.0".into();
    context.execution.attempt = 1;
    context
        .execution
        .metadata
        .insert("__flektor_workflow_digest".into(), json!("sha256:workflow"));
    context.execution.metadata.insert(
        "__flektor_deployment_pin".into(),
        serde_json::to_value(&expected_pin).expect("serialize durable deployment pin"),
    );
    let input = ResolvedInput {
        node: Arc::new(node),
        values: map(json!({"orderId": "o-17"})),
        ..ResolvedInput::default()
    };

    // Act
    let outcome = remote
        .run(&context, input, &runtime)
        .await
        .expect("remote graph node activation");

    // Assert
    assert_eq!(
        *graph_activation.pin.lock().expect("deployment pin lock"),
        Some(expected_pin)
    );
    assert!(matches!(outcome, RunOutcome::Complete(_)));
}

struct GenerationCache;

impl CacheControlPort for GenerationCache {
    fn generation<'a>(
        &'a self,
        _context: &'a NodeContext,
        _generation_key: &'a str,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<i64, CoreError>> + Send + 'a>> {
        Box::pin(async { Ok(7) })
    }
}

#[derive(Clone, Default)]
struct RecordingCircuitBreakerStore(Arc<Mutex<Vec<String>>>);

#[async_trait::async_trait]
impl CircuitBreakerStore for RecordingCircuitBreakerStore {
    async fn allow(
        &self,
        _context: &NodeContext,
        _key: &str,
        _policy: &CircuitBreakerPolicy,
    ) -> Result<bool, CoreError> {
        Ok(true)
    }

    async fn allow_for_invocation(
        &self,
        _context: &NodeContext,
        _key: &str,
        _policy: &CircuitBreakerPolicy,
        fingerprint: &str,
    ) -> Result<bool, CoreError> {
        self.0
            .lock()
            .expect("recording breaker store lock")
            .push(fingerprint.to_owned());
        Ok(true)
    }

    async fn record(
        &self,
        _context: &NodeContext,
        _key: &str,
        _success: bool,
        _policy: &CircuitBreakerPolicy,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[test]
fn event_driven_kinds_cannot_be_tested_in_isolation() {
    // Arrange
    let unsupported = TEST_NODE_UNSUPPORTED_KINDS;

    // Act
    let unsupported_outcomes = unsupported
        .iter()
        .map(|kind| {
            (
                *kind,
                prepare_test_node(&spec(kind), &TestNodeOptions::default()),
            )
        })
        .collect::<Vec<_>>();
    let supported = prepare_test_node(&spec("MAPPING"), &TestNodeOptions::default());
    let missing_kind = prepare_test_node(&spec(""), &TestNodeOptions::default());

    // Assert
    assert_eq!(unsupported.len(), TEST_NODE_UNSUPPORTED_KINDS.len());
    for (kind, outcome) in unsupported_outcomes {
        let error = outcome.expect_err("excluded node should be rejected");
        assert!(error.to_string().contains("<redacted>"), "{kind}: {error}");
    }
    assert!(supported.is_ok());
    assert!(missing_kind.is_err());
}

#[test]
fn retries_are_disabled_unless_the_caller_asks_for_them() {
    let mut node = spec("MAPPING");
    node.policies.retries = Some(RetryPolicy {
        max_attempts: 5,
        backoff_ms: 100,
        max_backoff_ms: None,
        backoff_multiplier: None,
        retry_on: None,
        on_max_attempts: OnMaxAttempts::Fail,
        max_next_delay_ms: None,
        expiration_ms: None,
        non_retryable: None,
        retry_if: None,
    });

    let single = prepare_test_node(&node, &TestNodeOptions::default()).expect("valid");
    assert_eq!(resilience::policy_from_node(&single).max_attempts, 1);

    let honored = prepare_test_node(
        &node,
        &TestNodeOptions {
            honor_retry_policy: true,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(resilience::policy_from_node(&honored).max_attempts, 5);
}

#[test]
fn the_timeout_is_capped_by_the_option_and_by_the_absolute_ceiling() {
    let mut node = spec("MAPPING");

    let prepared = prepare_test_node(
        &node,
        &TestNodeOptions {
            max_timeout_ms: 5_000,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(prepared.effective_timeout_ms(), 5_000);

    node.policies.timeout = Some(1_000);
    let prepared = prepare_test_node(
        &node,
        &TestNodeOptions {
            max_timeout_ms: 5_000,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(prepared.effective_timeout_ms(), 1_000);

    node.policies.timeout = Some(90_000);
    let prepared = prepare_test_node(
        &node,
        &TestNodeOptions {
            max_timeout_ms: 5_000,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(prepared.effective_timeout_ms(), 5_000);

    node.policies.timeout = Some(0);
    let prepared = prepare_test_node(
        &node,
        &TestNodeOptions {
            max_timeout_ms: 999_999,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(prepared.effective_timeout_ms(), TEST_NODE_MAX_TIMEOUT_MS);

    let prepared = prepare_test_node(
        &node,
        &TestNodeOptions {
            max_timeout_ms: 0,
            ..TestNodeOptions::default()
        },
    )
    .expect("valid");
    assert_eq!(
        prepared.effective_timeout_ms(),
        TEST_NODE_DEFAULT_TIMEOUT_MS
    );
}

#[tokio::test]
async fn a_mapping_runs_without_planner_or_store() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let runtime = NodeRuntime::with_ports(RuntimePorts::default());

    // Act
    let result = run_test_node(
        &NodeContext::new(),
        &registry,
        &spec("MAPPING"),
        map(json!({"greeting": "hi"})),
        &TestNodeOptions::default(),
        &runtime,
    )
    .await
    .expect("valid");

    assert_eq!(result.status, NodeStatus::Succeeded);
    assert_eq!(result.node_id, "Probe");
    assert_eq!(result.kind, "MAPPING");
    assert_eq!(result.attempt, 1);
    assert_eq!(result.output.get("greeting"), Some(&json!("hi")));
    assert_eq!(result.resolved_input.get("greeting"), Some(&json!("hi")));
    assert!(result.error_message.is_empty());
}

#[tokio::test]
async fn a_failure_comes_back_as_a_result_not_as_an_error() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    OperatorFixtures::install_cache(registry.as_operator_registry());
    let runtime = NodeRuntime::with_ports(RuntimePorts::default());

    // Act
    let result = run_test_node(
        &NodeContext::new(),
        &registry,
        &spec("FLEKTOR.CACHE:OPERATION"),
        map(json!({"operation": "get", "key": "rules.check"})),
        &TestNodeOptions::default(),
        &runtime,
    )
    .await
    .expect("the call itself succeeds");

    assert_eq!(result.status, NodeStatus::Failed);
    assert!(!result.error_message.is_empty());
    assert_eq!(result.max_attempts, 1);
}

#[tokio::test]
async fn a_registered_extracted_operator_executes_through_the_runtime_registry() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    OperatorFixtures::install_validation(registry.as_operator_registry());
    let runtime = NodeRuntime::with_ports(RuntimePorts::default());

    // Act
    let result = run_test_node(
        &NodeContext::new(),
        &registry,
        &spec("FLEKTOR.DATA:VALIDATE"),
        map(json!({
            "schema": {"type": "object", "required": ["ok"]},
            "value": {"ok": true}
        })),
        &TestNodeOptions::default(),
        &runtime,
    )
    .await
    .expect("registered operator executes");

    assert_eq!(result.status, NodeStatus::Succeeded);
    assert_eq!(result.kind, "FLEKTOR.DATA:VALIDATE");
    assert_eq!(result.output.get("valid"), Some(&json!(true)));
}

#[tokio::test]
async fn an_invalid_output_is_a_retryable_classified_failure() {
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let mut node = spec("MAPPING");
    node.output_schema = Some(map(json!({
        "type": "object",
        "required": ["ok"]
    })));
    let validator = SchemaValidator::compile(
        node.output_schema.as_ref().expect("schema"),
        SchemaLimits::default(),
    )
    .expect("schema compiles");
    let factory = lookup_factory(&registry, &node).expect("mapping factory");
    let resolved = ResolvedInput {
        node: Arc::new(node.clone()),
        values: map(json!({"bad": true})),
        ..ResolvedInput::default()
    };
    let (outcome, attempts, error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        factory,
        &node,
        &NodeRuntime::default(),
        Some(Arc::new(validator)),
        SchemaMode::Enforce,
        move || {
            let resolved = resolved.clone();
            async move { Ok(resolved) }
        },
    )
    .await;

    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert!(error.is_some());
    assert_eq!(
        attempts.failure.expect("classified failure").failure.code,
        ErrorCode::OutputSchemaViolation
    );
    assert!(!error.expect("failure message").contains("true"));
}

#[tokio::test]
async fn an_unknown_kind_is_an_error_from_the_registry() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let runtime = NodeRuntime::with_ports(RuntimePorts::default());

    // Act
    let err = run_test_node(
        &NodeContext::new(),
        &registry,
        &spec("NOPE"),
        JsonMap::new(),
        &TestNodeOptions::default(),
        &runtime,
    )
    .await
    .expect_err("should reject");
    assert!(matches!(err, CoreError::OperatorUnavailable { kind } if kind == "NOPE"));
}

#[test]
fn a_catalog_entry_without_a_factory_reports_a_missing_adapter() {
    let registry = BuiltinOperators::with_builtins().expect("registry");
    registry
        .register_catalog(CatalogEntry::new(
            OperatorDescriptor {
                kind: "VENDOR.DATA:QUERY".into(),
                schema_version: 1,
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..Default::default()
            },
            ImplementationState::Available,
        ))
        .expect("metadata-only catalog entry");
    let node = NodeDefinition {
        id: "database".into(),
        operation: Operation::Custom("VENDOR.DATA:QUERY".into()),
        ..NodeDefinition::default()
    };
    let error = match lookup_factory(&registry, &node) {
        Ok(_) => panic!("adapter must be required"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        CoreError::OperatorUnavailable { kind } if kind == "VENDOR.DATA:QUERY"
    ));
}

#[test]
fn secret_provenance_redacts_suspend_and_extension_state() {
    let scope = SecretScope::new(HashMap::from([(
        "CANARY".into(),
        SecretString::new("canary-suspend"),
    )]));
    let outcome = redact_attempt_result(
        Ok(RunOutcome::SuspendWithExtensionState {
            request: SuspendRequest::Event {
                event_name: "wait".into(),
                correlation_key: "canary-suspend".into(),
                timeout: Duration::from_secs(1),
                match_expression: None,
                on_timeout: WaitTimeout::Fail,
            },
            state_patch: BTreeMap::from([(
                "operator".into(),
                ExtensionStatePatch {
                    set: map(json!({"renamed": "canary-suspend"})),
                    unset: Vec::new(),
                    workflow_journal: None,
                },
            )]),
        }),
        Some(&scope),
    )
    .expect("redaction succeeds");
    let encoded = serde_json::to_string(&outcome).expect("serializable outcome");
    assert!(!encoded.contains("canary-suspend"));
    assert!(encoded.contains("*****"));
}

#[tokio::test]
async fn cache_generation_and_secret_materialization_cover_optional_contracts() {
    let context = NodeContext::new();
    let cache = GenerationCache;
    let plain = spec("MAPPING");
    assert_eq!(
        cache_generation_for(None, &context, &plain).await.unwrap(),
        0
    );
    assert_eq!(
        cache_generation_for(Some(&cache), &context, &plain)
            .await
            .unwrap(),
        0
    );
    let mut cached = plain.clone();
    cached.cache = Some(NodeCacheContract {
        generation_key: " cache-key ".into(),
        ..Default::default()
    });
    assert_eq!(
        cache_generation_for(Some(&cache), &context, &cached)
            .await
            .unwrap(),
        7
    );
    cached.cache.as_mut().unwrap().generation_key = " ".into();
    assert_eq!(
        cache_generation_for(Some(&cache), &context, &cached)
            .await
            .unwrap(),
        0
    );
    let scope = SecretScope::new(HashMap::from([("KEY".into(), SecretString::new("value"))]));
    assert_eq!(
        materialize_secret_value(&json!(["@secret.KEY", 3, {"x": "nope"}]), &scope),
        json!(["value", 3, {"x": "nope"}])
    );
}

#[tokio::test]
async fn attempt_materialization_preserves_values_and_shared_node_and_snapshot_arcs() {
    // Arrange
    let mut plain = spec("MAPPING");
    plain.input = map(json!({"eventId": "@event.id", "fixed": 7}));
    plain.policies.circuit_breaker = Some(CircuitBreakerPolicy {
        group: "executor-tests".into(),
        threshold: 2,
        open_for_ms: 10_000,
        key: Some(json!("@event.id")),
    });
    let plain_node = Arc::new(plain);

    // Act
    let (plain_input, plain_node, plain_snapshot) =
        resolve_attempt(Arc::clone(&plain_node), SecretDelivery::default()).await;

    // Assert
    assert_eq!(
        plain_input.values,
        map(json!({"eventId": "event-123", "fixed": 7}))
    );
    assert!(Arc::ptr_eq(&plain_input.node, &plain_node));
    assert!(Arc::ptr_eq(&plain_input.snapshot, &plain_snapshot));
    assert_eq!(plain_input.cache_generation, 0);
    assert!(plain_input.circuit_breaker_key.is_some());
    assert!(plain_input.secret_scope.is_some());

    // Arrange
    let mut nested = spec("MAPPING");
    nested.input = map(json!({
        "credentials": {"token": "@secret.API_KEY"},
        "items": ["keep", {"token": "@secret.SECOND"}]
    }));

    // Act
    let (nested_input, nested_node, nested_snapshot) = resolve_attempt(
        Arc::new(nested),
        SecretDelivery::from_provider(Some(Arc::new(TestSecretProvider))),
    )
    .await;

    // Assert
    assert_eq!(
        nested_input.values,
        map(json!({
            "credentials": {"token": "value-for-API_KEY"},
            "items": ["keep", {"token": "value-for-SECOND"}]
        }))
    );
    assert!(Arc::ptr_eq(&nested_input.node, &nested_node));
    assert!(Arc::ptr_eq(&nested_input.snapshot, &nested_snapshot));
    let scope = nested_input.secret_scope.as_ref().expect("secret scope");
    assert_eq!(
        scope.get("API_KEY").expect("API_KEY").expose(),
        "value-for-API_KEY"
    );
    assert_eq!(
        scope.get("SECOND").expect("SECOND").expose(),
        "value-for-SECOND"
    );

    // Arrange
    let mut workflow_call = spec("WORKFLOW_CALL");
    workflow_call.input = map(json!({
        "workflowId": "child",
        "output": {"map": {"token": "@secret.API_KEY"}}
    }));
    let mut wait_event = spec("WAIT_EVENT");
    wait_event.input = map(json!({
        "eventName": "orders.created",
        "correlationKey": "order-4",
        "timeoutMs": 1_000,
        "match": {"credentials": {"token": "@secret.API_KEY"}}
    }));

    // Act
    let (call_input, call_node, call_snapshot) = resolve_attempt(
        Arc::new(workflow_call),
        SecretDelivery::from_provider(Some(Arc::new(TestSecretProvider))),
    )
    .await;
    let (wait_input, wait_node, wait_snapshot) = resolve_attempt(
        Arc::new(wait_event),
        SecretDelivery::from_provider(Some(Arc::new(TestSecretProvider))),
    )
    .await;

    // Assert
    assert_eq!(
        call_input.values["output"]["map"],
        json!({"token": "value-for-API_KEY"})
    );
    assert_eq!(
        wait_input.values["match"],
        json!({"credentials": {"token": "value-for-API_KEY"}})
    );
    assert!(Arc::ptr_eq(&call_input.node, &call_node));
    assert!(Arc::ptr_eq(&call_input.snapshot, &call_snapshot));
    assert!(Arc::ptr_eq(&wait_input.node, &wait_node));
    assert!(Arc::ptr_eq(&wait_input.snapshot, &wait_snapshot));
}

#[test]
fn renamed_secret_key_canary_is_redacted_from_result_and_error() {
    let canary = "renamed-result-canary";
    let scope = SecretScope::new(HashMap::from([(
        "ORIGINAL_KEY".into(),
        SecretString::new(canary),
    )]));
    let result = redact_attempt_result(
        Ok(RunOutcome::Complete(Output {
            values: map(json!({
                "headers": {"renamed": canary},
                "rows": [{"renamed": canary}]
            })),
            ..Output::default()
        })),
        Some(&scope),
    )
    .expect("redaction succeeds");
    let encoded = serde_json::to_string(&result).expect("serializable result");
    assert!(!encoded.contains(canary));

    let error = redact_attempt_result(
        Err(ExecutorError::Failed(format!("header={canary}"))),
        Some(&scope),
    )
    .expect_err("failed node remains failed");
    assert!(!error.to_string().contains(canary));
}

#[test]
fn redaction_handles_classified_errors_and_every_suspend_request_variant() {
    let scope = SecretScope::new(HashMap::from([(
        "KEY".into(),
        SecretString::new("secret-value"),
    )]));
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "secret-value", FailureBehavior::Fail);
    let classified = redact_attempt_result(
        Err(ExecutorError::Classified(Box::new(failure))),
        Some(&scope),
    )
    .expect_err("classified errors remain errors");
    assert!(!classified.to_string().contains("secret-value"));
    let requests = [
        SuspendRequest::Timer {
            duration: Duration::ZERO,
        },
        SuspendRequest::Repeat {
            duration: Duration::ZERO,
            iteration: 1,
            next_at: chrono::Utc::now(),
        },
        SuspendRequest::Event {
            event_name: "secret-value".into(),
            correlation_key: "secret-value".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
        SuspendRequest::ExternalSignal {
            topic: "secret-value".into(),
            correlation_key: "secret-value".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
        SuspendRequest::Promise {
            promise: PromiseRef::new(ExecutionRef::new("e", "r").unwrap(), "p").unwrap(),
            timeout: None,
        },
        SuspendRequest::PromiseComposition {
            composition: PromiseCombinator::All(Vec::new()),
            timeout: None,
        },
        SuspendRequest::Lock {
            lock_key: "secret-value".into(),
            wait_id: "secret-value".into(),
            timeout: Duration::ZERO,
        },
        SuspendRequest::Control {
            control_id: "secret-value".into(),
            parent_node: "secret-value".into(),
        },
        SuspendRequest::HumanTask {
            task_id: "secret-value".into(),
            form_fingerprint: "fingerprint".into(),
            deadline: None,
        },
    ];
    for request in requests {
        let redact_text = matches!(
            request,
            SuspendRequest::Event { .. }
                | SuspendRequest::ExternalSignal { .. }
                | SuspendRequest::HumanTask { .. }
        );
        let redacted = redact_suspend_request(request, &scope);
        if redact_text {
            assert!(
                !serde_json::to_string(&redacted)
                    .unwrap()
                    .contains("secret-value")
            );
        }
    }
}

#[test]
fn executor_error_conversion_and_input_preparation_preserve_the_public_shape() {
    let payload = panic::PanicPayload("panic-value".into());
    let error = ExecutorError::from(payload);
    assert!(matches!(error, ExecutorError::Panic(message) if message == "panic-value"));
    let node = Arc::new(spec("MAPPING"));
    let prepared = prepare_input(ResolvedInput::default(), node.clone());
    assert_eq!(prepared.node.id, node.id);
    assert!(
        ExecutorError::Classified(Box::new(NodeFailure::new(
            ErrorCode::NodeFailed,
            "failed",
            FailureBehavior::Fail,
        )))
        .classified_failure()
        .is_some()
    );
}

#[tokio::test]
async fn resilience_executes_successful_and_stateful_outcomes() {
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let node = spec("MAPPING");
    let factory = lookup_factory(&registry, &node).expect("mapping factory");
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        values: map(json!({"ok": true})),
        ..ResolvedInput::default()
    };
    let (outcome, attempts, error) = execute_with_resilience(
        &NodeContext::new(),
        factory,
        &node,
        input,
        &NodeRuntime::default(),
    )
    .await;
    assert!(error.is_none());
    assert_eq!(attempts.attempt, 1);
    assert!(matches!(outcome, RunOutcome::Complete(_)));
}

#[tokio::test]
async fn resilience_fails_before_an_operator_when_pinned_tools_have_no_provider() {
    let node = spec("MAPPING");
    let pin: ToolPin =
        "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            .parse()
            .expect("pin");
    let runtime = NodeRuntime {
        tools: BTreeMap::from([(String::from("jq"), pin)]),
        ..NodeRuntime::default()
    };
    let factory: NodeFactory = Arc::new({
        let spec = node.clone();
        move || {
            Box::new(OutcomeNode {
                spec: spec.clone(),
                outcome: RunOutcome::Complete(Output::default()),
            })
        }
    });
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        ..ResolvedInput::default()
    };

    let (_, _, error) =
        execute_with_resilience(&NodeContext::new(), factory, &node, input, &runtime).await;

    assert_eq!(
        error.as_deref(),
        Some("required adapter is not configured: ToolProvisioningPort for a pinned workflow")
    );
}

#[tokio::test]
async fn secret_delivery_materializes_references_and_fails_closed_without_a_provider() {
    let delivery = SecretDelivery::from_provider(Some(Arc::new(TestSecretProvider)));
    let scope = delivery
        .open(vec!["API_KEY".into()], &NodeContext::new())
        .await
        .expect("secret provider");
    assert_eq!(scope.get("API_KEY").unwrap().expose(), "value-for-API_KEY");
    let node = NodeDefinition {
        operation: Operation::ForEach,
        input: map(json!({
            "token": "@secret.API_KEY",
            "nested": ["prefix-@secret.API_KEY"],
            "body": [{"id": "call", "input": {"token": "@secret.API_KEY"}}]
        })),
        ..NodeDefinition::default()
    };
    let materialized = materialize_node_secrets(&node, &scope);
    assert_eq!(materialized["token"], "value-for-API_KEY");
    assert_eq!(materialized["nested"][0], "prefix-@secret.API_KEY");
    assert_eq!(materialized["body"][0]["input"]["token"], "@secret.API_KEY");
    assert!(
        SecretDelivery::default()
            .open(vec!["MISSING".into()], &NodeContext::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn pinned_secret_delivery_requires_the_profile_port() {
    let delivery = SecretDelivery {
        binding: Some(Arc::new(RuntimeProfileBinding::default())),
        ..SecretDelivery::default()
    };
    let error = delivery
        .open(Vec::new(), &NodeContext::new())
        .await
        .expect_err("profile secrets require a profile port");
    assert!(matches!(error, CoreError::AdapterNotConfigured { .. }));
}

#[tokio::test]
async fn circuit_breaker_admission_blocks_after_a_failed_operator() {
    let mut node = spec("MAPPING");
    node.policies.circuit_breaker = Some(CircuitBreakerPolicy {
        group: "executor-tests".into(),
        threshold: 1,
        open_for_ms: 10_000,
        key: None,
    });
    let factory: NodeFactory = Arc::new({
        let spec = node.clone();
        move || Box::new(FailingNode { spec: spec.clone() })
    });
    let store = InMemoryCircuitBreakerStore::new();
    let runtime = NodeRuntime {
        workflow_id: "workflow".into(),
        ports: RuntimePorts {
            circuit_breaker: Some(store.clone()),
            ..RuntimePorts::default()
        },
        ..NodeRuntime::default()
    };
    let input = ResolvedInput {
        node: Arc::new(node.clone()),
        ..ResolvedInput::default()
    };
    let (_, _, first_error) = execute_with_resilience(
        &NodeContext::new(),
        factory.clone(),
        &node,
        input.clone(),
        &runtime,
    )
    .await;
    assert!(first_error.is_some());
    let resolving_factory = factory.clone();
    let (_, _, second_error) =
        execute_with_resilience(&NodeContext::new(), factory, &node, input, &runtime).await;
    assert_eq!(second_error.as_deref(), Some("circuit_open"));

    let (_, _, resolving_error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        resolving_factory,
        &node,
        &runtime,
        None,
        SchemaMode::Observe,
        || async {
            Ok(ResolvedInput {
                node: Arc::new(node.clone()),
                ..ResolvedInput::default()
            })
        },
    )
    .await;
    assert_eq!(resolving_error.as_deref(), Some("circuit_open"));
}

#[tokio::test]
async fn circuit_breaker_admission_supplies_a_stable_fingerprint_to_the_store() {
    // Arrange
    let mut node = spec("MAPPING");
    node.policies.circuit_breaker = Some(CircuitBreakerPolicy {
        group: "executor-tests".into(),
        threshold: 1,
        open_for_ms: 10_000,
        key: None,
    });
    let store = RecordingCircuitBreakerStore::default();
    let runtime = NodeRuntime {
        workflow_id: "workflow".into(),
        ports: RuntimePorts {
            circuit_breaker: Some(Arc::new(store.clone())),
            ..RuntimePorts::default()
        },
        ..NodeRuntime::default()
    };
    let context = NodeContext::new();

    // Act
    let first = admit_circuit_breaker(&context, &node, &runtime, None)
        .await
        .expect("first breaker admission");
    let replay = admit_circuit_breaker(&context, &node, &runtime, None)
        .await
        .expect("replayed breaker admission");
    let fingerprints = store.0.lock().expect("recording breaker store lock");

    // Assert
    assert!(first.is_some());
    assert!(replay.is_some());
    assert_eq!(fingerprints.len(), 2);
    assert_eq!(fingerprints[0], fingerprints[1]);
    assert!(fingerprints[0].starts_with("sha256:"));
    assert_eq!(fingerprints[0].len(), "sha256:".len() + 64);
}

#[tokio::test]
async fn resolving_input_errors_are_returned_as_failed_attempts() {
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let node = spec("MAPPING");
    let factory = lookup_factory(&registry, &node).expect("mapping factory");
    let (_, attempts, error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        factory,
        &node,
        &NodeRuntime::default(),
        None,
        SchemaMode::Observe,
        || async {
            Err(CoreError::Message {
                message: "input unavailable".into(),
            })
        },
    )
    .await;
    assert_eq!(error.as_deref(), Some("input unavailable"));
    assert_eq!(attempts.attempt, 1);
}

#[tokio::test]
async fn a_revoked_pinned_secret_pauses_execution_without_exposing_secret_values() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let node = spec("MAPPING");
    let factory = lookup_factory(&registry, &node).expect("mapping factory");
    let secret_name = "secret-name-sentinel";
    let secret_value = "secret-version-sentinel";

    // Act
    let (outcome, attempts, error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        factory,
        &node,
        &NodeRuntime::default(),
        None,
        SchemaMode::Observe,
        || async {
            Err(CoreError::SecretVersionRevoked {
                secret: secret_name.into(),
                version: secret_value.into(),
            })
        },
    )
    .await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    let failure = attempts
        .failure
        .expect("revoked secret produces a classified failure");
    assert_eq!(failure.failure.code, ErrorCode::SecretVersionRevoked);
    assert!(matches!(failure.applied, FailureBehavior::Pause { .. }));
    let public_error = error.expect("failure message");
    assert_eq!(public_error, "pinned secret version is revoked");
    assert!(!public_error.contains(secret_name));
    assert!(!public_error.contains(secret_value));
}

#[test]
fn redaction_covers_each_durable_outcome_shape() {
    let scope = SecretScope::new(HashMap::from([(
        "KEY".into(),
        SecretString::new("top-secret"),
    )]));
    let outcomes = [
        RunOutcome::ContinueAsNew(ContinueAsNew {
            next_run_id: "top-secret".into(),
            event: json!("top-secret"),
            context: Value::Null,
            variables: Value::Null,
            metadata: Value::Null,
        }),
        RunOutcome::CompleteWithState {
            output: Output {
                values: map(json!({"value": "top-secret"})),
                ..Output::default()
            },
            state_mutation: StateMutation {
                scope: StateScope::Workflow(WorkflowStateScope {
                    namespace: "tests".into(),
                    environment: "local".into(),
                    workflow_id: "workflow".into(),
                }),
                operations: Vec::new(),
                fencing_token: None,
            },
        },
        RunOutcome::Suspend(SuspendRequest::Timer {
            duration: Duration::ZERO,
        }),
        RunOutcome::Suspend(SuspendRequest::ExternalSignal {
            topic: "top-secret".into(),
            correlation_key: "top-secret".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        }),
        RunOutcome::Control(ControlRequest::StartTry {
            control_id: "top-secret".into(),
            parent_node: "node".into(),
            body: Vec::new(),
            compensate: Vec::new(),
            finally: Vec::new(),
        }),
    ];
    for outcome in outcomes {
        let redacted = redact_attempt_result(Ok(outcome), Some(&scope)).unwrap();
        assert!(
            !serde_json::to_string(&redacted)
                .unwrap()
                .contains("top-secret")
        );
    }
}

#[tokio::test]
async fn stateful_outputs_are_validated_and_empty_schema_pointers_are_rendered() {
    let mut node = spec("MAPPING");
    node.output_schema = Some(map(json!({
        "type": "object",
        "required": ["ok"]
    })));
    let validator = SchemaValidator::compile(
        node.output_schema.as_ref().expect("schema"),
        SchemaLimits::default(),
    )
    .expect("schema compiles");
    let outcome = RunOutcome::CompleteWithState {
        output: Output {
            values: map(json!({"bad": true})),
            ..Output::default()
        },
        state_mutation: StateMutation {
            scope: StateScope::Workflow(WorkflowStateScope {
                namespace: "tests".into(),
                environment: "local".into(),
                workflow_id: "workflow".into(),
            }),
            operations: Vec::new(),
            fencing_token: None,
        },
    };
    let factory: NodeFactory = Arc::new({
        let node = node.clone();
        let outcome = outcome.clone();
        move || {
            Box::new(OutcomeNode {
                spec: node.clone(),
                outcome: outcome.clone(),
            })
        }
    });
    let resolved = ResolvedInput {
        node: Arc::new(node.clone()),
        ..ResolvedInput::default()
    };

    let (_, attempt, error) = execute_with_resilience_resolving(
        &NodeContext::new(),
        factory,
        &node,
        &NodeRuntime::default(),
        Some(Arc::new(validator)),
        SchemaMode::Enforce,
        move || {
            let resolved = resolved.clone();
            async move { Ok(resolved) }
        },
    )
    .await;
    assert!(error.is_some());
    assert_eq!(
        attempt.failure.expect("schema failure").failure.code,
        ErrorCode::OutputSchemaViolation
    );

    let failure = output_schema_failure(SchemaViolation {
        pointer: String::new(),
        rule: "required",
        detail: "ok is missing".into(),
    });
    assert!(failure.message.contains("/"));
}
