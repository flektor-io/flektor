use crate::contracts::platform::{ExecutionPlatform, MonotonicInstant};
use crate::contracts::ports::RuntimeProfilePort;
use serde::de::DeserializeOwned as DeDeserializeOwned;
use std::mem::take as MemTake;
use tokio::sync::Mutex as SyncMutex;
use tokio::time::timeout as TimeTimeout;

use crate::execute::cache_policy;
use crate::execution_platform::DEFAULT_PLATFORM;
use crate::telemetry::Metrics;

use crate::execute::control;
use crate::execute::guarded;
use crate::execute::panic;

use crate::domain::context::RuntimeProfileBinding;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
#[cfg(any(test, feature = "protocol"))]
use crate::domain::node::{OnMaxAttempts, RetryPolicy};
use crate::domain::state::{
    ExecutionPins, ExpressionFunctionMemoEntry, NodeCacheRecord, NodeCacheResult,
};
use crate::domain::workflow::LimitSet;
use crate::domain::workflow::{SchemaMode, SchemaValidator, SchemaViolation, WorkflowFunction};
use crate::execute::retry::{self as resilience, AttemptResult, RetryInputs};

use crate::application::operators::WorkflowCall;
use crate::application::plan::{Planner, PlannerResolutionError};
use crate::contracts::configuration::ResolvedSecret;
use crate::contracts::ports::output_map;
use crate::contracts::ports::{
    CacheControlPort, CircuitBreakerStore, ExpressionFunctionConnectorKey,
    ExpressionFunctionInvocation, ExpressionFunctionPort, ExpressionFunctionResult, RuntimePortSet,
};
use crate::contracts::ports::{Error, SecretProvider};
use crate::contracts::ports::{
    GRAPH_NODE_CONTRACT_KIND, GraphNodeActivationConnectorKey, GraphNodeActivationRequest,
    GraphNodeTask,
};
use crate::contracts::ports::{NodeFactory, NodeOperator, NodeRuntime};
use crate::contracts::ports::{Registry, RuntimePorts};
use crate::domain::context::NodeContext;
use crate::domain::deployment::RolloutDecision;
use crate::domain::error::CoreError;
use crate::domain::expressions::ReferenceSet;
use crate::domain::expressions::{
    DEFAULT_MAX_FUNCTION_ROUNDS, Env, ExprError, ExpressionResolver, FunctionAnswer, FunctionCall,
    FunctionFailure, FunctionResolver, JsonValue, UnregisteredFunctionResolver,
};
use crate::domain::node::{CircuitBreakerPolicy, CircuitBreakerPolicyError, Operation};
use crate::domain::node::{
    ExecutionSnapshot, NodeDefinition, Output, ResolvedInput, RunOutcome, SuspendRequest,
};
use crate::domain::runtime::SecretMode;
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use crate::domain::workflow::DocumentHash;
#[cfg(test)]
use crate::domain::workflow::NodeStatus;
use crate::secrets::{SecretError, SecretScope};
use futures::future::{Either, ready};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub(super) enum ExecutorError {
    #[error("<redacted>")]
    Failed(String),
    #[error("internal operator panic intercepted: <redacted>")]
    Panic(String),
    #[error("<redacted>")]
    Classified(Box<NodeFailure>),
}

#[derive(Debug, thiserror::Error)]
enum CircuitBreakerAdmissionError {
    #[error(transparent)]
    InvalidPolicy(#[from] CircuitBreakerPolicyError),
    #[error("circuit breaker store is required")]
    StoreRequired,
    #[error("circuit breaker key could not be resolved")]
    KeyUnresolved,
    #[error("circuit breaker admission fingerprint could not be created")]
    FingerprintUnavailable,
    #[error("circuit breaker admission failed: <redacted>")]
    StoreFailed,
    #[error("circuit_open")]
    Open,
}

impl ExecutorError {
    fn from_input_error(error: CoreError) -> Self {
        match error {
            CoreError::SecretVersionRevoked { .. } => Self::Classified(Box::new(NodeFailure::new(
                ErrorCode::SecretVersionRevoked,
                "pinned secret version is revoked",
                FailureBehavior::Pause {
                    reason: "pinned secret version is revoked".into(),
                },
            ))),
            error => Self::Failed(error.detail()),
        }
    }
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod tests;

impl resilience::RetryFailure for ExecutorError {
    fn message(&self) -> String {
        match self {
            Self::Failed(message) => message.clone(),
            Self::Panic(message) => ["internal operator panic intercepted: ", message].concat(),
            Self::Classified(failure) => failure.message.clone(),
        }
    }

    /// The text comes from an operator, so its words never decide how the engine reacts.
    fn unclassified_code(&self) -> ErrorCode {
        ErrorCode::NodeFailed
    }

    fn classified_failure(&self) -> Option<NodeFailure> {
        match self {
            Self::Classified(failure) => Some((**failure).clone()),
            _ => None,
        }
    }
}

impl From<panic::PanicPayload> for ExecutorError {
    fn from(payload: panic::PanicPayload) -> Self {
        Self::Panic(payload.0)
    }
}

pub fn prepare_input(mut input: ResolvedInput, node: Arc<NodeDefinition>) -> ResolvedInput {
    input.node = node;
    input
}

#[derive(Clone, Default)]
pub struct SecretDelivery {
    pub provider: Option<Arc<dyn SecretProvider>>,
    pub profiles: Option<Arc<dyn RuntimeProfilePort>>,
    pub binding: Option<Arc<RuntimeProfileBinding>>,
    pub limits: LimitSet,
}

pub struct OutputValidation {
    pub output_validator: Option<Arc<SchemaValidator>>,
    pub schema_mode: SchemaMode,
}

pub(crate) struct ResilienceContext<'a> {
    context: &'a NodeContext,
    node: &'a NodeDefinition,
    runtime: &'a NodeRuntime,
}

impl<'a> ResilienceContext<'a> {
    pub(crate) fn new(
        context: &'a NodeContext,
        node: &'a NodeDefinition,
        runtime: &'a NodeRuntime,
    ) -> Self {
        Self {
            context,
            node,
            runtime,
        }
    }
}

impl SecretDelivery {
    pub fn from_ports(ports: &RuntimePorts, pins: &ExecutionPins) -> Self {
        Self {
            provider: ports.secrets.clone(),
            profiles: ports.runtime_profiles.clone(),
            binding: pins.runtime_profile.clone().map(Arc::new),
            limits: ports.limits.clone(),
        }
    }

    pub fn from_provider(provider: Option<Arc<dyn SecretProvider>>) -> Self {
        Self {
            provider,
            ..Self::default()
        }
    }

    pub(crate) async fn open(
        &self,
        references: Vec<String>,
        context: &NodeContext,
    ) -> Result<SecretScope, CoreError> {
        let Some(binding) = self.binding.as_ref() else {
            let mut secrets = HashMap::with_capacity(references.len());
            for name in references {
                let provider = self.provider.as_ref().ok_or_else(|| CoreError::Message {
                    message: SecretError::Denied.to_string(),
                })?;
                let value = provider.resolve(&name).await.map_err(CoreError::from)?;
                secrets.insert(name, value);
            }
            return Ok(SecretScope::new(secrets));
        };

        ResolvedSecret::check_targets(binding, references.iter().map(String::as_str))?;
        let profiles = self
            .profiles
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "a pinned runtime profile requires a RuntimeProfilePort".into(),
            })?;
        let resolved = profiles.open_secrets(context, binding).await?;
        ResolvedSecret::bounded_scope(binding, resolved, &self.limits)
    }
}

pub async fn resolve_input_for_attempt(
    planner: &Planner,
    node: &Arc<NodeDefinition>,
    delivery: &SecretDelivery,
    cache_control: Option<&dyn CacheControlPort>,
    context: &NodeContext,
) -> Result<ResolvedInput, CoreError> {
    let snapshot = planner.execution_snapshot_for(node);
    resolve_input_for_attempt_with(planner, node, delivery, snapshot, cache_control, context).await
}

pub async fn resolve_input_for_attempt_with(
    planner: &Planner,
    node: &Arc<NodeDefinition>,
    delivery: &SecretDelivery,
    snapshot: Arc<ExecutionSnapshot>,
    cache_control: Option<&dyn CacheControlPort>,
    context: &NodeContext,
) -> Result<ResolvedInput, CoreError> {
    resolve_input_for_attempt_with_expression_functions(
        planner,
        node,
        delivery,
        snapshot,
        cache_control,
        context,
        None,
        &[],
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "This exported Runtime function keeps its established call signature; its private resolution pipeline uses a borrowed context."
)]
pub async fn resolve_input_for_attempt_with_expression_functions(
    planner: &Planner,
    node: &Arc<NodeDefinition>,
    delivery: &SecretDelivery,
    snapshot: Arc<ExecutionSnapshot>,
    cache_control: Option<&dyn CacheControlPort>,
    context: &NodeContext,
    function_port: Option<Arc<dyn ExpressionFunctionPort>>,
    recorded_results: &[ExpressionFunctionMemoEntry],
) -> Result<ResolvedInput, CoreError> {
    let references = ReferenceSet::collect_secret_refs_in_map(&node.input);
    let materialize_secrets = !references.is_empty();
    let scope = Arc::new(delivery.open(references, context).await?);
    let generation = cache_generation_for(cache_control, context, node).await?;
    let expression_started = MonotonicInstant::now();
    let input_node = if materialize_secrets {
        let mut materialized = node.as_ref().clone();
        materialized.input = materialize_node_secrets(node, &scope);
        materialized
    } else {
        node.as_ref().clone()
    };
    let input = ExpressionInputResolutionContext {
        planner,
        node: &input_node,
        snapshot: &snapshot,
        cache_generation: generation,
        context,
        port: &function_port,
        recorded_results,
    }
    .resolve()
    .await?;
    Metrics::expression_observed(expression_started.elapsed());
    let mut input = prepare_input(input, Arc::clone(node));
    input.circuit_breaker_key = resolve_circuit_breaker_key(node, &input.snapshot, context)?;
    input.secret_scope = Some(scope);
    Ok(input)
}

struct ExpressionInputResolutionContext<'a> {
    planner: &'a Planner,
    node: &'a NodeDefinition,
    snapshot: &'a Arc<ExecutionSnapshot>,
    cache_generation: i64,
    context: &'a NodeContext,
    port: &'a Option<Arc<dyn ExpressionFunctionPort>>,
    recorded_results: &'a [ExpressionFunctionMemoEntry],
}

impl ExpressionInputResolutionContext<'_> {
    async fn resolve(self) -> Result<ResolvedInput, CoreError> {
        let resolver = FunctionMemoResolver::new(
            self.planner.function_resolver_arc(),
            self.planner.function_declarations().to_vec(),
            self.port.as_ref().cloned(),
            self.recorded_results,
            !self.recorded_results.is_empty(),
        );
        for round in 0..=DEFAULT_MAX_FUNCTION_ROUNDS {
            match self.planner.resolve_input_with_function_resolver(
                self.node,
                Arc::clone(self.snapshot),
                &resolver,
                self.cache_generation,
            ) {
                Ok(mut input) => {
                    input.expression_function_results = resolver.recorded_results();
                    return Ok(input);
                }
                Err(PlannerResolutionError::Core(error)) => return Err(error),
                Err(PlannerResolutionError::Expression(error)) => {
                    return Err(PlannerResolutionError::Expression(error).into_core_error());
                }
                Err(PlannerResolutionError::FunctionsPending(calls)) => {
                    if round == DEFAULT_MAX_FUNCTION_ROUNDS {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
                        });
                    }
                    if self.port.is_none() {
                        return Err(
                            PlannerResolutionError::FunctionsPending(calls).into_core_error()
                        );
                    }
                    if resolver.is_replay() {
                        return Err(CoreError::Message {
                            message: "FLEKTOR.EXPR.FUNCTION_REPLAY_DIVERGED".into(),
                        });
                    }
                    resolver.resolve_pending(self.context, &calls).await?;
                }
            }
        }
        Err(CoreError::Message {
            message: "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
        })
    }
}

type MemoizedFunctionResult = (Option<FunctionCall>, Result<Value, FunctionFailure>);

pub(crate) struct FunctionMemoResolver {
    base: Arc<dyn FunctionResolver>,
    declarations: Vec<WorkflowFunction>,
    port: Option<Arc<dyn ExpressionFunctionPort>>,
    results: Mutex<HashMap<String, MemoizedFunctionResult>>,
    pending: Mutex<HashMap<String, FunctionCall>>,
    recorded: Vec<ExpressionFunctionMemoEntry>,
    replay: bool,
}

impl FunctionMemoResolver {
    pub(crate) fn new(
        base: Arc<dyn FunctionResolver>,
        declarations: Vec<WorkflowFunction>,
        port: Option<Arc<dyn ExpressionFunctionPort>>,
        recorded_results: &[ExpressionFunctionMemoEntry],
        replay: bool,
    ) -> Self {
        let results = recorded_results
            .iter()
            .map(|entry| (entry.call_key.clone(), (None, Ok(entry.result.clone()))))
            .collect::<HashMap<_, _>>();
        Self {
            base,
            declarations,
            port,
            results: Mutex::new(results),
            pending: Mutex::new(HashMap::new()),
            recorded: recorded_results.to_vec(),
            replay,
        }
    }

    pub(crate) fn is_replay(&self) -> bool {
        self.replay
    }

    pub(crate) fn recorded_results(&self) -> Vec<ExpressionFunctionMemoEntry> {
        let memo = self
            .results
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut entries = self.recorded.clone();
        entries.extend(
            memo.iter()
                .filter_map(|(key, (call, result))| {
                    let (Some(call), Ok(result)) = (call, result) else {
                        return None;
                    };
                    if self.recorded.iter().any(|entry| entry.call_key == *key) {
                        return None;
                    }
                    Some(ExpressionFunctionMemoEntry {
                        call_key: key.clone(),
                        name: call.name.clone(),
                        version: call.version.clone(),
                        result: result.clone(),
                    })
                })
                .collect::<Vec<_>>(),
        );
        entries.sort_by(|left, right| left.call_key.cmp(&right.call_key));
        entries
    }

    fn remote_supports(&self, call: &FunctionCall) -> bool {
        self.declarations
            .iter()
            .find(|function| {
                function.name == call.name
                    && function.version == call.version
                    && usize::from(function.args) == call.args.len()
            })
            .is_some_and(|function| {
                self.port
                    .as_ref()
                    .is_some_and(|port| port.supports(function))
            })
    }

    pub(crate) fn pending_calls(&self) -> Vec<FunctionCall> {
        let mut calls = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect::<Vec<_>>();
        calls.sort_by(|left, right| left.key.as_str().cmp(right.key.as_str()));
        calls
    }

    pub(crate) fn record_batch(
        &self,
        calls: &[FunctionCall],
        results: Vec<ExpressionFunctionResult>,
    ) -> Result<(), CoreError> {
        let mut requested = calls
            .iter()
            .map(|call| (call.key.as_str().to_owned(), call.clone()))
            .collect::<HashMap<_, _>>();
        if requested.len() != calls.len() || results.len() != calls.len() {
            return Err(invalid_expression_function_batch());
        }
        let mut memo = self
            .results
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for result in results {
            let Some(call) = requested.remove(&result.call_key) else {
                return Err(invalid_expression_function_batch());
            };
            let value = match (result.value, result.error_code) {
                (Some(value), None) => Ok(value),
                (None, Some(code)) if !code.trim().is_empty() => Err(FunctionFailure::new(code)),
                _ => return Err(invalid_expression_function_batch()),
            };
            let call_key = result.call_key;
            memo.insert(call_key.clone(), (Some(call), value));
            self.pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&call_key);
        }
        if !requested.is_empty() {
            return Err(invalid_expression_function_batch());
        }
        Ok(())
    }

    pub(crate) async fn resolve_pending(
        &self,
        context: &NodeContext,
        calls: &[FunctionCall],
    ) -> Result<(), CoreError> {
        let port = self.port.as_ref().ok_or_else(|| CoreError::Message {
            message: "FLEKTOR.EXPR.FUNCTION_UNREGISTERED".into(),
        })?;
        let requests = calls
            .iter()
            .map(|call| ExpressionFunctionInvocation {
                call_key: call.key.as_str().to_owned(),
                name: call.name.clone(),
                version: call.version.clone(),
                args: call.args.clone(),
            })
            .collect::<Vec<_>>();
        let results = TimeTimeout(
            Duration::from_millis(100),
            port.resolve_batch(context, &requests),
        )
        .await
        .map_err(|_| CoreError::Message {
            message: "FLEKTOR.EXPR.FUNCTION_TIMEOUT".into(),
        })??;
        self.record_batch(calls, results)
    }
}

impl FunctionResolver for FunctionMemoResolver {
    fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
        if let Some((_, result)) = self
            .results
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(call.key.as_str())
        {
            return match result {
                Ok(value) => FunctionAnswer::Ready(value.clone()),
                Err(failure) => FunctionAnswer::Failed(failure.clone()),
            };
        }
        if self.replay {
            return FunctionAnswer::Failed(FunctionFailure::new(
                "FLEKTOR.EXPR.FUNCTION_REPLAY_DIVERGED",
            ));
        }
        match self.base.resolve(call) {
            FunctionAnswer::Ready(value) => {
                self.results
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(
                        call.key.as_str().to_owned(),
                        (Some(call.clone()), Ok(value.clone())),
                    );
                FunctionAnswer::Ready(value)
            }
            FunctionAnswer::Failed(failure)
                if failure.code.as_deref() != Some("FUNCTION_UNREGISTERED") =>
            {
                FunctionAnswer::Failed(failure)
            }
            FunctionAnswer::Failed(_) | FunctionAnswer::Missing if self.remote_supports(call) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(call.key.as_str().to_owned(), call.clone());
                FunctionAnswer::Missing
            }
            answer => answer,
        }
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        self.base.supports(function)
            || self
                .port
                .as_ref()
                .is_some_and(|port| port.supports(function))
    }

    fn recorded_results(&self) -> Vec<ExpressionFunctionMemoEntry> {
        FunctionMemoResolver::recorded_results(self)
    }
}

async fn resolve_workflow_call_output_map(
    context: &NodeContext,
    output_map: &JsonMap,
    input: &ResolvedInput,
    mut outcome: RunOutcome,
    runtime: &NodeRuntime,
    function_resolver: Option<Arc<dyn FunctionResolver>>,
) -> Result<(RunOutcome, Vec<ExpressionFunctionMemoEntry>), ExecutorError> {
    let output = match &mut outcome {
        RunOutcome::Complete(output) | RunOutcome::CompleteWithState { output, .. } => output,
        _ => return Ok((outcome, Vec::new())),
    };
    let port = runtime
        .ports
        .connector::<ExpressionFunctionConnectorKey>()
        .ok();
    let base = function_resolver.unwrap_or_else(|| Arc::new(UnregisteredFunctionResolver));
    let resolver = FunctionMemoResolver::new(
        base,
        input.expression_function_declarations.clone(),
        port.clone(),
        &[],
        false,
    );
    let child_values = output.values.clone();
    for round in 0..=DEFAULT_MAX_FUNCTION_ROUNDS {
        match WorkflowCall::evaluate_output_map(
            child_values.clone(),
            output_map,
            input,
            context,
            &resolver,
        ) {
            Ok(values) => {
                output.values = values;
                return Ok((outcome, resolver.recorded_results()));
            }
            Err(ExprError::FunctionsPending(calls)) => {
                if round == DEFAULT_MAX_FUNCTION_ROUNDS {
                    return Err(ExecutorError::Failed(
                        "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
                    ));
                }
                resolver
                    .resolve_pending(context, &calls)
                    .await
                    .map_err(ExecutorError::from_input_error)?;
            }
            Err(error) => {
                let diagnostic = error.code();
                return Err(ExecutorError::Failed(format!(
                    "WORKFLOW_CALL output.map: {}",
                    diagnostic.as_str()
                )));
            }
        }
    }
    Err(ExecutorError::Failed(
        "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
    ))
}

fn invalid_expression_function_batch() -> CoreError {
    CoreError::InvalidCommand {
        reason: "expression function bridge returned an invalid batch response".into(),
    }
}

pub(super) fn resolve_circuit_breaker_key(
    node: &NodeDefinition,
    snapshot: &ExecutionSnapshot,
    context: &NodeContext,
) -> Result<Option<String>, CoreError> {
    let Some(policy) = node.policies.circuit_breaker.as_ref() else {
        return Ok(None);
    };
    let Some(raw) = policy.key.as_ref() else {
        return Ok(None);
    };
    if !ReferenceSet::collect_secret_refs(raw).is_empty() {
        return Err(CoreError::InvalidCommand {
            reason: "circuit breaker key must not reference secrets".into(),
        });
    }
    let outputs = snapshot
        .node_outputs
        .iter()
        .map(|(name, value)| (name.clone(), Value::Object(value.clone())))
        .collect::<HashMap<_, _>>();
    let event = Value::Object(snapshot.event.as_ref().clone());
    let context_value = Value::Object(snapshot.context.as_ref().clone());
    let errors = HashMap::new();
    let statuses = HashMap::<String, String>::new();
    let consts = JsonMap::new();
    let environment = Env {
        event: &event,
        context: &context_value,
        outputs: &outputs,
        errors: &errors,
        statuses: &statuses,
        secrets: SecretMode::Deny,
        cache_generation: 0,
        variables: &snapshot.variables,
        config: &snapshot.config,
        consts: &consts,
        execution: &context.execution,
        item: None,
        accumulator: None,
        current_output: None,
        strict_null_comparisons: snapshot.strict_null_comparisons,
        ..Env::empty()
    };
    let value = ExpressionResolver::resolve_owned(raw, &environment).map_err(|_error| {
        CoreError::InvalidCommand {
            reason: format!("invalid circuit breaker key: {error}", error = "<redacted>"),
        }
    })?;
    if value.is_null() {
        return Err(CoreError::InvalidCommand {
            reason: "circuit breaker key must not resolve to null".into(),
        });
    }
    let canonical = JsonValue::canonicalize_json(&value);
    let bytes = serde_json::to_vec(&canonical).map_err(|_error| CoreError::InvalidCommand {
        reason: format!("invalid circuit breaker key: {error}", error = "<redacted>"),
    })?;
    if bytes.len() > 256 {
        return Err(CoreError::InvalidCommand {
            reason: "circuit breaker key exceeds 256 bytes".into(),
        });
    }
    let digest = Sha256::digest(&bytes);
    Ok(Some(format!("v1:{}", hex::encode(digest))))
}

async fn cache_generation_for(
    cache_control: Option<&dyn CacheControlPort>,
    context: &NodeContext,
    node: &NodeDefinition,
) -> Result<i64, CoreError> {
    let Some(port) = cache_control else {
        return Ok(0);
    };
    let Some(contract) = node.cache.as_ref() else {
        return Ok(0);
    };
    let key = contract.generation_key.trim();
    if key.is_empty() {
        return Ok(0);
    }
    port.generation(context, key).await
}

/// Replaces the secret references of a node input, except those of the steps that it declares.
///
/// Each step receives its secrets when it runs, so a control node never stores them.
pub(super) fn materialize_node_secrets(node: &NodeDefinition, scope: &SecretScope) -> JsonMap {
    let steps = node.operation.nested_step_fields();
    node.input
        .iter()
        .map(|(key, value)| {
            let value = if steps.contains(&key.as_str()) {
                value.clone()
            } else {
                materialize_secret_value(value, scope)
            };
            (key.clone(), value)
        })
        .collect()
}

fn materialize_secret_value(value: &Value, scope: &SecretScope) -> Value {
    match value {
        Value::String(text) => {
            if let Some(name) = text.trim().strip_prefix("@secret.")
                && let Some(secret) = scope.get(name)
            {
                return Value::String(secret.expose().to_string());
            }
            value.clone()
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| materialize_secret_value(item, scope))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, child)| (key.clone(), materialize_secret_value(child, scope)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

pub fn lookup_factory(
    registry: &dyn Registry,
    node: &NodeDefinition,
) -> Result<NodeFactory, CoreError> {
    if node.is_remote() {
        let node = node.clone();
        return Ok(Arc::new(move || Box::new(RemoteNode::new(node.clone()))));
    }
    if node.operation.is_control_node() {
        return Ok(control::factory(node.clone()));
    }
    let kind = RuntimePortSet::effective_kind(node);
    if let Some(factory) = registry.lookup(&kind) {
        return Ok(factory);
    }
    Err(CoreError::OperatorUnavailable {
        kind: kind.to_string(),
    })
}

struct RemoteNode {
    spec: NodeDefinition,
}

impl RemoteNode {
    fn new(spec: NodeDefinition) -> Self {
        Self { spec }
    }
}

#[async_trait::async_trait]
impl NodeOperator for RemoteNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        let activation = runtime
            .ports
            .connector::<GraphNodeActivationConnectorKey>()
            .map_err(|error| Error::Message(error.to_string()))?;
        let workflow_digest = context
            .execution
            .metadata
            .get("__flektor_workflow_digest")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Error::Message("remote graph node is missing workflow digest".into()))?;
        let deployment_pin = context
            .execution
            .metadata
            .get("__flektor_deployment_pin")
            .cloned()
            .map(serde_json::from_value::<RolloutDecision>)
            .transpose()
            .map_err(|_| Error::Message("remote graph node deployment pin is invalid".into()))?;
        let task = GraphNodeTask {
            kind: GRAPH_NODE_CONTRACT_KIND.into(),
            workflow_id: context.execution.workflow_id.clone(),
            workflow_version: context.execution.version.clone(),
            workflow_digest: workflow_digest.into(),
            execution_id: context.execution.execution.execution_id.to_string(),
            run_id: context.execution.execution.run_id.to_string(),
            node_id: self.spec.id.clone(),
            node_digest: DocumentHash::node_fingerprint(&self.spec)
                .map_err(|error| Error::Message(format!("encode remote node digest: {error}")))?,
            operation: match &self.spec.operation {
                Operation::Mapping => "core.mapping".into(),
                Operation::Custom(operation) => operation.clone(),
                operation => operation.kind().into(),
            },
            input: Value::Object(input.values),
            attempt: context.execution.attempt.max(1) as u32,
            deadline_at: context
                .execution
                .deadline_at
                .map(|value| value.timestamp_millis()),
            required_capabilities: Default::default(),
        };
        let mut request = GraphNodeActivationRequest::from_dispatch(
            task.clone(),
            self.spec.dispatch.as_ref(),
            self.spec.placement.as_ref(),
        )
        .map_err(|error| Error::Message(error.detail()))?;
        if let Some(deadline_at) = task.deadline_at {
            request.deadline_ms = deadline_at
                .saturating_sub(context.now().timestamp_millis())
                .max(1) as u64;
        }
        let response = activation
            .activate_with_deployment_pin(request.clone(), deployment_pin)
            .await
            .map_err(|error| Error::Message(error.detail()))?;
        response
            .result
            .validate_for(&request.task, &request.activation_id, response.result.fence)
            .map_err(|error| Error::Message(error.detail()))?;
        let values = output_map(response.result).map_err(|error| Error::Message(error.detail()))?;
        Ok(RunOutcome::complete(values))
    }
}

pub async fn execute_with_resilience(
    context: &NodeContext,
    factory: NodeFactory,
    node: &NodeDefinition,
    input: ResolvedInput,
    runtime: &NodeRuntime,
) -> (RunOutcome, AttemptResult, Option<String>) {
    let admission =
        match admit_circuit_breaker(context, node, runtime, input.circuit_breaker_key.as_deref())
            .await
        {
            Ok(admission) => admission,
            Err(error) => {
                return (
                    RunOutcome::Complete(Output::default()),
                    AttemptResult::default(),
                    Some(error.to_string()),
                );
            }
        };
    let mut policy = resilience::policy_from_node(node);
    policy.allow_terminate = runtime.allow_node_terminate;
    let hermetic = node.hermetic;
    let node_type = RuntimePortSet::effective_kind(node);
    let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
    let run = resilience::run_with_inputs_on_platform(
        platform,
        context,
        policy,
        node.effective_timeout_ms(),
        RetryInputs {
            strict_null_comparisons: input.snapshot.strict_null_comparisons,
            ..RetryInputs::default()
        },
        |node_context| {
            let factory = factory.clone();
            let input = input.clone();
            let runtime = runtime.clone();
            let node_type = node_type.clone();
            async move {
                let node_context = node_context.with_hermetic(hermetic);
                let node_context = runtime
                    .context_with_tools(&node_context)
                    .await
                    .map_err(|error| ExecutorError::Failed(error.detail()))?;
                let secret_scope = input.secret_scope.clone();
                let outcome = guarded::<_, RunOutcome, ExecutorError>(async move {
                    let node = factory();
                    node.validate()
                        .map_err(|err| ExecutorError::Failed(err.detail()))?;
                    node.run(&node_context, input, &runtime)
                        .await
                        .map_err(|err| match err {
                            Error::Classified(failure) => ExecutorError::Classified(failure),
                            other => ExecutorError::Failed(other.detail()),
                        })
                })
                .await;

                let outcome = redact_attempt_result(outcome, secret_scope.as_deref());
                if let Err(ExecutorError::Panic(_)) = &outcome {
                    Metrics::node_panic(&node_type);
                }
                outcome
            }
        },
    );
    let (outcome, attempts, mut run_err) = run.await;
    if let Some(slot) = &context.executor_slot {
        slot.ensure_held().await;
    }
    record_circuit_breaker(context, admission, run_err.is_none(), &mut run_err).await;
    (outcome, attempts, run_err)
}

struct NodeExecutionStage(MonotonicInstant);

impl NodeExecutionStage {
    fn start(platform: &dyn ExecutionPlatform) -> Self {
        Self(platform.monotonic_now())
    }
}

impl Drop for NodeExecutionStage {
    fn drop(&mut self) {
        Metrics::node_execution_observed(self.0.elapsed());
    }
}

#[allow(
    dead_code,
    reason = "The SDK assembly exposes this helper to embedded-host node tests."
)]
pub async fn execute_with_resilience_resolving<R, RFut>(
    context: &NodeContext,
    factory: NodeFactory,
    node: &NodeDefinition,
    runtime: &NodeRuntime,
    output_validator: Option<Arc<SchemaValidator>>,
    schema_mode: SchemaMode,
    mut resolve_input: R,
) -> (RunOutcome, AttemptResult, Option<String>)
where
    R: FnMut() -> RFut,
    RFut: Future<Output = Result<ResolvedInput, CoreError>>,
{
    let operation = ResilienceContext::new(context, node, runtime);
    execute_with_resilience_resolving_with_inputs(
        &operation,
        factory,
        OutputValidation {
            output_validator,
            schema_mode,
        },
        RetryInputs::default(),
        move |_| resolve_input(),
    )
    .await
}

pub(crate) async fn execute_with_resilience_resolving_with_inputs<R, RFut>(
    operation: &ResilienceContext<'_>,
    factory: NodeFactory,
    validation: OutputValidation,
    retry_inputs: RetryInputs,
    resolve_input: R,
) -> (RunOutcome, AttemptResult, Option<String>)
where
    R: FnMut(i32) -> RFut,
    RFut: Future<Output = Result<ResolvedInput, CoreError>>,
{
    let (outcome, attempt, error, _) = execute_with_resilience_resolving_with_functions(
        operation,
        factory,
        validation,
        retry_inputs,
        None,
        resolve_input,
    )
    .await;
    (outcome, attempt, error)
}

pub(crate) async fn execute_with_resilience_resolving_with_functions<R, RFut>(
    operation: &ResilienceContext<'_>,
    factory: NodeFactory,
    validation: OutputValidation,
    retry_inputs: RetryInputs,
    function_resolver: Option<Arc<dyn FunctionResolver>>,
    mut resolve_input: R,
) -> (
    RunOutcome,
    AttemptResult,
    Option<String>,
    Vec<ExpressionFunctionMemoEntry>,
)
where
    R: FnMut(i32) -> RFut,
    RFut: Future<Output = Result<ResolvedInput, CoreError>>,
{
    let context = operation.context;
    let node = operation.node;
    let runtime = operation.runtime;
    let OutputValidation {
        output_validator,
        schema_mode,
    } = validation;
    let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
    let _stage = NodeExecutionStage::start(platform);
    let first_attempt = retry_inputs.initial_attempt.max(0).saturating_add(1);
    let initial_input = if node.policies.circuit_breaker.is_some() {
        match resolve_input(first_attempt).await {
            Ok(input) => Some(input),
            Err(error) => {
                return (
                    RunOutcome::Complete(Output::default()),
                    AttemptResult::default(),
                    Some(error.detail()),
                    Vec::new(),
                );
            }
        }
    } else {
        None
    };
    let admission = match admit_circuit_breaker(
        context,
        node,
        runtime,
        initial_input
            .as_ref()
            .and_then(|input| input.circuit_breaker_key.as_deref()),
    )
    .await
    {
        Ok(admission) => admission,
        Err(error) => {
            return (
                RunOutcome::Complete(Output::default()),
                AttemptResult::default(),
                Some(error.to_string()),
                Vec::new(),
            );
        }
    };
    let mut policy = resilience::policy_from_node(node);
    policy.allow_terminate = runtime.allow_node_terminate;
    let hermetic = node.hermetic;
    let node_type = RuntimePortSet::effective_kind(node);
    let cache_node = node.clone();
    let mut initial_input = initial_input;
    let cache_records = Arc::new(SyncMutex::new(HashMap::<i32, NodeCacheRecord>::new()));
    let cache_records_for_run = Arc::clone(&cache_records);
    let output_function_results = Arc::new(Mutex::new(Vec::new()));
    let output_function_results_for_run = Arc::clone(&output_function_results);
    let run = Box::pin(resilience::run_with_inputs_on_platform(
        platform,
        context,
        policy,
        node.effective_timeout_ms(),
        retry_inputs,
        move |node_context| {
            let factory = factory.clone();
            let cache_node = cache_node.clone();
            let runtime = runtime.clone();
            let node_type = node_type.clone();
            let output_validator = output_validator.clone();
            let function_resolver = function_resolver.clone();
            let cache_records = Arc::clone(&cache_records_for_run);
            let output_function_results = Arc::clone(&output_function_results_for_run);
            let input = Box::pin(match initial_input.take() {
                Some(input) => Either::Left(ready(Ok(input))),
                None => Either::Right(resolve_input(node_context.execution.attempt as i32)),
            });
            Box::pin(async move {
                output_function_results
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clear();
                let node_context = node_context.with_hermetic(hermetic);
                let context_started = MonotonicInstant::now();
                let node_context = runtime
                    .context_with_tools(&node_context)
                    .await
                    .map_err(|error| ExecutorError::Failed(error.detail()))?;
                Metrics::node_context_observed(context_started.elapsed());
                let input_started = MonotonicInstant::now();
                let input = input.await.map_err(ExecutorError::from_input_error)?;
                let output_map = (cache_node.operation == Operation::WorkflowCall)
                    .then(|| {
                        input
                            .values
                            .get("output")
                            .and_then(Value::as_object)
                            .and_then(|output| output.get("map"))
                            .and_then(Value::as_object)
                            .cloned()
                    })
                    .flatten();
                let output_input = output_map.as_ref().map(|_| input.clone());
                Metrics::input_resolution_observed(input_started.elapsed());
                let secret_scope = input.secret_scope.clone();
                let operator_started = MonotonicInstant::now();
                let cache_output_validator = output_validator.clone();
                let outcome = guarded::<_, RunOutcome, ExecutorError>(async move {
                    let operator = factory();
                    operator
                        .validate()
                        .map_err(|err| ExecutorError::Failed(err.detail()))?;
                    let (mut outcome, cache_record) = cache_policy::run(
                        &node_context,
                        &cache_node,
                        input,
                        &runtime,
                        operator,
                        cache_output_validator.as_deref(),
                        schema_mode,
                    )
                    .await?;
                    if let (Some(output_map), Some(output_input)) =
                        (output_map.as_ref(), output_input.as_ref())
                    {
                        let (mapped_outcome, function_results) = resolve_workflow_call_output_map(
                            &node_context,
                            output_map,
                            output_input,
                            outcome,
                            &runtime,
                            function_resolver.clone(),
                        )
                        .await?;
                        outcome = mapped_outcome;
                        *output_function_results
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = function_results;
                    }
                    if let Some(cache_record) = cache_record {
                        cache_records
                            .lock()
                            .await
                            .insert(node_context.execution.attempt as i32, cache_record);
                    }
                    Ok(outcome)
                })
                .await;
                Metrics::operator_run_observed(operator_started.elapsed());
                let outcome = redact_attempt_result(outcome, secret_scope.as_deref());
                let outcome = match (output_validator, outcome) {
                    (Some(validator), Ok(RunOutcome::Complete(output))) => validator
                        .validate_with_mode(&Value::Object(output.values.clone()), schema_mode)
                        .map(|()| RunOutcome::Complete(output))
                        .map_err(|violation| {
                            ExecutorError::Classified(Box::new(output_schema_failure(violation)))
                        }),
                    (
                        Some(validator),
                        Ok(RunOutcome::CompleteWithState {
                            output,
                            state_mutation,
                        }),
                    ) => validator
                        .validate_with_mode(&Value::Object(output.values.clone()), schema_mode)
                        .map(|()| RunOutcome::CompleteWithState {
                            output,
                            state_mutation,
                        })
                        .map_err(|violation| {
                            ExecutorError::Classified(Box::new(output_schema_failure(violation)))
                        }),
                    (_, outcome) => outcome,
                };
                if let Err(ExecutorError::Panic(_)) = &outcome {
                    Metrics::node_panic(&node_type);
                }
                outcome
            })
        },
    ));
    let (outcome, mut attempts, mut run_err) = run.await;
    let cache_records = MemTake(&mut *cache_records.lock().await);
    for attempt in &mut attempts.history {
        if let Some(cache_record) = cache_records.get(&attempt.attempt) {
            attempt.cache = Some(cache_record.clone());
            if cache_record.result == NodeCacheResult::Hit {
                attempt.source = Some("cache".into());
            }
        }
    }
    if let Some(slot) = &context.executor_slot {
        slot.ensure_held().await;
    }
    record_circuit_breaker(context, admission, run_err.is_none(), &mut run_err).await;
    let output_function_results = output_function_results
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    (outcome, attempts, run_err, output_function_results)
}

fn output_schema_failure(violation: SchemaViolation) -> NodeFailure {
    NodeFailure::new(
        ErrorCode::OutputSchemaViolation,
        format!(
            "output schema violation at {}: {}",
            if violation.pointer.is_empty() {
                "/"
            } else {
                violation.pointer.as_str()
            },
            violation.rule
        ),
        FailureBehavior::retry(),
    )
    .with_details(JsonMap::from_iter([
        ("pointer".into(), Value::String(violation.pointer)),
        ("rule".into(), Value::String(violation.rule.into())),
        ("detail".into(), Value::String(violation.detail)),
    ]))
}

fn redact_attempt_result(
    result: Result<RunOutcome, ExecutorError>,
    scope: Option<&SecretScope>,
) -> Result<RunOutcome, ExecutorError> {
    let Some(scope) = scope else {
        return result;
    };
    match result {
        Ok(RunOutcome::ContinueAsNew(request)) => Ok(RunOutcome::ContinueAsNew(
            redact_serializable(&request, scope)?,
        )),
        Ok(RunOutcome::Complete(mut output)) => {
            redact_output(&mut output, scope);
            Ok(RunOutcome::Complete(output))
        }
        Ok(RunOutcome::CompleteWithState {
            mut output,
            state_mutation,
        }) => {
            redact_output(&mut output, scope);
            let state_mutation = redact_serializable(&state_mutation, scope)?;
            Ok(RunOutcome::CompleteWithState {
                output,
                state_mutation,
            })
        }
        Ok(RunOutcome::Suspend(request)) => {
            Ok(RunOutcome::Suspend(redact_suspend_request(request, scope)))
        }
        Ok(RunOutcome::SuspendWithExtensionState {
            request,
            mut state_patch,
        }) => {
            for patch in state_patch.values_mut() {
                patch.set = redact_json_map(&patch.set, scope);
            }
            Ok(RunOutcome::SuspendWithExtensionState {
                request: redact_suspend_request(request, scope),
                state_patch,
            })
        }
        Ok(RunOutcome::Control(request)) => {
            Ok(RunOutcome::Control(redact_serializable(&request, scope)?))
        }
        Err(error) => Err(redact_executor_error(error, scope)),
    }
}

fn redact_suspend_request(request: SuspendRequest, scope: &SecretScope) -> SuspendRequest {
    match request {
        SuspendRequest::Timer { duration } => SuspendRequest::Timer { duration },
        SuspendRequest::WorkflowCallPoll {
            duration,
            child_execution,
        } => SuspendRequest::WorkflowCallPoll {
            duration,
            child_execution,
        },
        SuspendRequest::Retry {
            duration,
            deadline_at,
        } => SuspendRequest::Retry {
            duration,
            deadline_at,
        },
        SuspendRequest::Repeat {
            duration,
            iteration,
            next_at,
        } => SuspendRequest::Repeat {
            duration,
            iteration,
            next_at,
        },
        SuspendRequest::Event {
            event_name,
            correlation_key,
            timeout,
            match_expression,
            on_timeout,
        } => SuspendRequest::Event {
            event_name: scope.redact_text(&event_name),
            correlation_key: scope.redact_text(&correlation_key),
            timeout,
            match_expression,
            on_timeout,
        },
        SuspendRequest::ExternalSignal {
            topic,
            correlation_key,
            timeout,
            match_expression,
            on_timeout,
        } => SuspendRequest::ExternalSignal {
            topic: scope.redact_text(&topic),
            correlation_key: scope.redact_text(&correlation_key),
            timeout,
            match_expression,
            on_timeout,
        },
        SuspendRequest::Promise { promise, timeout } => {
            SuspendRequest::Promise { promise, timeout }
        }
        SuspendRequest::PromiseComposition {
            composition,
            timeout,
        } => SuspendRequest::PromiseComposition {
            composition,
            timeout,
        },
        SuspendRequest::Lock {
            lock_key,
            wait_id,
            timeout,
        } => SuspendRequest::Lock {
            lock_key,
            wait_id,
            timeout,
        },
        SuspendRequest::Control {
            control_id,
            parent_node,
        } => SuspendRequest::Control {
            control_id,
            parent_node,
        },

        SuspendRequest::HumanTask {
            task_id,
            form_fingerprint,
            deadline,
        } => SuspendRequest::HumanTask {
            task_id: scope.redact_text(&task_id),
            form_fingerprint,
            deadline,
        },
    }
}

fn redact_output(output: &mut Output, scope: &SecretScope) {
    output.values = redact_json_map(&output.values, scope);
    output.variables.set = redact_json_map(&output.variables.set, scope);
    for patch in output.extension_state.values_mut() {
        patch.set = redact_json_map(&patch.set, scope);
    }
}

fn redact_json_map(value: &JsonMap, scope: &SecretScope) -> JsonMap {
    match scope.redact_value(&Value::Object(value.clone())) {
        Value::Object(value) => value,
        _ => JsonMap::new(),
    }
}

fn redact_serializable<T>(value: &T, scope: &SecretScope) -> Result<T, ExecutorError>
where
    T: serde::Serialize + DeDeserializeOwned,
{
    let encoded = serde_json::to_value(value).map_err(|_| {
        ExecutorError::Failed("sensitive result could not be serialized safely".into())
    })?;
    serde_json::from_value(scope.redact_value(&encoded))
        .map_err(|_| ExecutorError::Failed("sensitive result could not be restored safely".into()))
}

fn redact_executor_error(error: ExecutorError, scope: &SecretScope) -> ExecutorError {
    match error {
        ExecutorError::Failed(message) => ExecutorError::Failed(scope.redact_text(&message)),
        ExecutorError::Panic(message) => ExecutorError::Panic(scope.redact_text(&message)),
        ExecutorError::Classified(failure) => match redact_serializable(&*failure, scope) {
            Ok(failure) => ExecutorError::Classified(Box::new(failure)),
            Err(_) => ExecutorError::Failed(
                "sensitive classified failure could not be serialized safely".into(),
            ),
        },
    }
}

struct CircuitBreakerAdmission {
    store: Arc<dyn CircuitBreakerStore>,
    key: String,
    policy: CircuitBreakerPolicy,
}

async fn admit_circuit_breaker(
    context: &NodeContext,
    node: &NodeDefinition,
    runtime: &NodeRuntime,
    resolved_key: Option<&str>,
) -> Result<Option<CircuitBreakerAdmission>, CircuitBreakerAdmissionError> {
    let Some(policy) = node.policies.circuit_breaker.clone() else {
        return Ok(None);
    };
    policy.validate()?;
    let store = runtime
        .ports
        .circuit_breaker
        .clone()
        .ok_or(CircuitBreakerAdmissionError::StoreRequired)?;
    if policy.key.is_some() && resolved_key.is_none() {
        return Err(CircuitBreakerAdmissionError::KeyUnresolved);
    }
    let workflow = if runtime.workflow_id.trim().is_empty() {
        "workflow"
    } else {
        runtime.workflow_id.trim()
    };
    let key = match resolved_key {
        Some(scope_key) => format!("{workflow}:{}:{scope_key}", policy.group.trim()),
        None => format!("{workflow}:{}", policy.group.trim()),
    };
    let fingerprint = circuit_breaker_fingerprint(&key, &policy)
        .map_err(|_error| CircuitBreakerAdmissionError::FingerprintUnavailable)?;
    let allowed = store
        .allow_for_invocation(context, &key, &policy, &fingerprint)
        .await
        .map_err(|_error| CircuitBreakerAdmissionError::StoreFailed)?;
    if !allowed {
        return Err(CircuitBreakerAdmissionError::Open);
    }
    Ok(Some(CircuitBreakerAdmission { store, key, policy }))
}

fn circuit_breaker_fingerprint(
    key: &str,
    policy: &CircuitBreakerPolicy,
) -> Result<String, CoreError> {
    let encoded_policy = serde_json::to_value(policy).map_err(|_| CoreError::InvalidCommand {
        reason: "circuit breaker policy is invalid".into(),
    })?;
    let canonical_policy = JsonValue::canonicalize_json(&encoded_policy);
    let policy_bytes =
        serde_json::to_vec(&canonical_policy).map_err(|_| CoreError::InvalidCommand {
            reason: "circuit breaker policy is invalid".into(),
        })?;
    let mut digest = Sha256::new();
    digest.update(b"flektor:circuit-breaker-admission:v1");
    digest.update((key.len() as u64).to_be_bytes());
    digest.update(key.as_bytes());
    digest.update((policy_bytes.len() as u64).to_be_bytes());
    digest.update(policy_bytes);
    Ok(format!("sha256:{}", hex::encode(digest.finalize())))
}

async fn record_circuit_breaker(
    context: &NodeContext,
    admission: Option<CircuitBreakerAdmission>,
    success: bool,
    run_err: &mut Option<String>,
) {
    let Some(admission) = admission else {
        return;
    };
    if let Err(error) = admission
        .store
        .record(context, &admission.key, success, &admission.policy)
        .await
        && run_err.is_none()
    {
        *run_err = Some(format!("circuit breaker record failed: {error}"));
    }
}

pub fn node_resource(input: &JsonMap) -> Result<Option<String>, CoreError> {
    JsonOps::resource_name(input)
}

#[cfg(any(test, feature = "protocol"))]
pub const TEST_NODE_DEFAULT_TIMEOUT_MS: i32 = 30_000;

#[cfg(any(test, feature = "protocol"))]
pub const TEST_NODE_MAX_TIMEOUT_MS: i32 = 120_000;

#[cfg(any(test, feature = "protocol"))]
pub const TEST_NODE_UNSUPPORTED_KINDS: [&str; 19] = [
    "WAIT_EVENT",
    "WORKFLOW_CALL",
    "END",
    "DELAY",
    "SET",
    "STATE",
    "LOCK",
    "SIGNAL",
    "PROMISE",
    "FOR_EACH",
    "WHILE",
    "TRY",
    "CONTINUE_AS_NEW",
    "HUMAN_TASK",
    "MATCH",
    "BATCH",
    "PATCH",
    "WAIT_CALLBACK",
    "PUBLISH_EVENT",
];

#[cfg(any(test, feature = "protocol"))]
#[derive(Debug, Clone, PartialEq)]
pub struct TestNodeOptions {
    pub honor_retry_policy: bool,

    pub max_timeout_ms: i32,
}

#[cfg(any(test, feature = "protocol"))]
impl Default for TestNodeOptions {
    fn default() -> Self {
        Self {
            honor_retry_policy: false,
            max_timeout_ms: TEST_NODE_DEFAULT_TIMEOUT_MS,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Default)]
pub struct TestNodeResult {
    pub node_id: String,
    pub kind: String,
    pub status: NodeStatus,
    pub attempt: i32,
    pub max_attempts: i32,
    pub resolved_input: JsonMap,
    pub output: JsonMap,
    pub error_message: String,
}

#[cfg(any(test, feature = "protocol"))]
pub fn prepare_test_node(
    node: &NodeDefinition,
    options: &TestNodeOptions,
) -> Result<NodeDefinition, CoreError> {
    let kind = RuntimePortSet::effective_kind(node);
    if kind.trim().is_empty() {
        return Err(CoreError::Message {
            message: "node kind is required".into(),
        });
    }
    if TEST_NODE_UNSUPPORTED_KINDS.contains(&kind.as_ref()) {
        return Err(CoreError::Message {
            message: format!("node kind \"{kind}\" is not supported for test-node"),
        });
    }

    let mut prepared = node.clone();

    if options.honor_retry_policy {
        let declared = resilience::policy_from_node(&prepared);
        if declared.max_attempts < 1 {
            prepared.policies.retries = None;
        }
    } else {
        prepared.policies.retries = Some(RetryPolicy {
            max_attempts: 1,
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
    }

    let ceiling = match options.max_timeout_ms {
        t if t <= 0 => TEST_NODE_DEFAULT_TIMEOUT_MS,
        t if t > TEST_NODE_MAX_TIMEOUT_MS => TEST_NODE_MAX_TIMEOUT_MS,
        t => t,
    };

    if prepared.effective_timeout_ms() <= 0 || prepared.effective_timeout_ms() > ceiling {
        prepared.policies.timeout = Some(ceiling as u64);
    }

    Ok(prepared)
}

#[cfg(test)]
pub async fn run_test_node(
    context: &NodeContext,
    registry: &dyn Registry,
    node: &NodeDefinition,
    resolved_input: JsonMap,
    options: &TestNodeOptions,
    runtime: &NodeRuntime,
) -> Result<TestNodeResult, CoreError> {
    let mut prepared = prepare_test_node(node, options)?;

    prepared.input = resolved_input;

    let factory = lookup_factory(registry, &prepared)?;

    let prepared = Arc::new(prepared);

    let input = ResolvedInput {
        values: prepared.input.clone(),
        node: Arc::clone(&prepared),
        ..Default::default()
    };

    let (outcome, attempts, error) =
        execute_with_resilience(context, factory, &prepared, input, runtime).await;

    let (status, output, error_message) = match (error, outcome) {
        (Some(message), _) => (NodeStatus::Failed, JsonMap::new(), message),
        (None, RunOutcome::Complete(output) | RunOutcome::CompleteWithState { output, .. }) => {
            (NodeStatus::Succeeded, output.values, String::new())
        }
        (None, RunOutcome::ContinueAsNew(_)) => (
            NodeStatus::Succeeded,
            JsonMap::new(),
            "continue_as_new requires a workflow runtime".to_string(),
        ),
        (None, RunOutcome::Suspend(_) | RunOutcome::SuspendWithExtensionState { .. }) => {
            (NodeStatus::Waiting, JsonMap::new(), String::new())
        }
        (None, RunOutcome::Control(_)) => (
            NodeStatus::Waiting,
            JsonMap::new(),
            "control outcome requires the durable runtime".to_string(),
        ),
    };

    let node_id = prepared.id.clone();
    let kind = RuntimePortSet::effective_kind(&prepared).into_owned();

    let final_input = Arc::try_unwrap(prepared).map_or_else(|p| p.input.clone(), |p| p.input);

    Ok(TestNodeResult {
        node_id,
        kind,
        status,
        attempt: attempts.attempt,
        max_attempts: attempts.max_attempts,
        resolved_input: final_input,
        output,
        error_message,
    })
}
