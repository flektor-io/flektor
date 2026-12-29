use super::{
    EmbeddedControlHost, NodeTestSession, ResultSessionKey, conversion, result_session_key,
};
use crate::application::plan::Options;
use crate::application::plan::Planner;
use crate::application::validate::contains_secret_reference;
use crate::application::validate::{ValidatedDocument, WorkflowDocumentIntoValidatedExt};
use crate::contracts::ports::{
    AuthorizationPermission, NodeFactory, NodeRuntime, RuntimePortSet, RuntimePorts,
};
use crate::core_runtime::internal::retry::AttemptResult;
use crate::core_runtime::internal::{
    SecretDelivery, TEST_NODE_DEFAULT_TIMEOUT_MS, TEST_NODE_MAX_TIMEOUT_MS,
    TEST_NODE_UNSUPPORTED_KINDS, TestNodeOptions, execute_with_resilience_resolving,
    lookup_factory, prepare_test_node, redaction, resolve_input_for_attempt,
};
use crate::domain::context::{
    ExecutionContext, ExecutionRef as CoreExecutionRef, NodeContext, ProductScope,
};
use crate::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use crate::domain::node::{NodeDefinition, RunOutcome};
use crate::domain::state::ExecutionPins;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{SchemaMode, WorkflowDocument};
use crate::engine_core::internal::{
    ControlScope, ExecutionControlRequest, FlektorRuntime, RemoteControlAction,
};
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use crate::protocol_impl::node_test::DraftRevisionError;
use chrono::{Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt::Display as FmtDisplay;
use std::sync::atomic::AtomicBool as SyncAtomicAtomicBool;
use std::sync::atomic::Ordering as SyncAtomicOrdering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration as TimeDuration;
use std::time::Instant;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::Notify as SyncNotify;
use tokio::sync::RwLock as SyncRwLock;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;
use tokio_util::sync::CancellationToken;

const NODE_TEST_RESULT_RETENTION: TimeDuration = TimeDuration::from_secs(60);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeTestResult {
    pub node_id: String,
    pub operation: String,
    pub status: String,
    pub resolved_input: JsonMap,
    pub output: JsonMap,
    pub attempts: u32,
    pub duration_ms: u64,
    pub error: Option<FlektorError>,
    pub redacted_fields: Vec<String>,
}

struct PreparedNodeTest {
    request_id: String,
    draft_id: String,
    expected_revision: i64,
    node: NodeDefinition,
    document: ValidatedDocument,
    planner: Planner,
    product_scope: ProductScope,
    runtime: NodeRuntime,
    factory: NodeFactory,
    ports: RuntimePorts,
    timeout_ms: u64,
    use_node_policy: bool,
}

struct NodeTestFixtures {
    event: JsonMap,
    context: JsonMap,
    config: JsonMap,
    variables: JsonMap,
    upstream_outputs: JsonMap,
}

struct NodeTestPreparation<'a> {
    runtime: &'a Arc<SyncRwLock<FlektorRuntime>>,
    scope: &'a ControlScope,
    request: &'a pb::StartNodeTestRequest,
    document: WorkflowDocument,
    fixtures: NodeTestFixtures,
    timeout_ms: u64,
}

pub(super) async fn start_node_test(
    host: &EmbeddedControlHost,
    context: ControlRequestContext,
    request: pb::StartNodeTestRequest,
) -> Result<pb::StartNodeTestResponse, ControlError> {
    let identity = host.verify_control_identity(&context).await?;
    if request.request_id.trim().is_empty()
        || request.draft_id.trim().is_empty()
        || request.node_id.trim().is_empty()
    {
        return Err(ControlError::invalid(
            "request_id, draft_id and node_id are required",
        ));
    }
    if request.request_id.len() > 256 || request.expected_revision < 0 {
        return Err(ControlError::invalid(
            "request_id or expected_revision is outside its valid range",
        ));
    }
    let scope = request
        .scope
        .as_ref()
        .ok_or_else(|| ControlError::invalid("scope is required"))?;
    let scope = ControlScope {
        organization: scope.organization.clone(),
        namespace: scope.project.clone(),
        environment: scope.environment.clone(),
    };
    scope.validate().map_err(core_error)?;
    let product_scope =
        ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
            .map_err(core_error)?;
    host.authorize_verified_scope(
        &identity,
        &product_scope,
        AuthorizationPermission::WorkflowStart,
        "start_node_test",
    )
    .await?;
    for (name, bytes) in [
        ("event_json", &request.event_json),
        ("context_json", &request.context_json),
        ("config_override_json", &request.config_override_json),
        ("variables_json", &request.variables_json),
        ("upstream_outputs_json", &request.upstream_outputs_json),
    ] {
        if bytes.len() > usize::try_from(host.server.max_request_bytes).unwrap_or(usize::MAX) {
            return Err(ControlError::new(
                ControlErrorCode::ResourceExhausted,
                format!("{name} exceeds the configured request limit"),
            ));
        }
    }
    let source = host.node_test_source.as_deref().ok_or_else(|| {
        ControlError::new(
            ControlErrorCode::Unavailable,
            "node test draft revision source is not configured on this control host",
        )
    })?;
    let event = parse_object(&request.event_json, "event_json")?;
    let context_values = parse_object(&request.context_json, "context_json")?;
    let config = parse_object(&request.config_override_json, "config_override_json")?;
    let variables = parse_object(&request.variables_json, "variables_json")?;
    let upstream_outputs = parse_object(&request.upstream_outputs_json, "upstream_outputs_json")?;
    for (node, output) in &upstream_outputs {
        if !output.is_object() {
            return Err(ControlError::invalid(format!(
                "upstream_outputs_json entry for \"{node}\" must be an object"
            )));
        }
    }
    let timeout_ms = if request.timeout_ms == 0 {
        TEST_NODE_DEFAULT_TIMEOUT_MS as u64
    } else {
        request.timeout_ms
    };
    if timeout_ms > TEST_NODE_MAX_TIMEOUT_MS as u64 {
        return Err(ControlError::invalid(
            "node test timeout cannot exceed 120 seconds",
        ));
    }

    let revision = source
        .load_exact(&scope, &request.draft_id, request.expected_revision)
        .await
        .map_err(draft_error)?;
    if revision.revision != request.expected_revision {
        return Err(ControlError::new(
            ControlErrorCode::Conflict,
            format!(
                "draft revision {} does not match requested revision {}",
                revision.revision, request.expected_revision
            ),
        ));
    }
    let prepared = prepare_node_test(NodeTestPreparation {
        runtime: &host.runtime,
        scope: &scope,
        request: &request,
        document: revision.document,
        fixtures: NodeTestFixtures {
            event,
            context: context_values,
            config,
            variables,
            upstream_outputs,
        },
        timeout_ms,
    })
    .await?;

    let execution = CoreExecutionRef::new(format!("node-test-{}", uuid::Uuid::new_v4()), "run-0")
        .map_err(core_error)?;
    let key = result_session_key(&scope, &execution);
    let cancellation = host.background_cancel.child_token();
    let session = Arc::new(NodeTestSession {
        draft_id: request.draft_id.clone(),
        expected_revision: request.expected_revision,
        node_id: request.node_id.clone(),
        started_at: Utc::now(),
        status: SyncMutex::new("running".into()),
        terminal: SyncMutex::new(None),
        result_notify: SyncNotify::new(),
        cancellation: cancellation.clone(),
        delivery_lost: SyncAtomicAtomicBool::new(false),
    });
    {
        let mut sessions = host.node_test_sessions.lock().await;
        if sessions.len()
            >= usize::try_from(host.sessions.max_node_test_sessions).unwrap_or(usize::MAX)
        {
            return Err(ControlError::new(
                ControlErrorCode::ResourceExhausted,
                "too many node tests are active or awaiting result delivery",
            ));
        }
        sessions.insert(key.clone(), Arc::clone(&session));
    }

    let sessions = Arc::clone(&host.node_test_sessions);
    let task_execution = execution.clone();
    tokio::spawn(async move {
        let result = execute_node_test(prepared, &task_execution, cancellation).await;
        let status = result.status.clone();
        let result_json = serde_json::to_vec(&result).unwrap_or_else(|_| b"{}".to_vec());
        let response = pb::TakeExecutionResultResponse {
            status: status.clone(),
            result_json,
            error_message: String::new(),
            trace_json: String::new(),
            error_envelope_json: Vec::new(),
            trace_id: String::new(),
        };
        *session.status.lock().await = status;
        if session.delivery_lost.load(SyncAtomicOrdering::Acquire) {
            sessions.lock().await.remove(&key);
            return;
        }
        *session.terminal.lock().await = Some(response);
        session.result_notify.notify_waiters();

        tokio::select! {
            _ = session.result_notify.notified() => {}
            _ = TimeSleep(NODE_TEST_RESULT_RETENTION) => {
                sessions.lock().await.remove(&key);
            }
        }
    });

    Ok(pb::StartNodeTestResponse {
        execution: Some(conversion::core_ref(&execution)),
        status: "running".into(),
        submitted_at: Utc::now().to_rfc3339(),
    })
}

async fn prepare_node_test(
    preparation: NodeTestPreparation<'_>,
) -> Result<PreparedNodeTest, ControlError> {
    let NodeTestPreparation {
        runtime,
        scope,
        request,
        document,
        fixtures,
        timeout_ms,
    } = preparation;
    let NodeTestFixtures {
        event,
        context: context_values,
        config,
        variables,
        upstream_outputs,
    } = fixtures;
    let (document, node, node_runtime, ports, registry) = {
        let runtime = runtime.read().await;
        let host = runtime.host();
        let registry = Arc::clone(host.registry());
        let ports = host.ports().clone();
        let document = document
            .into_validated(registry.as_operator_registry())
            .map_err(|error| ControlError::invalid(error.to_string()))?;
        let node = document
            .nodes
            .iter()
            .find(|node| node.id == request.node_id)
            .cloned()
            .ok_or_else(|| {
                ControlError::new(
                    ControlErrorCode::NotFound,
                    format!(
                        "node \"{}\" does not exist in the requested draft revision",
                        request.node_id
                    ),
                )
            })?;
        let options = TestNodeOptions {
            honor_retry_policy: request.use_node_policy,
            max_timeout_ms: timeout_ms as i32,
        };
        let requested_kind = RuntimePortSet::effective_kind(&node);
        if TEST_NODE_UNSUPPORTED_KINDS.contains(&requested_kind.as_ref()) {
            return Err(domain_error(
                ControlErrorCode::InvalidArgument,
                ErrorCode::UnsupportedOperator,
                ErrorPhase::Validation,
                format!("node kind \"{requested_kind}\" is not supported for individual tests"),
            ));
        }
        let node = prepare_test_node(&node, &options).map_err(|error| {
            ControlError::new(ControlErrorCode::InvalidArgument, error.to_string())
        })?;
        if node.is_remote() {
            return Err(domain_error(
                ControlErrorCode::InvalidArgument,
                ErrorCode::UnsupportedOperator,
                ErrorPhase::Validation,
                "remote worker dispatch nodes cannot be tested as local activities",
            ));
        }
        let kind = RuntimePortSet::effective_kind(&node);
        let factory = lookup_factory(registry.as_ref(), &node).map_err(core_error)?;
        factory()
            .validate()
            .map_err(|error| ControlError::invalid(error.to_string()))?;
        let required_ports = registry
            .required_port_set(kind.as_ref())
            .map_err(core_error)?;
        let missing_ports = ports.missing_required_ports(&required_ports);
        if !missing_ports.is_empty() {
            return Err(domain_error(
                ControlErrorCode::Unavailable,
                ErrorCode::CapabilityUnavailable,
                ErrorPhase::Planning,
                format!(
                    "node test operator requires unavailable Host ports: {}",
                    missing_ports.join(", ")
                ),
            ));
        }
        let has_secret_reference = contains_secret_reference(&Value::Object(node.input.clone()));
        if has_secret_reference && ports.secrets.is_none() {
            return Err(domain_error(
                ControlErrorCode::Unavailable,
                ErrorCode::SecretProviderUnavailable,
                ErrorPhase::Planning,
                "node test input references secrets but the selected Host has no secret provider",
            ));
        }
        let mut node_runtime = NodeRuntime::with_ports(ports.clone());
        node_runtime.cache.clone_from(&ports.cache);
        node_runtime.registry = Some(Arc::clone(&registry));
        (document, node, node_runtime, ports, registry)
    };

    let product_scope =
        ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
            .map_err(core_error)?;
    let invocation_id = format!("node-test:{}", request.request_id);
    let now = Utc::now();
    let execution = ExecutionContext {
        workflow_id: request.draft_id.clone(),
        version: request.expected_revision.to_string(),
        scope: product_scope.clone(),
        namespace: scope.namespace.clone(),
        environment: scope.environment.clone(),
        invocation_id: invocation_id.clone(),
        started_at: Some(now),
        deadline_at: Some(now + ChronoDuration::milliseconds(timeout_ms as i64)),
        idempotency_key: invocation_id,
        ..ExecutionContext::default()
    };
    let planner_options = Options {
        variables,
        config,
        execution,
        ..Options::default()
    };
    let mut planner = Planner::new_with_options(&document, event, context_values, planner_options)
        .map_err(|error| ControlError::invalid(error.to_string()))?;
    planner
        .seed_node_test_outputs(&node.id, &upstream_outputs)
        .map_err(|error| ControlError::invalid(error.to_string()))?;

    let mut preview = node.clone();
    preview.input = replace_secret_references(preview.input);
    planner
        .resolve_input(&preview)
        .map_err(|error| ControlError::invalid(error.to_string()))?;

    let factory = lookup_factory(registry.as_ref(), &node).map_err(core_error)?;
    let _ = request.expected_revision;
    Ok(PreparedNodeTest {
        request_id: request.request_id.clone(),
        draft_id: request.draft_id.clone(),
        expected_revision: request.expected_revision,
        node,
        document,
        planner,
        product_scope,
        runtime: node_runtime,
        factory,
        ports,
        timeout_ms,
        use_node_policy: request.use_node_policy,
    })
}

async fn execute_node_test(
    prepared: PreparedNodeTest,
    execution: &CoreExecutionRef,
    cancellation: CancellationToken,
) -> NodeTestResult {
    let PreparedNodeTest {
        request_id,
        draft_id,
        expected_revision,
        node: node_definition,
        document,
        planner,
        product_scope,
        runtime,
        factory,
        ports,
        timeout_ms,
        use_node_policy,
    } = prepared;
    let started = Instant::now();
    let context = execution_context(
        &request_id,
        &draft_id,
        expected_revision,
        product_scope,
        execution,
        timeout_ms,
        cancellation,
    );
    let options = TestNodeOptions {
        honor_retry_policy: use_node_policy,
        max_timeout_ms: timeout_ms as i32,
    };
    let node = Arc::new(prepare_test_node(&node_definition, &options).unwrap_or(node_definition));
    let delivery = SecretDelivery::from_ports(&ports, &ExecutionPins::default());
    let cache_control = ports.cache_control.clone();
    let capture = Arc::new(StdMutex::new(None));
    let planner = Arc::new(planner);
    let resolver_planner = Arc::clone(&planner);
    let resolver_node = Arc::clone(&node);
    let resolver_delivery = delivery.clone();
    let resolver_context = context.clone();
    let resolver_capture = Arc::clone(&capture);
    let resolver_cache_control = cache_control.clone();
    let invocation_cancellation = context.cancellation.clone();
    let invocation = execute_with_resilience_resolving(
        &context,
        factory,
        &node,
        &runtime,
        document.output_validator(&node.id).cloned().map(Arc::new),
        SchemaMode::Enforce,
        move || {
            let planner = Arc::clone(&resolver_planner);
            let node = Arc::clone(&resolver_node);
            let delivery = resolver_delivery.clone();
            let cache_control = resolver_cache_control.clone();
            let context = resolver_context.clone();
            let capture_input = Arc::clone(&resolver_capture);
            async move {
                let input = resolve_input_for_attempt(
                    &planner,
                    &node,
                    &delivery,
                    cache_control.as_deref(),
                    &context,
                )
                .await?;
                if let Ok(mut captured) = capture_input.lock() {
                    *captured = Some(input.clone());
                }
                Ok(input)
            }
        },
    );
    let timeout = TimeTimeout(TimeDuration::from_millis(timeout_ms), invocation);
    tokio::pin!(timeout);
    let (outcome, attempts, run_error, deadline_expired) = tokio::select! {
        biased;
        _ = context.cancellation.cancelled() => {
            (
                RunOutcome::Complete(Default::default()),
                AttemptResult::default(),
                Some("node test was cancelled".to_owned()),
                false,
            )
        }
        result = &mut timeout => match result {
            Ok((outcome, attempts, run_error)) => (outcome, attempts, run_error, false),
            Err(_) => {
                invocation_cancellation.cancel();
                (
                    RunOutcome::Complete(Default::default()),
                    AttemptResult::default(),
                    Some("node test deadline expired".to_owned()),
                    true,
                )
            }
        }
    };
    let resolved_input = capture.lock().ok().and_then(|mut input| input.take());
    let secret_scope = resolved_input
        .as_ref()
        .and_then(|input| input.secret_scope.as_deref());
    let redaction_definition = redaction::definition_map(document.document());
    let original_input = resolved_input
        .as_ref()
        .map(|input| Value::Object(input.values.clone()))
        .unwrap_or_else(|| Value::Object(node.input.clone()));
    let input_after_secrets = secret_scope.map_or_else(
        || original_input.clone(),
        |secrets| secrets.redact_value(&original_input),
    );
    let resolved_input = redaction::redact_for_api(&input_after_secrets, &redaction_definition);
    let mut redacted_fields = changed_paths("resolvedInput", &original_input, &resolved_input);

    let (status, output, error) = match (run_error, outcome) {
        (Some(message), _) => {
            let cancelled = context.is_cancelled() && !deadline_expired;
            let failure = attempts.failure.as_ref().map(|failure| &failure.failure);
            let mut error = failure.map_or_else(
                || {
                    let code = if cancelled {
                        ErrorCode::Cancelled
                    } else if deadline_expired {
                        ErrorCode::DeadlineExpired
                    } else {
                        ErrorCode::Internal
                    };
                    FlektorError::new(code, ErrorPhase::NodeRun, message.clone())
                        .with_node(node.id.clone())
                },
                |failure| {
                    FlektorError::new(failure.code, ErrorPhase::NodeRun, failure.message.clone())
                        .with_node(node.id.clone())
                        .with_details_object(Value::Object(failure.details.clone()))
                },
            );
            if let Some(secrets) = secret_scope {
                error.message = secrets.redact_text(&error.message);
            }
            let error_value = serde_json::to_value(&error).unwrap_or_else(|_| json!({}));
            let error_value = redaction::redact_for_api(&error_value, &redaction_definition);
            redacted_fields.extend(changed_paths(
                "error",
                &serde_json::to_value(&error).unwrap_or(Value::Null),
                &error_value,
            ));
            let error = serde_json::from_value(error_value).ok();
            let status = if deadline_expired
                || error.as_ref().is_some_and(|error: &FlektorError| {
                    matches!(
                        error.code,
                        ErrorCode::NodeTimeout | ErrorCode::DeadlineExpired
                    )
                }) {
                "timed_out"
            } else if cancelled {
                "cancelled"
            } else {
                "failed"
            };
            (status.to_string(), JsonMap::new(), error)
        }
        (None, RunOutcome::Complete(output) | RunOutcome::CompleteWithState { output, .. }) => {
            let raw_output = Value::Object(output.values);
            let secret_redacted = secret_scope.map_or_else(
                || raw_output.clone(),
                |secrets| secrets.redact_value(&raw_output),
            );
            let redacted_output =
                redaction::redact_for_api(&secret_redacted, &redaction_definition);
            redacted_fields.extend(changed_paths("output", &raw_output, &redacted_output));
            let output = redacted_output.as_object().cloned().unwrap_or_default();
            ("succeeded".into(), output, None)
        }
        (None, _) => {
            let error = FlektorError::new(
                ErrorCode::UnsupportedOperator,
                ErrorPhase::NodeRun,
                "node returned an outcome that requires workflow orchestration",
            )
            .with_node(node.id.clone());
            ("failed".into(), JsonMap::new(), Some(error))
        }
    };
    redacted_fields.sort();
    redacted_fields.dedup();
    NodeTestResult {
        node_id: node.id.clone(),
        operation: node.operation.kind().to_owned(),
        status,
        resolved_input: resolved_input.as_object().cloned().unwrap_or_default(),
        output,
        attempts: attempts.attempt.max(0) as u32,
        duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        error,
        redacted_fields,
    }
}

fn execution_context(
    request_id: &str,
    draft_id: &str,
    expected_revision: i64,
    product_scope: ProductScope,
    execution: &CoreExecutionRef,
    timeout_ms: u64,
    cancellation: CancellationToken,
) -> NodeContext {
    let invocation_id = format!("node-test:{request_id}");
    let now = Utc::now();
    let metadata = ExecutionContext {
        execution: execution.clone(),
        workflow_id: draft_id.to_owned(),
        version: expected_revision.to_string(),
        namespace: product_scope.project_id.clone(),
        environment: product_scope.environment.clone(),
        scope: product_scope,
        invocation_id: invocation_id.clone(),
        started_at: Some(now),
        deadline_at: Some(now + ChronoDuration::milliseconds(timeout_ms as i64)),
        idempotency_key: invocation_id,
        ..ExecutionContext::default()
    };
    let mut base = NodeContext::new();
    base.cancellation = cancellation;
    base.with_execution(execution, metadata.invocation_id.clone(), &metadata)
}

fn parse_object(bytes: &[u8], field: &str) -> Result<JsonMap, ControlError> {
    if bytes.is_empty() {
        return Ok(JsonMap::new());
    }
    let value: Value = serde_json::from_slice(bytes).map_err(|_error| {
        ControlError::invalid(format!(
            "{field} is invalid JSON: {error}",
            error = "<redacted>"
        ))
    })?;
    value
        .as_object()
        .cloned()
        .ok_or_else(|| ControlError::invalid(format!("{field} must contain a JSON object")))
}

fn replace_secret_references(value: JsonMap) -> JsonMap {
    value
        .into_iter()
        .map(|(key, value)| (key, replace_secret_value(value)))
        .collect()
}

fn replace_secret_value(value: Value) -> Value {
    match value {
        Value::String(text) if text.trim().starts_with("@secret.") => {
            Value::String("node-test-secret-preview".into())
        }
        Value::Array(values) => {
            Value::Array(values.into_iter().map(replace_secret_value).collect())
        }
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, replace_secret_value(value)))
                .collect(),
        ),
        other => other,
    }
}

fn changed_paths(prefix: &str, original: &Value, redacted: &Value) -> Vec<String> {
    if original == redacted {
        return Vec::new();
    }
    match (original, redacted) {
        (Value::Object(original), Value::Object(redacted)) => original
            .iter()
            .flat_map(|(key, value)| {
                redacted.get(key).map_or_else(
                    || vec![format!("{prefix}.{key}")],
                    |redacted| changed_paths(&format!("{prefix}.{key}"), value, redacted),
                )
            })
            .collect(),
        (Value::Array(original), Value::Array(redacted)) => original
            .iter()
            .zip(redacted)
            .enumerate()
            .flat_map(|(index, (value, redacted))| {
                changed_paths(&format!("{prefix}[{index}]"), value, redacted)
            })
            .collect(),
        _ => vec![prefix.to_owned()],
    }
}

fn draft_error(error: DraftRevisionError) -> ControlError {
    match error {
        DraftRevisionError::NotFound => {
            ControlError::new(ControlErrorCode::NotFound, "draft revision was not found")
        }
        DraftRevisionError::Stale { expected, actual } => ControlError::new(
            ControlErrorCode::Conflict,
            format!("draft revision {expected} is stale; current revision is {actual}"),
        ),
        DraftRevisionError::Invalid(message) => ControlError::invalid(message),
        DraftRevisionError::Unavailable(message) => {
            ControlError::new(ControlErrorCode::Unavailable, message)
        }
    }
}

fn core_error(error: impl FmtDisplay) -> ControlError {
    ControlError::invalid(error.to_string())
}

fn domain_error(
    transport_code: ControlErrorCode,
    code: ErrorCode,
    phase: ErrorPhase,
    message: impl Into<String>,
) -> ControlError {
    let message = message.into();
    let mut error = ControlError::new(transport_code, message.clone());
    error.envelope = Box::new(FlektorError::new(code, phase, message));
    error.envelope.sanitize_for_boundary();
    error.message.clone_from(&error.envelope.message);
    error
}

pub(super) async fn take_node_test_result(
    host: &EmbeddedControlHost,
    key: ResultSessionKey,
    session: Arc<NodeTestSession>,
) -> Result<pb::TakeExecutionResultResponse, ControlError> {
    let mut delivery = NodeTestDeliveryGuard {
        session: Arc::clone(&session),
        key: key.clone(),
        sessions: Arc::clone(&host.node_test_sessions),
        delivered: false,
    };
    loop {
        let notified = session.result_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(response) = session.terminal.lock().await.take() {
            session.status.lock().await.clone_from(&response.status);
            host.node_test_sessions.lock().await.remove(&key);
            delivery.delivered = true;
            session.result_notify.notify_waiters();
            return Ok(response);
        }
        notified.await;
    }
}

struct NodeTestDeliveryGuard {
    session: Arc<NodeTestSession>,
    key: ResultSessionKey,
    sessions: Arc<SyncMutex<BTreeMap<ResultSessionKey, Arc<NodeTestSession>>>>,
    delivered: bool,
}

impl Drop for NodeTestDeliveryGuard {
    fn drop(&mut self) {
        if !self.delivered {
            self.session
                .delivery_lost
                .store(true, SyncAtomicOrdering::Release);
            self.session.result_notify.notify_waiters();
            let key = self.key.clone();
            let sessions = Arc::clone(&self.sessions);
            if let Ok(runtime) = RuntimeHandle::try_current() {
                runtime.spawn(async move {
                    sessions.lock().await.remove(&key);
                });
            }
        }
    }
}

pub(super) async fn node_test_detail(
    host: &EmbeddedControlHost,
    scope: &ControlScope,
    execution: &CoreExecutionRef,
) -> Result<pb::ExecutionDetail, ControlError> {
    let key = result_session_key(scope, execution);
    let session = host
        .node_test_sessions
        .lock()
        .await
        .get(&key)
        .cloned()
        .ok_or_else(|| ControlError::new(ControlErrorCode::NotFound, "execution was not found"))?;
    let status = session.status.lock().await.clone();
    let now = Utc::now().to_rfc3339();
    let summary = pb::ExecutionSummary {
        execution: Some(conversion::core_ref(execution)),
        workflow_id: session.draft_id.clone(),
        workflow_version: session.expected_revision.to_string(),
        status,
        revision: 0,
        generation: 0,
        started_at: session.started_at.to_rfc3339(),
        finished_at: String::new(),
        updated_at: now,
        history_limit_warning: false,
    };
    let view = json!({
        "execution": execution,
        "scope": scope,
        "draftId": session.draft_id,
        "expectedRevision": session.expected_revision,
        "nodeId": session.node_id,
        "status": summary.status,
    });
    Ok(pb::ExecutionDetail {
        summary: Some(summary),
        redacted_view_json: serde_json::to_vec(&view).unwrap_or_else(|_| b"{}".to_vec()),
        runtime_profile: None,
        output_json: None,
        definition: None,
    })
}

pub(super) async fn cancel_node_test(
    host: &EmbeddedControlHost,
    request: &ExecutionControlRequest,
    principal: &str,
) -> Result<Option<pb::CommandReceipt>, ControlError> {
    let key = result_session_key(&request.scope, &request.execution);
    let session = host.node_test_sessions.lock().await.get(&key).cloned();
    let Some(session) = session else {
        return Ok(None);
    };
    if !matches!(request.action, RemoteControlAction::Cancel) {
        return Err(ControlError::new(
            ControlErrorCode::InvalidArgument,
            "only cancel is supported for an individual node test",
        ));
    }
    let status = session.status.lock().await.clone();
    if matches!(
        status.as_str(),
        "succeeded" | "failed" | "cancelled" | "timed_out"
    ) {
        return Err(ControlError::new(
            ControlErrorCode::Conflict,
            "node test already reached a terminal state",
        ));
    }
    session.cancellation.cancel();
    *session.status.lock().await = "cancelling".into();
    Ok(Some(pb::CommandReceipt {
        command_id: request.command_id.clone(),
        status: pb::CommandStatus::Accepted as i32,
        execution: Some(conversion::core_ref(&request.execution)),
        applied_revision: 0,
        actor: principal.to_owned(),
        reason: request.reason.clone(),
        received_at: Utc::now().to_rfc3339(),
        applied_at: String::new(),
        message: "node test cancellation requested".into(),
    }))
}
