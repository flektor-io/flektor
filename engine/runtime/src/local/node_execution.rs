use crate::application::domain_expressions::WaitEventMatcher;
use crate::domain::node::{PromiseCombinator, PromiseRef, SuspendRequest};
use crate::domain::state::{CombinatorOutcome, PromiseState};
use crate::domain::workflow::NodeStatus;
use crate::execution_platform::DEFAULT_PLATFORM;
use crate::execution_platform::timeout;
use crate::local::runner::{
    CompletedNode, JsonMap, NodeContext, NodeRuntime, NodeState, OutputValidation, Registry,
    ResolvedInput, RunOutcome, RuntimePortSet, ScheduledNode, SuspensionCause, node_exec,
};
use std::time::Duration;

pub(super) async fn execute_node(
    context: &NodeContext,
    registry: &dyn Registry,
    scheduled: ScheduledNode,
    wave: i32,
    input: ResolvedInput,
    runtime: &NodeRuntime,
    validation: OutputValidation,
) -> CompletedNode {
    let spec = scheduled.spec.clone();
    let started = context.now();
    let factory = match node_exec::lookup_factory(registry, &spec) {
        Ok(factory) => factory,
        Err(error) => {
            let kind = RuntimePortSet::effective_kind(&spec);
            let err = format!("{error} (kind={kind})");
            return CompletedNode {
                scheduled,
                spec: (*spec).clone(),
                result: NodeState {
                    name: spec.id.clone(),
                    status: NodeStatus::Failed,
                    started_at: started,
                    finished_at: context.now(),
                    error: err.clone(),
                    ..NodeState::default()
                },
                err: Some(err),
                wave,
                variables: Default::default(),
                extension_state: Default::default(),
                suspension: None,
            };
        }
    };
    let input_for_attempt = input.clone();
    let (outcome, attempt_info, run_err) = node_exec::execute_with_resilience_resolving(
        context,
        factory,
        &spec,
        runtime,
        validation.output_validator,
        validation.schema_mode,
        move || {
            let input = input_for_attempt.clone();
            async move { Ok(input) }
        },
    )
    .await;

    let (output, variables, extension_state, state_mutation, run_err, suspension) =
        match (outcome, run_err) {
            (RunOutcome::Suspend(request), None) => {
                let cause =
                    SuspensionCause::from_suspend_request(&request, &spec.id, context.now());
                match resolve_suspend_locally_with_timeout(
                    context,
                    &input,
                    runtime,
                    request,
                    spec.effective_timeout_ms(),
                )
                .await
                {
                    Ok(output) => (
                        output,
                        Default::default(),
                        Default::default(),
                        None,
                        None,
                        cause,
                    ),
                    Err(err) => (
                        JsonMap::new(),
                        Default::default(),
                        Default::default(),
                        None,
                        Some(err),
                        cause,
                    ),
                }
            }
            (RunOutcome::Complete(output), err) => (
                output.values,
                output.variables,
                output.extension_state,
                None,
                err,
                None,
            ),
            (
                RunOutcome::CompleteWithState {
                    output,
                    state_mutation,
                },
                err,
            ) => (
                output.values,
                output.variables,
                output.extension_state,
                Some(state_mutation),
                err,
                None,
            ),
            (RunOutcome::ContinueAsNew(_), None) => (
                JsonMap::new(),
                Default::default(),
                Default::default(),
                None,
                Some("continue_as_new requires the durable workflow runtime".into()),
                None,
            ),
            (
                RunOutcome::SuspendWithExtensionState {
                    request,
                    state_patch,
                },
                None,
            ) => {
                let cause =
                    SuspensionCause::from_suspend_request(&request, &spec.id, context.now());
                match resolve_suspend_locally_with_timeout(
                    context,
                    &input,
                    runtime,
                    request,
                    spec.effective_timeout_ms(),
                )
                .await
                {
                    Ok(output) => (output, Default::default(), state_patch, None, None, cause),
                    Err(err) => (
                        JsonMap::new(),
                        Default::default(),
                        Default::default(),
                        None,
                        Some(err),
                        cause,
                    ),
                }
            }
            (RunOutcome::Suspend(_), Some(err)) => (
                JsonMap::new(),
                Default::default(),
                Default::default(),
                None,
                Some(err),
                None,
            ),
            (RunOutcome::SuspendWithExtensionState { .. }, Some(err)) => (
                JsonMap::new(),
                Default::default(),
                Default::default(),
                None,
                Some(err),
                None,
            ),
            (RunOutcome::ContinueAsNew(_), Some(err)) => (
                JsonMap::new(),
                Default::default(),
                Default::default(),
                None,
                Some(err),
                None,
            ),
            (RunOutcome::Control(_), _) => (
                JsonMap::new(),
                Default::default(),
                Default::default(),
                None,
                Some("control nodes require the durable workflow runtime".into()),
                None,
            ),
        };
    let run_err = match (run_err, state_mutation) {
        (None, Some(mutation)) => match runtime
            .execution_ports()
            .ok()
            .and_then(|ports| ports.state())
        {
            Some(store) => store
                .apply_touched(context, mutation)
                .await
                .err()
                .map(|error| error.to_string()),
            None => Some("STATE requires StateStorePort".into()),
        },
        (err, _) => err,
    };

    let finished = context.now();
    let mut result = NodeState {
        name: spec.id.clone(),
        status: NodeStatus::Succeeded,
        output: output.into(),
        attempts: attempt_info.attempt,
        attempt_history: attempt_info.history,
        started_at: started,
        finished_at: finished,
        ..NodeState::default()
    };
    if let Some(err) = &run_err {
        result.status = NodeStatus::Failed;
        result.error.clone_from(err);
    }
    CompletedNode {
        scheduled,
        spec: (*spec).clone(),
        result,
        err: run_err,
        wave,
        variables,
        extension_state,
        suspension,
    }
}

async fn resolve_suspend_locally_with_timeout(
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &NodeRuntime,
    request: SuspendRequest,
    timeout_ms: i32,
) -> Result<JsonMap, String> {
    let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
    let timeout_duration = Duration::from_millis(timeout_ms.max(1) as u64);
    timeout(
        platform,
        timeout_duration,
        resolve_suspend_locally(context, input, runtime, request),
    )
    .await
    .map_err(|_| "deadline exceeded".to_string())?
}

pub(super) async fn resolve_suspend_locally(
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &NodeRuntime,
    request: SuspendRequest,
) -> Result<JsonMap, String> {
    match request {
        SuspendRequest::Timer { duration } | SuspendRequest::Repeat { duration, .. } => {
            resolve_timer_suspend(context, input, runtime, duration).await
        }
        SuspendRequest::WorkflowCallPoll { .. } => {
            Err("workflow call polling requires a durable engine".into())
        }
        SuspendRequest::Retry { .. } => Err("retry suspension requires a durable engine".into()),
        SuspendRequest::Event {
            event_name,
            correlation_key,
            timeout,
            match_expression,
            ..
        }
        | SuspendRequest::ExternalSignal {
            topic: event_name,
            correlation_key,
            timeout,
            match_expression,
            ..
        } => {
            resolve_event_suspend(
                context,
                input,
                runtime,
                &event_name,
                &correlation_key,
                timeout,
                match_expression,
            )
            .await
        }
        SuspendRequest::Promise { promise, timeout } => {
            resolve_promise_suspend(context, runtime, &promise, timeout).await
        }
        SuspendRequest::PromiseComposition {
            composition,
            timeout: _,
        } => resolve_promise_composition_suspend(context, runtime, &composition).await,
        SuspendRequest::Lock { .. }
        | SuspendRequest::Control { .. }
        | SuspendRequest::HumanTask { .. } => {
            Err("this suspension is only supported by the durable workflow runtime".into())
        }
    }
}

async fn resolve_timer_suspend(
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &NodeRuntime,
    duration: Duration,
) -> Result<JsonMap, String> {
    let resource = node_exec::node_resource(&input.values).map_err(|err| err.to_string())?;
    let suspension = runtime.suspension_ports().map_err(|err| err.to_string())?;
    if let Some(timer) = suspension.timer() {
        timer
            .wait(context, resource.as_deref(), duration)
            .await
            .map_err(|err| err.to_string())?;
    } else {
        let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
        tokio::select! {
            () = context.cancellation.cancelled() => {
                return Err("context canceled".into());
            }
            () = platform.sleep(duration) => {}
        }
    }
    let mut values = JsonMap::new();
    values.insert(
        "waitedMs".into(),
        serde_json::json!(duration.as_millis() as i64),
    );
    Ok(values)
}

async fn resolve_event_suspend(
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &NodeRuntime,
    event_name: &str,
    correlation_key: &str,
    timeout: Duration,
    match_expression: Option<JsonMap>,
) -> Result<JsonMap, String> {
    let platform = runtime.execution_platform().unwrap_or(&DEFAULT_PLATFORM);
    let resource = node_exec::node_resource(&input.values).map_err(|err| err.to_string())?;
    let suspension = runtime.suspension_ports().map_err(|err| err.to_string())?;
    if let Some(events) = suspension.events() {
        let started = platform.monotonic_now();
        loop {
            let remaining = timeout.checked_sub(started.elapsed()).unwrap_or_default();
            let matched = events
                .wait(
                    context,
                    resource.as_deref(),
                    event_name,
                    correlation_key,
                    remaining,
                )
                .await
                .map_err(|err| err.to_string())?;
            if WaitEventMatcher::matches(match_expression.as_ref(), &matched)
                .map_err(|error| error.to_string())?
            {
                let mut values = JsonMap::new();
                values.insert(
                    "eventName".into(),
                    serde_json::Value::String(event_name.into()),
                );
                values.insert(
                    "correlationKey".into(),
                    serde_json::Value::String(correlation_key.into()),
                );
                values.insert("matched".into(), serde_json::json!(true));
                values.insert("event".into(), serde_json::Value::Object(matched));
                return Ok(values);
            }
            if timeout.is_zero() || started.elapsed() >= timeout {
                return Err(format!(
                    "WAIT_EVENT timeout waiting for \"{event_name}\" correlation \"{correlation_key}\"",
                    correlation_key = "<redacted>"
                ));
            }
        }
    }
    tokio::select! {
        () = context.cancellation.cancelled() => {
            Err("context canceled".into())
        }
        () = platform.sleep(timeout) => {
            Err(format!(
                "WAIT_EVENT timeout waiting for \"{event_name}\" correlation \"{correlation_key}\""
            , correlation_key = "<redacted>"))
        }
    }
}

async fn resolve_promise_suspend(
    context: &NodeContext,
    runtime: &NodeRuntime,
    promise: &PromiseRef,
    timeout: Option<Duration>,
) -> Result<JsonMap, String> {
    let promises = runtime
        .ports
        .promises
        .as_ref()
        .ok_or_else(|| "DurablePromisePort is required for PROMISE".to_string())?;
    promises
        .await_promise(context, promise, timeout)
        .await
        .map_err(|error| error.to_string())?;
    let view = promises
        .peek(context, promise)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "promise was not found after registration".to_string())?;
    match view.state {
        PromiseState::Resolved { value, .. } => Ok(JsonMap::from_iter([("value".into(), value)])),
        PromiseState::Pending { .. } => Err(
            "local PROMISE await remains pending; resume it after the host resolves the promise"
                .into(),
        ),
        _ => Err("promise did not resolve successfully".into()),
    }
}

async fn resolve_promise_composition_suspend(
    context: &NodeContext,
    runtime: &NodeRuntime,
    composition: &PromiseCombinator,
) -> Result<JsonMap, String> {
    let promises = runtime
        .ports
        .promises
        .as_ref()
        .ok_or_else(|| "DurablePromisePort is required for PROMISE".to_string())?;
    promises
        .await_composition(context, composition.clone())
        .await
        .map_err(|error| error.to_string())?;
    let view = promises
        .peek_composition(context, composition)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "promise composition was not found after registration".to_string())?;
    match view.outcome {
        CombinatorOutcome::Resolved { values, .. } => Ok(JsonMap::from_iter([(
            "values".into(),
            serde_json::to_value(values).unwrap_or_default(),
        )])),
        CombinatorOutcome::Pending => {
            Err("local PROMISE composition remains pending; resume it after resolution".into())
        }
        CombinatorOutcome::Rejected { error } => Err(error.message),
    }
}
