use crate::domain::node::{NodeExecutionState, PromiseRef};
use crate::domain::state::{FencingToken, HumanTaskRef};
use std::collections::BTreeSet as CollectionsBTreeSet;

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::application::plan::{
    BatchAggregation, BatchFailurePolicy, BatchPlan, ContinueAsNewPlan, ControlPlan,
    ControlPlanCompiler, ForEachAggregate, ForEachAggregateMode, ForEachAggregateSource,
    ForEachErrorMode, ForEachPlan, HumanTaskPlan, LockMode, LockPlan, MatchPlan, PromiseMode,
    PromisePlan, PublishEventPlan, SignalConflict, SignalPlan, StreamPlan, TryPlan,
    WaitCallbackPlan, WhileLimit, WhilePlan,
};
use crate::contracts::durable_signals::SignalConflict as DurableSignalConflict;
use crate::contracts::ports::StateStorePort;
use crate::contracts::ports::{Error, NodeFactory, NodeOperator, NodeRuntime};
use crate::contracts::ports::{LockAcquireRequest, LockAcquireResult};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::expressions::{Environment, ExpressionResolver};
use crate::domain::node::{
    ContinueAsNew, ControlRequest, NodeDefinition, Output, ResolvedInput, RunOutcome,
    SuspendRequest, VariablePatch,
};
use crate::domain::state::{CombinatorOutcome, PromiseState};
use crate::domain::state::{HeldResultRef, HumanTaskMode, HumanTaskState};
use crate::domain::state::{
    StateKey, StateMutation, StateOperation, StateScope, WorkflowStateScope,
};
use crate::domain::utils::JsonMap;
use crate::durable::{ExecutionRef, SignalRequest};

use crate::execute::inline::{run_inline_body, run_inline_body_with_environment};

pub fn factory(node: NodeDefinition) -> NodeFactory {
    Arc::new(move || Box::new(ControlNode { spec: node.clone() }))
}

struct ControlNode {
    spec: NodeDefinition,
}

#[async_trait]
impl NodeOperator for ControlNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ControlPlanCompiler::compile(&self.spec)
            .map(|_| ())
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        let mut resolved = self.spec.clone();
        resolved.input = input.values.clone();
        let plan = ControlPlanCompiler::compile(&resolved).map_err(control_error)?;
        let operation = ControlOperationContext {
            context,
            runtime,
            node: &self.spec,
            input: &input,
        };
        match execute_plan(&operation, plan).await? {
            ControlExecution::Complete(values) => Ok(Output {
                values,
                ..Output::default()
            }
            .into_outcome()),
            ControlExecution::CompleteWithVariables(values, variables) => Ok(Output {
                values,
                variables,
                ..Output::default()
            }
            .into_outcome()),
            ControlExecution::ContinueAsNew(request) => Ok(RunOutcome::ContinueAsNew(request)),
            ControlExecution::Suspend(request) => Ok(RunOutcome::Suspend(request)),
            ControlExecution::Control(request) => Ok(RunOutcome::Control(request)),
        }
    }
}

enum ControlExecution {
    Complete(JsonMap),
    CompleteWithVariables(JsonMap, VariablePatch),
    ContinueAsNew(ContinueAsNew),
    Suspend(SuspendRequest),
    Control(ControlRequest),
}

struct ControlOperationContext<'a> {
    context: &'a NodeContext,
    runtime: &'a NodeRuntime,
    node: &'a NodeDefinition,
    input: &'a ResolvedInput,
}

async fn execute_plan(
    operation: &ControlOperationContext<'_>,
    plan: ControlPlan,
) -> Result<ControlExecution, Error> {
    match plan {
        ControlPlan::Lock(plan) => execute_lock(operation, plan).await,
        ControlPlan::Signal(plan) => execute_signal(operation, plan)
            .await
            .map(ControlExecution::Complete),
        ControlPlan::Promise(plan) => execute_promise(operation, plan).await,
        ControlPlan::ForEach(plan) => execute_for_each(operation, plan)
            .await
            .map(ControlExecution::Complete),
        ControlPlan::While(plan) => execute_while(operation, plan).await,
        ControlPlan::Try(plan) => execute_try(operation, plan).await,
        ControlPlan::ContinueAsNew(plan) => execute_continue_as_new(operation, plan)
            .await
            .map(ControlExecution::ContinueAsNew),
        ControlPlan::HumanTask(plan) => execute_human_task(operation, plan).await,
        ControlPlan::Match(plan) => execute_match(plan, operation.input),
        ControlPlan::Batch(plan) => execute_batch(operation, plan).await,
        ControlPlan::WaitCallback(plan) => execute_wait_callback(operation, plan).await,
        ControlPlan::PublishEvent(plan) => execute_publish_event(operation.context, plan),
        ControlPlan::Stream(plan) => execute_stream(operation.context, &plan),
    }
}

async fn execute_while(
    operation: &ControlOperationContext<'_>,
    plan: WhilePlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let input = operation.input;
    let durable = runtime.durable_ports().map_err(core_error)?;
    let state = durable
        .state()
        .ok_or_else(|| Error::Failed("StateStorePort is required for durable WHILE".into()))?;
    let scope = workflow_scope(context)?;
    let key = while_progress_key(context, &plan)?;
    let progress = state.get(context, &scope, &key).await.map_err(core_error)?;
    let mut environment = expression_environment(input);
    let initial_variables = environment.variables.clone();
    let mut completed = progress
        .as_ref()
        .and_then(|entry| entry.value.get("completed"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut last_result = progress
        .as_ref()
        .and_then(|entry| entry.value.get("result"))
        .cloned()
        .unwrap_or(Value::Null);
    if let Some(variables) = progress
        .as_ref()
        .and_then(|entry| entry.value.get("variables"))
        .and_then(Value::as_object)
    {
        environment.variables = variables.clone();
    }
    if let Some(outputs) = progress
        .as_ref()
        .and_then(|entry| entry.value.get("outputs"))
        .and_then(Value::as_object)
    {
        environment.node_output = outputs
            .iter()
            .map(|(name, output)| (name.clone(), output.clone()))
            .collect();
    }
    let mut expected_revision = progress.as_ref().map_or(0, |entry| entry.revision);

    loop {
        let should_continue = ExpressionResolver::evaluate(&plan.condition, &environment.as_env())
            .map_err(|error| Error::Failed(format!("while condition failed: {error}")))?;
        if !should_continue {
            return Ok(ControlExecution::CompleteWithVariables(
                JsonMap::from_iter([
                    ("iterations".into(), Value::from(completed)),
                    ("result".into(), last_result),
                    ("limitReached".into(), Value::Bool(false)),
                ]),
                variable_patch_between(&initial_variables, &environment.variables),
            ));
        }
        if completed >= plan.limit {
            return match plan.on_limit {
                WhileLimit::Complete => Ok(ControlExecution::CompleteWithVariables(
                    JsonMap::from_iter([
                        ("iterations".into(), Value::from(completed)),
                        ("result".into(), last_result),
                        ("limitReached".into(), Value::Bool(true)),
                    ]),
                    variable_patch_between(&initial_variables, &environment.variables),
                )),
                WhileLimit::Fail | WhileLimit::Pause => {
                    let behavior = match plan.on_limit {
                        WhileLimit::Fail => FailureBehavior::Fail,
                        WhileLimit::Pause => FailureBehavior::Pause {
                            reason: "while iteration limit reached".into(),
                        },
                        WhileLimit::Complete => unreachable!(),
                    };
                    Err(Error::Classified(Box::new(NodeFailure::new(
                        ErrorCode::RepeatLimitExhausted,
                        "while iteration limit reached",
                        behavior,
                    ))))
                }
            };
        }
        if context.cancellation.is_cancelled() {
            return Err(Error::Failed("while execution cancelled".into()));
        }

        let item = json!({"index": completed});
        let mut iteration_context = context.clone();
        iteration_context.execution.invocation_id =
            format!("{}:while:{completed}", context.execution.invocation_id);
        last_result = run_inline_body_with_environment(
            &iteration_context,
            runtime,
            &plan.body,
            "loop",
            &item,
            &mut environment,
        )
        .await
        .map_err(|error| {
            Error::Failed(format!("while body failed at index {completed}: {error}"))
        })?;
        completed = completed.saturating_add(1);
        state
            .apply(
                context,
                StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: key.clone(),
                        value: json!({
                            "completed": completed,
                            "result": &last_result,
                            "variables": &environment.variables,
                            "outputs": &environment.node_output,
                        }),
                        expected_revision: Some(expected_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .map_err(core_error)?;
        expected_revision = state
            .get(context, &scope, &key)
            .await
            .map_err(core_error)?
            .map_or(expected_revision.saturating_add(1), |entry| entry.revision);

        if let Some(interval_ms) = plan.interval_ms.filter(|interval| *interval > 0)
            && completed < plan.limit
            && ExpressionResolver::evaluate(&plan.condition, &environment.as_env())
                .map_err(|error| Error::Failed(format!("while condition failed: {error}")))?
        {
            return Ok(ControlExecution::Suspend(SuspendRequest::Timer {
                duration: Duration::from_millis(interval_ms),
            }));
        }
    }
}

fn expression_environment(input: &ResolvedInput) -> Environment {
    Environment {
        event: Value::Object(input.event().clone()),
        context: Value::Object(input.context().clone()),
        node_output: input
            .node_outputs()
            .iter()
            .map(|(name, value)| (name.clone(), Value::Object(value.clone())))
            .collect(),
        node_status: input
            .node_statuses()
            .iter()
            .map(|(name, status)| (name.clone(), status.to_string()))
            .collect(),
        cache_generation: input.cache_generation,
        variables: input.variables().clone(),
        config: input.config().clone(),
        ..Environment::default()
    }
}

fn variable_patch_between(before: &JsonMap, after: &JsonMap) -> VariablePatch {
    VariablePatch {
        set: after
            .iter()
            .filter(|(key, value)| before.get(*key) != Some(*value))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        unset: before
            .keys()
            .filter(|key| !after.contains_key(*key))
            .cloned()
            .collect(),
    }
}

fn execute_match(plan: MatchPlan, input: &ResolvedInput) -> Result<ControlExecution, Error> {
    let environment = expression_environment(input);
    let selector = plan
        .selector
        .as_ref()
        .map(|value| ExpressionResolver::resolve_owned(value, &environment.as_env()))
        .transpose()
        .map_err(|error| Error::Failed(format!("FLEKTOR.MATCH.INVALID_SELECTOR: {error}")))?;
    for case in plan.cases {
        let matched = match (case.when, case.equals) {
            (Some(expression), None) => {
                ExpressionResolver::evaluate(&expression, &environment.as_env()).map_err(
                    |error| Error::Failed(format!("FLEKTOR.MATCH.INVALID_CASE: {error}")),
                )?
            }
            (None, Some(expected)) => selector.as_ref() == Some(&expected),
            _ => false,
        };
        if matched {
            return Ok(ControlExecution::Complete(JsonMap::from_iter([
                ("matched_case_id".into(), Value::String(case.id)),
                ("branch".into(), Value::String(case.branch)),
                ("defaulted".into(), Value::Bool(false)),
            ])));
        }
    }
    if let Some(default) = plan.default {
        return Ok(ControlExecution::Complete(JsonMap::from_iter([
            ("matched_case_id".into(), Value::String(default.id)),
            ("branch".into(), Value::String(default.branch)),
            ("defaulted".into(), Value::Bool(true)),
        ])));
    }
    Err(Error::Failed(
        "FLEKTOR.MATCH.NO_CASE: no case matched".into(),
    ))
}

async fn execute_batch(
    operation: &ControlOperationContext<'_>,
    plan: BatchPlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let items = plan
        .items
        .as_array()
        .ok_or_else(|| Error::Failed("BATCH items must resolve to an array".into()))?;
    let durable = runtime.durable_ports().map_err(core_error)?;
    let state = durable
        .state()
        .ok_or_else(|| Error::Failed("StateStorePort is required for durable BATCH".into()))?;
    let scope = workflow_scope(context)?;
    let batches = items
        .chunks(plan.batch_size as usize)
        .enumerate()
        .map(|(batch_index, batch)| {
            json!({
                "batch_index": batch_index,
                "items": batch,
                "item_ordinals": (batch_index * plan.batch_size as usize..batch_index * plan.batch_size as usize + batch.len()).collect::<Vec<_>>()
            })
        })
        .collect::<Vec<_>>();
    let progress_keys = batches
        .iter()
        .enumerate()
        .map(|(index, _)| {
            StateKey::user(format!(
                "__flektor.control.batch.{}.{}",
                stable_request_id(context, "batch", &plan.items),
                index
            ))
            .map_err(core_error)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let progress = state
        .get_many(context, &scope, &progress_keys)
        .await
        .map_err(core_error)?;
    let mut results = vec![Value::Null; batches.len()];
    let mut failed = Vec::new();
    let mut pending = Vec::new();
    for (index, key) in progress_keys.iter().enumerate() {
        if let Some(entry) = progress.get(key) {
            if let Some(result) = entry.value.get("result") {
                results[index] = result.clone();
            }
            if let Some(error) = entry.value.get("error") {
                failed.push(json!({"batch_index": index, "error": error}));
            }
        } else {
            pending.push((index, batches[index].clone()));
        }
    }
    let body = Arc::new(plan.body);
    let completed = stream::iter(pending.into_iter().map(|(index, batch)| {
        let body = Arc::clone(&body);
        async move {
            let mut batch_context = context.clone();
            batch_context.execution.invocation_id =
                format!("{}:batch:{}", context.execution.invocation_id, index);
            if plan.max_concurrency > 1 {
                batch_context.executor_slot = None;
            }
            let result = run_inline_body(&batch_context, runtime, &body, "batch", &batch).await;
            (index, result)
        }
    }))
    .buffer_unordered(plan.max_concurrency as usize);
    futures::pin_mut!(completed);
    while let Some((index, result)) = completed.next().await {
        match result {
            Ok(result) => {
                state
                    .apply(
                        context,
                        StateMutation {
                            scope: scope.clone(),
                            operations: vec![StateOperation::Set {
                                key: progress_keys[index].clone(),
                                value: json!({"result": result}),
                                expected_revision: Some(0),
                            }],
                            fencing_token: None,
                        },
                    )
                    .await
                    .map_err(core_error)?;
                results[index] = result;
            }
            Err(error) if matches!(plan.failure_policy, BatchFailurePolicy::Collect) => {
                state
                    .apply(
                        context,
                        StateMutation {
                            scope: scope.clone(),
                            operations: vec![StateOperation::Set {
                                key: progress_keys[index].clone(),
                                value: json!({"error": error}),
                                expected_revision: Some(0),
                            }],
                            fencing_token: None,
                        },
                    )
                    .await
                    .map_err(core_error)?;
                failed.push(json!({"batch_index": index, "error": error}));
            }
            Err(error) => {
                return Err(Error::Failed(format!(
                    "FLEKTOR.BATCH.FAILED: batch {index}: {error}"
                )));
            }
        }
    }
    failed.sort_by_key(|value| {
        value
            .get("batch_index")
            .and_then(Value::as_u64)
            .unwrap_or(u64::MAX)
    });
    let mut output = JsonMap::from_iter([
        ("failed".into(), Value::Array(failed.clone())),
        (
            "completed".into(),
            Value::from(batches.len().saturating_sub(failed.len())),
        ),
    ]);
    if matches!(plan.aggregation, BatchAggregation::OrderedResults) {
        output.insert("results".into(), Value::Array(results));
    }
    Ok(ControlExecution::Complete(output))
}

async fn execute_wait_callback(
    operation: &ControlOperationContext<'_>,
    plan: WaitCallbackPlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let node = operation.node;
    if plan.timeout_ms > runtime.ports.limits.max_timer_ms {
        return Err(Error::Failed(
            "FLEKTOR.WAIT_CALLBACK.TIMER_LIMIT: timeoutMs exceeds the Host maxTimerMs limit".into(),
        ));
    }
    let promises = runtime
        .durable_ports()
        .map_err(core_error)?
        .promises()
        .ok_or_else(|| Error::Failed("DurablePromisePort is required for WAIT_CALLBACK".into()))?;
    let execution = context.execution.execution_ref().map_err(core_error)?;
    let name = format!("__flektor.callback.{}", node.id);
    let promise = PromiseRef::new(execution, name).map_err(core_error)?;
    let (record, _) = promises
        .create(
            context,
            promise.clone(),
            Some(Duration::from_millis(plan.timeout_ms)),
        )
        .await
        .map_err(core_error)?;
    promises
        .await_promise(
            context,
            &promise,
            Some(Duration::from_millis(plan.timeout_ms)),
        )
        .await
        .map_err(core_error)?;
    let view = promises.peek(context, &promise).await.map_err(core_error)?;
    match view.map(|view| view.state) {
        Some(PromiseState::Resolved {
            value, resolved_at, ..
        }) => Ok(ControlExecution::Complete(JsonMap::from_iter([
            ("payload".into(), value),
            (
                "received_at".into(),
                Value::String(resolved_at.to_rfc3339()),
            ),
            ("token_digest".into(), Value::String(record.token_digest)),
        ]))),
        Some(PromiseState::Expired { .. }) => Ok(ControlExecution::Complete(JsonMap::from_iter([
            ("timedOut".into(), Value::Bool(true)),
            ("reason".into(), Value::String("timeout".into())),
        ]))),
        Some(PromiseState::Rejected { .. }) | Some(PromiseState::Cancelled { .. }) => Err(
            Error::Failed("FLEKTOR.WAIT_CALLBACK.TERMINAL: callback did not resolve".into()),
        ),
        Some(PromiseState::Pending { .. }) | None => {
            Ok(ControlExecution::Suspend(SuspendRequest::Promise {
                promise,
                timeout: Some(Duration::from_millis(plan.timeout_ms)),
            }))
        }
    }
}

fn execute_publish_event(
    context: &NodeContext,
    plan: PublishEventPlan,
) -> Result<ControlExecution, Error> {
    let envelope_id = stable_request_id(
        context,
        "publish-event",
        &json!({
            "destination": plan.destination,
            "type": plan.event_type,
            "payload": plan.payload,
            "key": plan.key,
            "headers": plan.headers,
        }),
    );
    let effect_key = stable_request_id(
        context,
        "publish-event-effect",
        &Value::String(envelope_id.clone()),
    );
    let headers = plan
        .headers
        .into_iter()
        .map(|(name, value)| {
            value
                .as_str()
                .map(|value| (name.clone(), value.to_owned()))
                .ok_or_else(|| {
                    Error::Failed(format!("FLEKTOR.PUBLISH_EVENT.INVALID_HEADER: {name}"))
                })
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    Ok(ControlExecution::Complete(JsonMap::from_iter([
        ("published".into(), Value::Bool(false)),
        ("id".into(), Value::String(envelope_id)),
        ("effect_key".into(), Value::String(effect_key)),
        ("destination".into(), Value::String(plan.destination)),
        ("type".into(), Value::String(plan.event_type)),
        ("payload".into(), plan.payload),
        ("key".into(), plan.key.unwrap_or(Value::Null)),
        (
            "headers".into(),
            serde_json::to_value(headers).unwrap_or_else(|_| Value::Object(JsonMap::new())),
        ),
    ])))
}

async fn execute_human_task(
    operation: &ControlOperationContext<'_>,
    plan: HumanTaskPlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let node = operation.node;
    let input = operation.input;
    if plan
        .spec
        .deadline
        .and_then(|deadline| u64::try_from(deadline.as_millis()).ok())
        .is_some_and(|timeout_ms| timeout_ms > runtime.ports.limits.max_timer_ms)
    {
        return Err(Error::Failed(
            "FLEKTOR.HUMAN_TASK.TIMER_LIMIT: timeoutMs exceeds the Host maxTimerMs limit".into(),
        ));
    }
    let durable = runtime.durable_ports().map_err(core_error)?;
    let human_tasks = durable
        .human_tasks()
        .ok_or_else(|| Error::Failed("HumanTaskPort is required for kernel HUMAN_TASK".into()))?;
    let execution = context.execution.execution_ref().map_err(core_error)?;
    let mut spec = plan.spec;
    if spec.mode == HumanTaskMode::Post {
        let step = spec
            .step
            .as_ref()
            .ok_or_else(|| Error::Failed("post human task is missing its gated step".into()))?;
        if input.node_statuses().get(&step.node_id) != Some(&NodeExecutionState::Succeeded) {
            return Err(Error::Failed(
                "post human task cannot start before its gated step succeeds".into(),
            ));
        }
        spec.held_result = Some(HeldResultRef {
            node_id: step.node_id.clone(),
        });
    }

    let task = human_tasks
        .create_task(context, execution.clone(), &node.id, &spec)
        .await
        .map_err(core_error)?;

    if task.state.is_terminal() {
        let mut output = human_task_output(&task);
        if matches!(&task.state, HumanTaskState::Expired { .. }) {
            output.insert("timedOut".into(), Value::Bool(true));
        }
        return Ok(ControlExecution::Complete(output));
    }

    human_tasks
        .await_task(context, &execution, &spec.task_id)
        .await
        .map_err(core_error)?;

    Ok(ControlExecution::Suspend(SuspendRequest::HumanTask {
        task_id: spec.task_id.clone(),
        form_fingerprint: task.form_fingerprint.clone(),
        deadline: spec.deadline,
    }))
}

pub(crate) fn human_task_output(task: &HumanTaskRef) -> JsonMap {
    let mut output = JsonMap::from_iter([
        ("taskId".into(), Value::String(task.task_id.clone())),
        (
            "state".into(),
            Value::String(task.state.as_str().to_owned()),
        ),
    ]);
    if let HumanTaskState::Succeeded { input, .. } = &task.state {
        output.insert("input".into(), input.clone());
    }
    if let HumanTaskState::Rejected { reason, .. } = &task.state
        && let Some(reason) = reason
    {
        output.insert("reason".into(), Value::String(reason.clone()));
    }
    if let HumanTaskState::Cancelled { reason, .. } = &task.state {
        output.insert("reason".into(), Value::String(reason.clone()));
    }
    if let Some(digest) = task.completion_digest() {
        output.insert("completionDigest".into(), Value::String(digest.to_owned()));
    }
    output
}

async fn execute_lock(
    operation: &ControlOperationContext<'_>,
    plan: LockPlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let node = operation.node;
    let locks = runtime
        .ports
        .lock
        .as_ref()
        .ok_or_else(|| Error::Failed("LockPort is required for kernel LOCK".into()))?;
    let owner = lock_owner_token(context, &plan.key);

    let wake_node = context
        .execution
        .metadata
        .get("__flektor_control_node")
        .and_then(|value| serde_json::from_value::<NodeDefinition>(value.clone()).ok())
        .unwrap_or_else(|| node.clone());

    match plan.mode {
        LockMode::Acquire => {
            match locks
                .acquire_or_wait(
                    context,
                    LockAcquireRequest {
                        execution: context.execution.execution.clone(),
                        invocation_id: context.execution.invocation_id.clone(),
                        node: wake_node,
                        lock_key: plan.key.clone(),
                        owner_token: owner,
                        ttl: plan.ttl_ms.map(Duration::from_millis),
                        wait: plan.wait_ms.map(Duration::from_millis),
                        expected_revision: plan.expected_revision,
                    },
                )
                .await
                .map_err(core_error)?
            {
                LockAcquireResult::Acquired {
                    fencing_token,
                    revision,
                    expires_at,
                } => Ok(ControlExecution::Complete(JsonMap::from_iter([
                    ("acquired".into(), Value::Bool(true)),
                    ("revision".into(), Value::from(revision)),
                    ("fencing_token".into(), Value::from(fencing_token.0)),
                    (
                        "expires_at".into(),
                        expires_at.map_or(Value::Null, |at| Value::String(at.to_rfc3339())),
                    ),
                ]))),
                LockAcquireResult::Waiting {
                    wait_id,
                    expires_at,
                } => Ok(ControlExecution::Suspend(SuspendRequest::Lock {
                    lock_key: plan.key,
                    wait_id,
                    timeout: expires_at
                        .map(|at| (at - context.authority_now()).to_std().unwrap_or_default())
                        .unwrap_or_default(),
                })),
            }
        }
        LockMode::Release => {
            let fencing_token = plan
                .fencing_token
                .ok_or_else(|| Error::Failed("lock release requires fencing_token".into()))?;
            locks
                .release(context, &plan.key, &owner, &FencingToken(fencing_token))
                .await
                .map_err(core_error)?;
            Ok(ControlExecution::Complete(JsonMap::from_iter([(
                "released".into(),
                Value::Bool(true),
            )])))
        }
    }
}

fn lock_owner_token(context: &NodeContext, key: &str) -> String {
    stable_request_id(
        context,
        "lock-owner",
        &Value::String(format!("{}:{key}", context.execution.execution.canonical())),
    )
}

async fn execute_signal(
    operation: &ControlOperationContext<'_>,
    plan: SignalPlan,
) -> Result<JsonMap, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let durable = runtime.durable_ports().map_err(core_error)?;
    let control = durable.control().ok_or_else(|| {
        Error::Failed("ExecutionCommandPort is required for kernel SIGNAL".into())
    })?;
    let target = target_execution(context, &plan.target).map_err(core_error)?;
    let request_id = stable_request_id(context, &plan.name, &plan.payload);
    let receipt = control
        .signal(SignalRequest {
            execution: target,
            request_id: request_id.clone(),
            name: plan.name,
            handler_node: None,
            payload: plan.payload,
            on_conflict: match plan.on_conflict {
                SignalConflict::Overwrite => DurableSignalConflict::Overwrite,
                SignalConflict::Ignore => DurableSignalConflict::Ignore,
                SignalConflict::Enqueue => DurableSignalConflict::Enqueue,
            },
        })
        .await
        .map_err(core_error)?;
    Ok(JsonMap::from_iter([
        ("delivered".into(), Value::Bool(receipt.accepted)),
        ("duplicate".into(), Value::Bool(receipt.duplicate)),
        ("receipt".into(), Value::String(receipt.request_id)),
        ("sequence".into(), Value::from(receipt.sequence)),
        ("value".into(), receipt.value.unwrap_or(Value::Null)),
    ]))
}

async fn execute_promise(
    operation: &ControlOperationContext<'_>,
    plan: PromisePlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    if plan.mode == PromiseMode::Await
        && plan
            .timeout_ms
            .is_some_and(|timeout_ms| timeout_ms > runtime.ports.limits.max_timer_ms)
    {
        return Err(Error::Failed(
            "FLEKTOR.PROMISE.TIMER_LIMIT: timeoutMs exceeds the Host maxTimerMs limit".into(),
        ));
    }
    let durable = runtime.durable_ports().map_err(core_error)?;
    let promises = durable
        .promises()
        .ok_or_else(|| Error::Failed("DurablePromisePort is required for kernel PROMISE".into()))?;
    let execution = context.execution.execution_ref().map_err(core_error)?;
    let timeout = plan.timeout_ms.map(Duration::from_millis);

    match plan.mode {
        PromiseMode::Create => {
            let name = plan
                .name
                .ok_or_else(|| Error::Failed("promise create requires name".into()))?;
            let promise = PromiseRef::new(execution, name).map_err(core_error)?;
            let (record, token) = promises
                .create(context, promise, plan.ttl_ms.map(Duration::from_millis))
                .await
                .map_err(core_error)?;
            Ok(ControlExecution::Complete(JsonMap::from_iter([
                ("name".into(), Value::String(record.promise.name)),
                (
                    "token_digest".into(),
                    Value::String(
                        token.map_or_else(|| record.token_digest, |token| token.digest()),
                    ),
                ),
            ])))
        }
        PromiseMode::Await => {
            if let Some(spec) = plan.combinator {
                let composition = spec.build(execution).map_err(control_error)?;
                promises
                    .await_composition(context, composition.clone())
                    .await
                    .map_err(core_error)?;
                let view = promises
                    .peek_composition(context, &composition)
                    .await
                    .map_err(core_error)?;
                if view
                    .as_ref()
                    .is_none_or(|view| matches!(&view.outcome, CombinatorOutcome::Pending))
                {
                    return Ok(ControlExecution::Suspend(
                        SuspendRequest::PromiseComposition {
                            composition,
                            timeout,
                        },
                    ));
                }
                return Ok(ControlExecution::Complete(JsonMap::from_iter([(
                    "resolved".into(),
                    Value::Bool(true),
                )])));
            }
            let name = plan
                .name
                .ok_or_else(|| Error::Failed("promise await requires name or combinator".into()))?;
            let promise = PromiseRef::new(execution, name).map_err(core_error)?;
            promises
                .await_promise(context, &promise, timeout)
                .await
                .map_err(core_error)?;
            let view = promises.peek(context, &promise).await.map_err(core_error)?;
            if let Some(view) = view
                && let PromiseState::Resolved { value, .. } = view.state
            {
                return Ok(ControlExecution::Complete(JsonMap::from_iter([(
                    "value".into(),
                    value,
                )])));
            }
            Ok(ControlExecution::Suspend(SuspendRequest::Promise {
                promise,
                timeout,
            }))
        }
        PromiseMode::Resolve => {
            let token = plan
                .token
                .as_deref()
                .ok_or_else(|| Error::Failed("promise resolve requires token".into()))?
                .parse()
                .map_err(|_| Error::Failed("promise access denied".into()))?;
            let value = plan
                .value
                .ok_or_else(|| Error::Failed("promise resolve requires value".into()))?;
            let receipt = promises
                .resolve(context, &token, value)
                .await
                .map_err(|_| Error::Failed("promise access denied".into()))?;
            Ok(ControlExecution::Complete(JsonMap::from_iter([
                ("resolved".into(), Value::Bool(true)),
                ("duplicate".into(), Value::Bool(receipt.duplicate)),
                ("digest".into(), Value::String(token.digest())),
            ])))
        }
    }
}

async fn execute_for_each(
    operation: &ControlOperationContext<'_>,
    plan: ForEachPlan,
) -> Result<JsonMap, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let items = plan
        .items
        .as_array()
        .ok_or_else(|| Error::Failed("for_each.items must resolve to an array".into()))?;
    plan.validate_nested_limit(&[]).map_err(control_error)?;
    let durable = runtime.durable_ports().map_err(core_error)?;
    let state = durable
        .state()
        .ok_or_else(|| Error::Failed("StateStorePort is required for durable FOR_EACH".into()))?;
    let scope = workflow_scope(context)?;
    let progress_keys = items
        .iter()
        .enumerate()
        .map(|(index, _)| for_each_progress_key(context, &plan, index))
        .collect::<Result<Vec<_>, _>>()?;
    let progress = state
        .get_many(context, &scope, &progress_keys)
        .await
        .map_err(core_error)?;
    let mut results = vec![Value::Null; items.len()];
    let mut failed = Vec::new();
    let mut pending = Vec::new();
    for (index, key) in progress_keys.iter().enumerate() {
        if let Some(entry) = progress.get(key) {
            if let Some(result) = entry.value.get("result") {
                results[index] = result.clone();
            }
            if let Some(error) = entry.value.get("error") {
                failed.push(json!({"index": index, "error": error}));
            }
        } else {
            pending.push((index, items[index].clone()));
        }
    }

    let concurrency = plan.max_concurrency as usize;
    let body = Arc::new(plan.body.clone());
    let binding = Arc::new(plan.binding.clone());
    let completed = stream::iter(pending.into_iter().map(|(index, item)| {
        let body = Arc::clone(&body);
        let binding = Arc::clone(&binding);
        async move {
            let mut item_context = context.clone();
            item_context.execution.invocation_id =
                format!("{}:for_each:{}", context.execution.invocation_id, index);
            if concurrency > 1 {
                item_context.executor_slot = None;
            }
            let result = run_inline_body(&item_context, runtime, &body, &binding, &item).await;
            (index, result)
        }
    }))
    .buffer_unordered(concurrency);
    futures::pin_mut!(completed);
    while let Some((index, result)) = completed.next().await {
        match result {
            Ok(result) => {
                let key = &progress_keys[index];
                state
                    .apply(
                        context,
                        StateMutation {
                            scope: scope.clone(),
                            operations: vec![StateOperation::Set {
                                key: key.clone(),
                                value: json!({"result": result}),
                                expected_revision: Some(0),
                            }],
                            fencing_token: None,
                        },
                    )
                    .await
                    .map_err(core_error)?;
                results[index] = progress_value(state, context, &scope, key)
                    .await
                    .map_err(core_error)?
                    .and_then(|value| value.get("result").cloned())
                    .unwrap_or(Value::Null);
            }
            Err(error) if matches!(plan.on_error, ForEachErrorMode::Collect) => {
                let key = &progress_keys[index];
                state
                    .apply(
                        context,
                        StateMutation {
                            scope: scope.clone(),
                            operations: vec![StateOperation::Set {
                                key: key.clone(),
                                value: json!({"error": error}),
                                expected_revision: Some(0),
                            }],
                            fencing_token: None,
                        },
                    )
                    .await
                    .map_err(core_error)?;
                failed.push(json!({"index": index, "error": error}));
            }
            Err(error) => {
                return Err(Error::Failed(format!(
                    "for_each body failed at index {index}: {error}"
                )));
            }
        }
    }
    failed.sort_by_key(|entry| {
        entry
            .get("index")
            .and_then(Value::as_u64)
            .unwrap_or(u64::MAX)
    });
    let failed_count = failed.len();
    let aggregate = plan
        .aggregate
        .as_ref()
        .map(|aggregate| aggregate_for_each(&results, &failed, aggregate));
    let mut output = JsonMap::from_iter([
        ("results".into(), Value::Array(results)),
        ("failed".into(), Value::Array(failed)),
        (
            "completed".into(),
            Value::from(items.len().saturating_sub(failed_count)),
        ),
    ]);
    if let Some(aggregate) = aggregate {
        output.insert("aggregate".into(), aggregate);
    }
    Ok(output)
}

fn aggregate_for_each(results: &[Value], failed: &[Value], aggregate: &ForEachAggregate) -> Value {
    let failed_indices = failed
        .iter()
        .filter_map(|entry| entry.get("index").and_then(Value::as_u64))
        .collect::<CollectionsBTreeSet<_>>();
    match (aggregate.source, aggregate.mode) {
        (ForEachAggregateSource::Results, ForEachAggregateMode::Concat) => {
            let mut output = Vec::new();
            for (index, value) in results.iter().enumerate() {
                if failed_indices.contains(&(index as u64)) {
                    continue;
                }
                match value {
                    Value::Array(items) => output.extend(items.iter().cloned()),
                    value => output.push(value.clone()),
                }
            }
            Value::Array(output)
        }
        (ForEachAggregateSource::Failed, ForEachAggregateMode::Concat) => {
            let mut output = Vec::new();
            for value in failed {
                match value {
                    Value::Array(items) => output.extend(items.iter().cloned()),
                    value => output.push(value.clone()),
                }
            }
            Value::Array(output)
        }
        (ForEachAggregateSource::Results, ForEachAggregateMode::Join) => {
            let values = results
                .iter()
                .enumerate()
                .filter(|(index, _)| !failed_indices.contains(&(*index as u64)));
            if values.clone().all(|(_, value)| value.is_string()) {
                let byte_len = values
                    .clone()
                    .filter_map(|(_, value)| value.as_str())
                    .map(str::len)
                    .sum();
                let mut output = String::with_capacity(byte_len);
                for (_, value) in values {
                    if let Some(value) = value.as_str() {
                        output.push_str(value);
                    }
                }
                Value::String(output)
            } else {
                Value::Array(values.map(|(_, value)| value.clone()).collect())
            }
        }
        (ForEachAggregateSource::Failed, ForEachAggregateMode::Join) => {
            if failed.iter().all(Value::is_string) {
                let byte_len = failed.iter().filter_map(Value::as_str).map(str::len).sum();
                let mut output = String::with_capacity(byte_len);
                for value in failed.iter().filter_map(Value::as_str) {
                    output.push_str(value);
                }
                Value::String(output)
            } else {
                Value::Array(failed.to_vec())
            }
        }
        (ForEachAggregateSource::Results, ForEachAggregateMode::Pick) => {
            let selected = match aggregate.index {
                Some(index) if !failed_indices.contains(&(index as u64)) => results.get(index),
                Some(_) => None,
                None => results
                    .iter()
                    .enumerate()
                    .find(|(index, _)| !failed_indices.contains(&(*index as u64)))
                    .map(|(_, value)| value),
            };
            selected.cloned().unwrap_or(Value::Null)
        }
        (ForEachAggregateSource::Failed, ForEachAggregateMode::Pick) => aggregate
            .index
            .and_then(|index| failed.get(index))
            .or_else(|| aggregate.index.is_none().then(|| failed.first()).flatten())
            .cloned()
            .unwrap_or(Value::Null),
    }
}

fn for_each_progress_key(
    context: &NodeContext,
    plan: &ForEachPlan,
    index: usize,
) -> Result<StateKey, Error> {
    StateKey::user(format!(
        "__flektor.control.for_each.{}.{}",
        stable_request_id(context, "for_each", &plan.items),
        index
    ))
    .map_err(core_error)
}

fn while_progress_key(context: &NodeContext, plan: &WhilePlan) -> Result<StateKey, Error> {
    let identity = json!({
        "condition": &plan.condition,
        "body": &plan.body,
        "limit": plan.limit,
    });
    StateKey::user(format!(
        "__flektor.control.while.{}",
        stable_request_id(context, "while", &identity)
    ))
    .map_err(core_error)
}

async fn progress_value(
    state: &dyn StateStorePort,
    context: &NodeContext,
    scope: &StateScope,
    key: &StateKey,
) -> Result<Option<Value>, CoreError> {
    Ok(state
        .get(context, scope, key)
        .await?
        .map(|entry| entry.value))
}

async fn execute_try(
    operation: &ControlOperationContext<'_>,
    plan: TryPlan,
) -> Result<ControlExecution, Error> {
    let context = operation.context;
    let descriptor =
        json!({"body": plan.body, "compensate": plan.compensate, "finally": plan.finally});
    let control_id = stable_request_id(context, "try-control", &descriptor);
    Ok(ControlExecution::Control(ControlRequest::StartTry {
        control_id,
        parent_node: context
            .execution
            .metadata
            .get("__flektor_node")
            .and_then(Value::as_str)
            .unwrap_or(&context.execution.invocation_id)
            .to_string(),
        body: descriptor
            .get("body")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        compensate: descriptor
            .get("compensate")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        finally: descriptor
            .get("finally")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
    }))
}

fn execute_stream(context: &NodeContext, plan: &StreamPlan) -> Result<ControlExecution, Error> {
    let configuration = serde_json::json!({
        "schemaVersion": 1,
        "mode": plan.mode,
        "source": plan.source,
        "destination": plan.destination,
        "limits": plan.limits,
        "body": plan.body,
    });
    let control_id = stable_request_id(context, "stream-control", &configuration);
    let parent_node = context
        .execution
        .metadata
        .get("__flektor_node")
        .and_then(Value::as_str)
        .unwrap_or(&context.execution.invocation_id)
        .to_string();
    Ok(ControlExecution::Control(ControlRequest::StartStream {
        control_id,
        parent_node,
        configuration,
    }))
}

async fn execute_continue_as_new(
    operation: &ControlOperationContext<'_>,
    plan: ContinueAsNewPlan,
) -> Result<ContinueAsNew, Error> {
    let context = operation.context;
    let runtime = operation.runtime;
    let next_run_id = stable_request_id(context, "continue_as_new", &plan.event);
    let durable = runtime.durable_ports().map_err(core_error)?;
    let state = durable.state().ok_or_else(|| {
        Error::Failed("StateStorePort is required for CONTINUE_AS_NEW carry_state".into())
    })?;
    let scope = workflow_scope(context)?;
    let keys = plan
        .carry_state
        .iter()
        .map(|key| StateKey::user(key.clone()).map_err(core_error))
        .collect::<Result<Vec<_>, _>>()?;
    let entries = state
        .get_many(context, &scope, &keys)
        .await
        .map_err(core_error)?;
    let mut carried = serde_json::Map::new();
    for key in plan.carry_state {
        let state_key = StateKey::user(key.clone()).map_err(core_error)?;
        if let Some(entry) = entries.get(&state_key) {
            carried.insert(key, entry.value.clone());
        }
    }
    Ok(ContinueAsNew {
        next_run_id,
        event: plan.event,
        context: serde_json::json!({}),
        variables: Value::Object(carried),
        metadata: context
            .execution
            .workflow_timeout_at
            .map(|deadline| serde_json::json!({"workflowTimeoutAt": deadline}))
            .unwrap_or_else(|| serde_json::json!({})),
    })
}

fn workflow_scope(context: &NodeContext) -> Result<StateScope, Error> {
    let workflow_id = if context.execution.workflow_id.trim().is_empty() {
        context.execution.execution.execution_id.to_string()
    } else {
        context.execution.workflow_id.clone()
    };
    Ok(StateScope::Workflow(WorkflowStateScope {
        namespace: context.execution.namespace.clone(),
        environment: context.execution.environment.clone(),
        workflow_id,
    }))
}

fn target_execution(context: &NodeContext, target: &Value) -> Result<ExecutionRef, CoreError> {
    let object = target
        .as_object()
        .ok_or_else(|| CoreError::UnsupportedTarget {
            target: "signal target must be an object".into(),
        })?;
    if let Some(workflow) = object
        .get("workflow")
        .or_else(|| object.get("workflow_id"))
        .and_then(Value::as_str)
    {
        let current_workflow = if context.execution.workflow_id.is_empty() {
            context.execution.execution.execution_id.as_str()
        } else {
            context.execution.workflow_id.as_str()
        };
        if workflow == current_workflow {
            return Ok(context.execution.execution.clone());
        }
        return Err(CoreError::UnsupportedTarget {
            target: "signal workflow target requires a host workflow resolver".into(),
        });
    }
    let execution_id = object
        .get("execution_id")
        .or_else(|| object.get("executionId"))
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::UnsupportedTarget {
            target: "signal target needs execution_id".into(),
        })?;
    let run_id = object
        .get("run_id")
        .or_else(|| object.get("runId"))
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::UnsupportedTarget {
            target: "signal target needs run_id".into(),
        })?;
    ExecutionRef::new(execution_id, run_id)
}

fn stable_request_id(context: &NodeContext, operation: &str, payload: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update(context.execution.execution.canonical().as_bytes());
    hasher.update(context.execution.invocation_id.as_bytes());
    hasher.update(operation.as_bytes());
    hasher.update(serde_json::to_vec(payload).unwrap_or_default());
    format!("control:sha256:{}", hex::encode(hasher.finalize()))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Consume the typed error while converting it to the control boundary error"
)]
fn core_error(error: CoreError) -> Error {
    Error::Failed(error.to_string())
}

fn control_error(error: impl Display) -> Error {
    Error::Failed(error.to_string())
}

#[cfg(test)]
#[path = "commands_tests.rs"]
mod tests;
