use crate::contracts::platform::ExecutionPlatform;
use crate::execution_platform::DEFAULT_PLATFORM;
use crate::telemetry::Metrics;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::mem::take as MemTake;

use std::future::Future;
use std::time::Duration;

use crate::budget::DecisionBudget;
use crate::domain::context::DurableRng;
use crate::domain::context::NodeContext;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure, RetryHint as NodeRetryHint};
use crate::domain::expressions::{Env, ExpressionResolver};
use crate::domain::node::SuspendRequest;
use crate::domain::node::{BreakpointMode, OnMaxAttempts};
use crate::domain::node::{Output, RunOutcome};
use crate::domain::runtime::SecretMode;
use crate::domain::state::AttemptRecord;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::AttemptStatus;

use super::{backoff, decision, policy};
use crate::execute::retry::FailureResolution;
use crate::execute::retry::attempts::AttemptResult;
use crate::execute::retry::backoff::durable_jitter;
use crate::execute::retry::decision::{
    FailureResolutionInput, default_classifier_message, expiration_deadline, requested_behavior,
    resolve_failure_with,
};
use crate::execute::retry::{ErrorClass, Policy, RetryFailure, RetryInputs};

enum AttemptError<E> {
    Source(E),
    Message(String),
}

impl<E: RetryFailure> Display for AttemptError<E> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Source(error) => error.fmt(formatter),
            Self::Message(message) => formatter.write_str(message),
        }
    }
}

impl<E: RetryFailure> RetryFailure for AttemptError<E> {
    fn message(&self) -> String {
        match self {
            Self::Source(error) => error.message(),
            Self::Message(message) => message.clone(),
        }
    }

    fn unclassified_code(&self) -> ErrorCode {
        match self {
            Self::Source(error) => error.unclassified_code(),
            Self::Message(message) => decision::code_for(message),
        }
    }

    fn classified_failure(&self) -> Option<NodeFailure> {
        match self {
            Self::Source(error) => error.classified_failure(),
            Self::Message(_) => None,
        }
    }
}

fn retain_expired_retry_cause(resolution: &mut FailureResolution) {
    let original_code = resolution.failure.code;
    if original_code != ErrorCode::RetryExpired {
        resolution.failure.details.insert(
            "originalError".into(),
            serde_json::json!({
                "scope": "engine",
                "code": original_code.as_str(),
            }),
        );
    }
    resolution.failure.code = ErrorCode::RetryExpired;
    resolution.failure.message = "retry expiration reached".into();
}

pub async fn run<F, Fut, E>(
    context: &NodeContext,
    policy: Policy,
    timeout_ms: i32,
    attempt: F,
) -> (RunOutcome, AttemptResult, Option<String>)
where
    F: FnMut(NodeContext) -> Fut,
    Fut: Future<Output = Result<RunOutcome, E>>,
    E: RetryFailure,
{
    run_with_inputs_on_platform(
        &DEFAULT_PLATFORM,
        context,
        policy,
        timeout_ms,
        RetryInputs::default(),
        attempt,
    )
    .await
}

pub async fn run_with_inputs<F, Fut, E>(
    context: &NodeContext,
    policy: Policy,
    timeout_ms: i32,
    inputs: RetryInputs,
    attempt: F,
) -> (RunOutcome, AttemptResult, Option<String>)
where
    F: FnMut(NodeContext) -> Fut,
    Fut: Future<Output = Result<RunOutcome, E>>,
    E: RetryFailure,
{
    run_with_inputs_on_platform(
        &DEFAULT_PLATFORM,
        context,
        policy,
        timeout_ms,
        inputs,
        attempt,
    )
    .await
}

pub(crate) async fn run_with_inputs_on_platform<F, Fut, E>(
    platform: &dyn ExecutionPlatform,
    context: &NodeContext,
    policy: Policy,
    timeout_ms: i32,
    inputs: RetryInputs,
    mut attempt: F,
) -> (RunOutcome, AttemptResult, Option<String>)
where
    F: FnMut(NodeContext) -> Fut,
    Fut: Future<Output = Result<RunOutcome, E>>,
    E: RetryFailure,
{
    let policy = policy::normalize_policy(policy);
    let retry_started_at = context.now();
    let retry_deadline = policy
        .expiration
        .and_then(|expiration| expiration_deadline(retry_started_at, expiration));
    let retry_deadline = inputs.retry_deadline_at.or(retry_deadline);
    let initial_attempt = inputs.initial_attempt.max(0).min(policy.max_attempts);
    let mut result = AttemptResult {
        attempt: initial_attempt,
        max_attempts: policy.max_attempts,
        history: inputs.initial_history.clone(),
        failure: None,
        finished_at: None,
        retry_deadline_at: retry_deadline,
        retry_scheduled: false,
        debug_suspension: false,
    };
    let mut last_err = None;

    for current in initial_attempt.saturating_add(1)..=policy.max_attempts {
        result.attempt = current;
        if context.is_cancelled() {
            return (
                RunOutcome::Complete(Output::default()),
                result,
                Some(last_err.unwrap_or_else(|| "context canceled".into())),
            );
        }

        if current > 1 && retry_deadline.is_some_and(|deadline| context.now() >= deadline) {
            let original_code = result
                .history
                .last()
                .and_then(|record| record.failure.as_ref())
                .map(|failure| failure.code);
            let mut failure = NodeFailure::new(
                ErrorCode::RetryExpired,
                "retry expiration reached",
                match policy.on_max_attempts {
                    OnMaxAttempts::Pause => FailureBehavior::Pause {
                        reason: "retry expiration reached".into(),
                    },
                    OnMaxAttempts::Fail => FailureBehavior::Fail,
                },
            );
            if let Some(original_code) = original_code
                && original_code != ErrorCode::RetryExpired
            {
                failure.details.insert(
                    "originalError".into(),
                    serde_json::json!({
                        "scope": "engine",
                        "code": original_code.as_str(),
                    }),
                );
            }
            failure.retry_hint = None;
            result.failure = Some(FailureResolution {
                failure: failure.clone(),
                requested: failure.behavior.clone(),
                applied: failure.behavior.clone(),
            });
            result.history.push(AttemptRecord {
                attempt: current,
                status: AttemptStatus::Failed,
                at: context.now(),
                error: failure.message.clone(),
                failure: Some(failure),
                ..AttemptRecord::default()
            });
            result.finished_at = Some(context.now());
            last_err = Some("retry expiration reached".into());
            return (RunOutcome::Complete(Output::default()), result, last_err);
        }

        let budget = time_budget(context, timeout_ms);
        if budget == Budget::Expired {
            result.history.push(AttemptRecord {
                attempt: current,
                status: AttemptStatus::Failed,
                at: context.now(),
                error: DEADLINE_EXPIRED.to_string(),
                failure: None,
                ..AttemptRecord::default()
            });
            result.finished_at = Some(context.now());
            return (
                RunOutcome::Complete(Output::default()),
                result,
                Some(DEADLINE_EXPIRED.to_string()),
            );
        }

        let child = context.cancellation.child_token();
        let node_context = NodeContext {
            cancellation: child.clone(),
            execution: {
                let mut execution = context.execution.clone();
                execution.attempt = current as i64;
                execution
            },
            clock: context.clock.clone(),
            control_receipt: None,
            executor_slot: context.executor_slot.clone(),
        };
        let attempt_started_at = context.now();
        let attempt_clock = platform.monotonic_now();
        let outcome = if let Budget::Within(timeout) = budget {
            let fut = attempt(node_context);
            tokio::pin!(fut);
            tokio::select! {
                inner = &mut fut => inner.map_err(AttemptError::Source),
                () = platform.sleep(timeout) => {
                    child.cancel();
                    Err(AttemptError::Message("deadline exceeded".into()))
                },
                () = context.cancellation.cancelled() => {
                    child.cancel();
                    Err(AttemptError::Message("context canceled".into()))
                },
            }
        } else {
            tokio::select! {
                result = attempt(node_context) => result.map_err(AttemptError::Source),
                () = context.cancellation.cancelled() => Err(AttemptError::Message("context canceled".into())),
            }
        };

        let attempt_duration_ms = attempt_clock.elapsed().as_secs_f64() * 1000.0;
        if let Some(slot) = &context.executor_slot {
            slot.ensure_held().await;
        }
        match outcome {
            Ok(RunOutcome::ContinueAsNew(request)) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Succeeded,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::ContinueAsNew(request),
                );
            }
            Ok(RunOutcome::Suspend(request)) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Suspended,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::Suspend(request),
                );
            }
            Ok(RunOutcome::SuspendWithExtensionState {
                request,
                state_patch,
            }) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Suspended,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::SuspendWithExtensionState {
                        request,
                        state_patch,
                    },
                );
            }
            Ok(RunOutcome::Control(request)) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Suspended,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::Control(request),
                );
            }
            Ok(RunOutcome::Complete(output)) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Succeeded,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::Complete(output),
                );
            }
            Ok(RunOutcome::CompleteWithState {
                output,
                state_mutation,
            }) => {
                return finish_attempt(
                    context,
                    &mut result,
                    current,
                    AttemptStatus::Succeeded,
                    attempt_started_at,
                    attempt_duration_ms,
                    RunOutcome::CompleteWithState {
                        output,
                        state_mutation,
                    },
                );
            }
            Err(err) => {
                if let Some(returned) = record_failure(RecordFailureInput {
                    platform,
                    policy: &policy,
                    context,
                    current,
                    timeout_ms,
                    inputs: &inputs,
                    retry_started_at,
                    retry_deadline,
                    attempt_started_at,
                    attempt_duration_ms,
                    err,
                    result: &mut result,
                    last_err: &mut last_err,
                })
                .await
                {
                    return returned;
                }
            }
        }
    }
    (RunOutcome::Complete(Output::default()), result, last_err)
}

fn finish_attempt(
    context: &NodeContext,
    result: &mut AttemptResult,
    current: i32,
    status: AttemptStatus,
    started_at: DateTime<Utc>,
    execution_duration_ms: f64,
    outcome: RunOutcome,
) -> (RunOutcome, AttemptResult, Option<String>) {
    result.failure = None;
    result.finished_at = Some(context.now());
    result.history.push(AttemptRecord {
        attempt: current,
        status,
        at: context.now(),
        started_at: Some(started_at),
        execution_duration_ms: Some(execution_duration_ms),
        ..AttemptRecord::default()
    });
    (outcome, MemTake(result), None)
}

struct RecordFailureInput<'a, E> {
    platform: &'a dyn ExecutionPlatform,
    policy: &'a Policy,
    context: &'a NodeContext,
    current: i32,
    timeout_ms: i32,
    inputs: &'a RetryInputs,
    retry_started_at: DateTime<Utc>,
    retry_deadline: Option<DateTime<Utc>>,
    attempt_started_at: DateTime<Utc>,
    attempt_duration_ms: f64,
    err: E,
    result: &'a mut AttemptResult,
    last_err: &'a mut Option<String>,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: expiration resolution is recorded."
)]
async fn record_failure<E: RetryFailure>(
    input: RecordFailureInput<'_, E>,
) -> Option<(RunOutcome, AttemptResult, Option<String>)> {
    let RecordFailureInput {
        platform,
        policy,
        context,
        current,
        timeout_ms,
        inputs,
        retry_started_at,
        retry_deadline,
        attempt_started_at,
        attempt_duration_ms,
        err,
        result,
        last_err,
    } = input;
    let message = err.message();
    *last_err = Some(message.clone());
    let classified_failure = err.classified_failure();
    let application_code = classified_failure
        .as_ref()
        .and_then(NodeFailure::operation_code);
    let code = classified_failure
        .as_ref()
        .map_or_else(|| err.unclassified_code(), |failure| failure.code);
    let error_class = classified_failure.as_ref().map_or_else(
        || default_classifier_message(&message),
        ErrorClass::from_failure,
    );
    let requested = classified_failure.as_ref().map_or_else(
        || requested_behavior(policy, &message, code),
        |failure| {
            // An explicit `retryOn` filter wins over the classification of the connector.
            if failure.behavior == FailureBehavior::Fail
                && matches!(failure.code, ErrorCode::NodeFailed | ErrorCode::NodeTimeout)
                && policy.retry_on_configured
                && decision::should_retry(policy, code, &message, error_class.clone())
            {
                FailureBehavior::retry()
            } else {
                failure.behavior.clone()
            }
        },
    );
    let retry_if = policy.retry_if.as_ref().map(|expression| {
        evaluate_retry_if(
            expression,
            inputs,
            context,
            current,
            application_code.unwrap_or_else(|| code.as_str()),
            &message,
        )
    });
    let resolution = resolve_failure_with(FailureResolutionInput {
        policy,
        current,
        code,
        message: message.clone(),
        classified: classified_failure,
        requested,
        error_class,
        retry_if,
        retry_hint: err.retry_hint(),
    });
    let expired = retry_deadline.is_some_and(|deadline| context.now() >= deadline)
        || decision::expiration_reached(policy, Some(retry_started_at), Some(context.now()));
    let resolution = if expired && matches!(resolution.applied, FailureBehavior::Retry { .. }) {
        let mut expired_resolution = resolution;
        retain_expired_retry_cause(&mut expired_resolution);
        expired_resolution.applied = match policy.on_max_attempts {
            OnMaxAttempts::Pause => FailureBehavior::Pause {
                reason: format!("retry expiration reached: {message}"),
            },
            OnMaxAttempts::Fail => FailureBehavior::Fail,
        };
        *last_err = Some("retry expiration reached".into());
        expired_resolution
    } else {
        resolution
    };
    let persisted_failure = resolution.persisted_failure();
    let should_continue = matches!(resolution.applied, FailureBehavior::Retry { .. });
    result.history.push(AttemptRecord {
        attempt: current,
        status: if should_continue {
            AttemptStatus::Retrying
        } else {
            AttemptStatus::Failed
        },
        error: message,
        at: context.now(),
        started_at: Some(attempt_started_at),
        execution_duration_ms: Some(attempt_duration_ms),
        failure: Some(persisted_failure),
        ..AttemptRecord::default()
    });
    result.failure = Some(resolution.clone());
    Metrics::node_failure_behavior(resolution.applied.label());
    let debug_suspension = match inputs.breakpoint {
        Some(BreakpointMode::Failure) => true,
        Some(BreakpointMode::Exhausted) => current >= policy.max_attempts && !should_continue,
        None => false,
    };
    if debug_suspension {
        result.debug_suspension = true;
        result.finished_at = Some(context.now());
        return Some((
            RunOutcome::Complete(Output::default()),
            MemTake(result),
            last_err.clone(),
        ));
    }
    if !should_continue || context.is_cancelled() {
        result.finished_at = Some(context.now());
        return Some((
            RunOutcome::Complete(Output::default()),
            MemTake(result),
            last_err.clone(),
        ));
    }
    let delay = retry_delay(policy, current, &resolution, context);
    if !retry_fits_deadline(context.now(), delay, retry_deadline) {
        let mut expired_resolution = resolution;
        retain_expired_retry_cause(&mut expired_resolution);
        expired_resolution.applied = match policy.on_max_attempts {
            OnMaxAttempts::Pause => FailureBehavior::Pause {
                reason: "retry expiration reached".into(),
            },
            OnMaxAttempts::Fail => FailureBehavior::Fail,
        };
        let persisted_failure = expired_resolution.persisted_failure();
        if let Some(record) = result.history.last_mut() {
            record.status = AttemptStatus::Failed;
            record.error.clone_from(&expired_resolution.failure.message);
            record.failure = Some(persisted_failure);
        }
        result.failure = Some(expired_resolution);
        *last_err = Some("retry expiration reached".into());
        result.finished_at = Some(context.now());
        Metrics::node_failure_behavior(
            result
                .failure
                .as_ref()
                .expect("expiration resolution is recorded")
                .applied
                .label(),
        );
        return Some((
            RunOutcome::Complete(Output::default()),
            MemTake(result),
            last_err.clone(),
        ));
    }
    if !retry_admitted(context, timeout_ms, delay) {
        *last_err = Some(DEADLINE_EXPIRED.into());
        result.history.push(AttemptRecord {
            attempt: current,
            status: AttemptStatus::Failed,
            error: DEADLINE_EXPIRED.into(),
            at: context.now(),
            failure: Some(NodeFailure::new(
                ErrorCode::DeadlineExpired,
                DEADLINE_EXPIRED,
                FailureBehavior::Fail,
            )),
            ..AttemptRecord::default()
        });
        result.finished_at = Some(context.now());
        Metrics::retry_denied_by_budget();
        return Some((
            RunOutcome::Complete(Output::default()),
            MemTake(result),
            last_err.clone(),
        ));
    }
    if inputs.durable {
        result.retry_scheduled = true;
        return Some((
            RunOutcome::Suspend(SuspendRequest::Retry {
                duration: delay,
                deadline_at: retry_deadline,
            }),
            MemTake(result),
            None,
        ));
    }
    if !delay.is_zero() && !wait_for_retry(platform, context, delay).await {
        let message = if context.is_cancelled() {
            "context canceled"
        } else {
            DEADLINE_EXPIRED
        };
        *last_err = Some(message.into());
        result.history.push(AttemptRecord {
            attempt: current,
            status: AttemptStatus::Failed,
            error: message.into(),
            at: context.now(),
            failure: Some(NodeFailure::new(
                if context.is_cancelled() {
                    ErrorCode::Cancelled
                } else {
                    ErrorCode::DeadlineExpired
                },
                message,
                FailureBehavior::Fail,
            )),
            ..AttemptRecord::default()
        });
        result.finished_at = Some(context.now());
        return Some((
            RunOutcome::Complete(Output::default()),
            MemTake(result),
            last_err.clone(),
        ));
    }
    None
}

async fn wait_for_retry(
    platform: &dyn ExecutionPlatform,
    context: &NodeContext,
    delay: Duration,
) -> bool {
    let sleep = platform.sleep(delay);
    tokio::pin!(sleep);
    match budget_remaining(context) {
        Some(remaining) => {
            if remaining.is_zero() {
                return false;
            }
            tokio::select! {
                () = context.cancellation.cancelled() => false,
                () = &mut sleep => true,
                () = platform.sleep(remaining) => false,
            }
        }
        None => {
            tokio::select! {
                () = context.cancellation.cancelled() => false,
                () = &mut sleep => true,
            }
        }
    }
}

fn retry_delay(
    policy: &Policy,
    current: i32,
    resolution: &FailureResolution,
    context: &NodeContext,
) -> Duration {
    let applied = &resolution.applied;
    let FailureBehavior::Retry { next_delay_ms } = applied else {
        return Duration::ZERO;
    };
    if let Some(NodeRetryHint::RetryAfter { delay_ms }) = resolution.failure.retry_hint.as_ref() {
        return Duration::from_millis(*delay_ms);
    }
    let ceiling = backoff::backoff_ceiling(policy, current)
        .min(policy.max_next_delay.unwrap_or(Duration::MAX));
    let requested = next_delay_ms.map_or(ceiling, Duration::from_millis);
    let ceiling = ceiling.min(requested);
    let seed = context
        .execution
        .random_seed
        .unwrap_or_else(|| DurableRng::derive_execution_seed(&context.execution.execution));
    let invocation_seed =
        DurableRng::derive_node_seed(seed, &context.execution.invocation_id, current);
    let mut rng = DurableRng::new(invocation_seed);
    durable_jitter(ceiling, &mut rng)
}

pub(super) fn retry_fits_deadline(
    now: DateTime<Utc>,
    delay: Duration,
    deadline: Option<DateTime<Utc>>,
) -> bool {
    deadline.is_none_or(|deadline| {
        chrono::Duration::from_std(delay)
            .ok()
            .and_then(|duration| now.checked_add_signed(duration))
            .is_some_and(|next_attempt| next_attempt < deadline)
    })
}

fn evaluate_retry_if(
    expression: &JsonMap,
    inputs: &RetryInputs,
    context: &NodeContext,
    current: i32,
    code: &str,
    message: &str,
) -> bool {
    let mut errors = HashMap::new();
    errors.insert(
        "__current__".into(),
        serde_json::json!({
            "code": code,
            "message": message,
            "attempt": current,
        }),
    );
    let mut statuses: HashMap<String, String> = HashMap::new();
    statuses.insert(inputs.node_id.clone(), "failed".into());
    let outputs = HashMap::new();
    let empty = JsonMap::new();
    let mut execution = context.execution.clone();
    execution.attempt = current as i64;
    let event = inputs
        .event
        .as_deref()
        .map_or(Value::Null, |event| Value::Object(event.clone()));
    let environment = Env {
        event: &event,
        context: &Value::Null,
        outputs: &outputs,
        errors: &errors,
        statuses: &statuses,
        secrets: SecretMode::Deny,
        cache_generation: 0,
        variables: &empty,
        config: &empty,
        consts: &empty,
        execution: &execution,
        item: None,
        accumulator: None,
        current_output: None,
        strict_null_comparisons: inputs.strict_null_comparisons,
        ..Env::empty()
    };
    ExpressionResolver::evaluate(&Value::Object(expression.clone()), &environment).unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Budget {
    Expired,
    Within(Duration),
    Unbounded,
}

pub const DEADLINE_EXPIRED: &str = "execution deadline expired";

fn budget_remaining(context: &NodeContext) -> Option<Duration> {
    let budget = DecisionBudget::from_execution(&context.execution)?;
    let remaining = budget.remaining(context.now());
    Some(remaining.to_std().unwrap_or_default())
}

pub(super) fn time_budget(context: &NodeContext, timeout_ms: i32) -> Budget {
    let node_timeout = (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms as u64));
    let deadline_remaining = match budget_remaining(context) {
        Some(remaining) if remaining.is_zero() => return Budget::Expired,
        other => other,
    };
    match (node_timeout, deadline_remaining) {
        (Some(node), Some(remaining)) => Budget::Within(node.min(remaining)),
        (Some(node), None) => Budget::Within(node),
        (None, Some(remaining)) => Budget::Within(remaining),
        (None, None) => Budget::Unbounded,
    }
}

pub(super) fn retry_admitted(context: &NodeContext, timeout_ms: i32, delay: Duration) -> bool {
    let Some(remaining) = budget_remaining(context) else {
        return true;
    };
    let Some(after_backoff) = remaining.checked_sub(delay) else {
        return false;
    };
    if after_backoff.is_zero() {
        return false;
    }
    if timeout_ms <= 0 {
        return true;
    }
    after_backoff >= Duration::from_millis(timeout_ms as u64)
}
