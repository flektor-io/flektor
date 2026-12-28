use crate::domain::context::{Clock, ExecutionContext};
use crate::domain::utils::JsonMap;
use rand::rngs::StdRng as RngsStdRng;

use crate::execute::retry::{
    Budget, DEADLINE_EXPIRED, ErrorClass, FailureResolution, Policy, RetryFailure, backoff,
    backoff_ceiling, code_for, default_classifier_message, default_policy, normalize_policy,
    policy_from_map, policy_from_node, retry_admitted, run, run_with_inputs, should_retry,
    time_budget,
};
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

use super::{RetryInputs, decision, execution};
use crate::domain::context::NodeContext;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure, RetryHint};
use crate::domain::node::{
    BreakpointMode, NodeDefinition, OnMaxAttempts, RetryPolicy, RunOutcome, SuspendRequest,
};
use rand::SeedableRng;
use serde_json::{Value, json};

fn map(value: Value) -> JsonMap {
    match value {
        Value::Object(value) => value,
        _ => JsonMap::new(),
    }
}

fn budget_context(window_ms: i64, reserve_ms: u32) -> NodeContext {
    let context = NodeContext::new();
    let now = context.now();
    NodeContext {
        execution: ExecutionContext {
            deadline_at: Some(now + chrono::Duration::milliseconds(window_ms)),
            budget_reserve_ms: Some(reserve_ms),
            ..ExecutionContext::default()
        },
        ..context
    }
}

#[test]
fn the_budget_bounds_a_generous_node_timeout() {
    let context = budget_context(90, 10);
    assert!(matches!(
        time_budget(&context, 5_000),
        Budget::Within(remaining) if remaining <= Duration::from_millis(80)
            && remaining > Duration::from_millis(70)
    ));
}

#[test]
fn the_budget_never_extends_a_tighter_node_timeout() {
    let context = budget_context(810, 10);
    assert_eq!(
        time_budget(&context, 30),
        Budget::Within(Duration::from_millis(30))
    );
}

#[test]
fn without_a_budget_the_declared_timeout_is_untouched() {
    let context = NodeContext::new();
    assert_eq!(
        time_budget(&context, 5_000),
        Budget::Within(Duration::from_millis(5_000))
    );
    assert_eq!(time_budget(&context, 0), Budget::Unbounded);
}

#[test]
fn a_reserve_that_covers_the_window_expires_the_budget() {
    let context = budget_context(10, 10);
    assert_eq!(time_budget(&context, 5_000), Budget::Expired);
}

#[test]
fn a_retry_that_cannot_finish_within_the_remainder_is_not_admitted() {
    let context = budget_context(120, 10);
    assert!(!retry_admitted(&context, 200, Duration::ZERO));
    assert!(!retry_admitted(&context, 80, Duration::from_millis(60)));
}

#[test]
fn a_retry_that_fits_the_remainder_is_admitted() {
    let context = budget_context(500, 10);
    assert!(retry_admitted(&context, 200, Duration::from_millis(50)));
}

#[test]
fn without_a_budget_every_retry_is_admitted() {
    let context = NodeContext::new();
    assert!(retry_admitted(&context, 5_000, Duration::from_millis(500)));
}

#[derive(Debug)]
struct ClassifiedTestError(NodeFailure);

impl Display for ClassifiedTestError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        self.0.fmt(formatter)
    }
}

impl RetryFailure for ClassifiedTestError {
    fn classified_failure(&self) -> Option<NodeFailure> {
        Some(self.0.clone())
    }
}

#[test]
fn failure_resolution_helpers_distinguish_pause_termination_and_failure() {
    // Arrange
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::Fail);
    let resolution = FailureResolution {
        failure: failure.clone(),
        requested: FailureBehavior::Fail,
        applied: FailureBehavior::Fail,
    };
    let terminated = FailureResolution {
        failure,
        requested: FailureBehavior::Terminate {
            reason: "stop".into(),
        },
        applied: FailureBehavior::Terminate {
            reason: "stop".into(),
        },
    };

    // Act
    let persisted = resolution.persisted_failure();

    // Assert
    assert_eq!(persisted.behavior, FailureBehavior::Fail);
    assert!(!resolution.is_pause());
    assert!(!resolution.is_terminate());
    assert!(resolution.pause_reason().is_none());
    assert!(terminated.is_terminate());
    assert_eq!(terminated.pause_reason(), None);
}

#[tokio::test]
async fn a_classified_pause_is_applied_without_retrying() {
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 5;
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "credentials expired",
        FailureBehavior::Pause {
            reason: "renew credentials".into(),
        },
    );
    let (_outcome, result, error) = run(&context, policy, 0, move |_context| {
        let counter = counter.clone();
        let failure = failure.clone();
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            Err::<RunOutcome, _>(ClassifiedTestError(failure))
        }
    })
    .await;

    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(error.as_deref(), Some("[NODE_FAILED] <redacted>"));
    let resolution = result.failure.expect("classified decision");
    assert!(resolution.is_pause());
    assert_eq!(resolution.pause_reason(), Some("renew credentials"));
    assert_eq!(
        result.history[0].failure.as_ref().unwrap().behavior,
        resolution.applied
    );
}

#[tokio::test]
async fn retry_delay_is_capped_by_policy_and_backoff() {
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::from_millis(50);
    policy.max_backoff = Duration::from_millis(50);
    policy.max_next_delay = Some(Duration::from_millis(10));
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "transient",
        FailureBehavior::Retry {
            next_delay_ms: Some(1000),
        },
    );
    let started = Instant::now();
    let (_outcome, result, _error) = run(&context, policy, 0, move |_context| {
        let failure = failure.clone();
        async move { Err::<RunOutcome, _>(ClassifiedTestError(failure)) }
    })
    .await;
    assert_eq!(result.history.len(), 2);
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(result.failure.unwrap().is_pause());
}

#[tokio::test]
async fn cancellation_interrupts_backoff_without_waiting_for_the_delay() {
    // Arrange
    let context = NodeContext::new();
    let cancellation = context.cancellation.clone();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::from_secs(30);
    policy.max_backoff = Duration::from_secs(30);
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
    let started = Instant::now();
    let (attempt_started_tx, attempt_started_rx) = oneshot::channel();

    // Act
    let task = tokio::spawn({
        let context = context.clone();
        let mut attempt_started_tx = Some(attempt_started_tx);
        async move {
            run(&context, policy, 0, move |_context| {
                let failure = failure.clone();
                let attempt_started_tx = attempt_started_tx.take();
                async move {
                    if let Some(attempt_started_tx) = attempt_started_tx {
                        let _ = attempt_started_tx.send(());
                    }
                    Err::<RunOutcome, _>(ClassifiedTestError(failure))
                }
            })
            .await
        }
    });
    attempt_started_rx
        .await
        .expect("first retry attempt starts");
    cancellation.cancel();
    let (_outcome, result, error) = task.await.expect("retry task completes");

    // Assert
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(error.as_deref(), Some("context canceled"));
    assert_eq!(result.history.len(), 2);
    assert_eq!(
        result.history[1].failure.as_ref().unwrap().code,
        ErrorCode::Cancelled
    );
}

#[test]
fn a_policy_map_falls_back_to_the_defaults_field_by_field() {
    let empty = policy_from_map(&JsonMap::new());
    let defaults = default_policy();
    assert_eq!(empty.max_attempts, defaults.max_attempts);
    assert_eq!(empty.initial_backoff, defaults.initial_backoff);
    assert_eq!(empty.max_backoff, defaults.max_backoff);
    assert!(!empty.retry_on_configured);

    let partial = policy_from_map(&map(json!({"maxAttempts": 4})));
    assert_eq!(partial.max_attempts, 4);
    assert_eq!(partial.max_backoff, defaults.max_backoff);
}

#[test]
fn policy_maps_and_node_retries_normalize_every_supported_wire_field() {
    let policy = policy_from_map(&map(json!({
        "maxAttempts": 4.5,
        "initialBackoffMs": 11.0,
        "maxBackoffMs": 33,
        "backoffMultiplier": 0.5,
        "onMaxAttempts": "fail",
        "maxNextDelayMs": -2,
        "retryOn": {
            "httpStatus": [503, 504.5, "bad"],
            "errors": [" timeout ", "", 3]
        }
    })));
    assert_eq!(policy.max_attempts, 1);
    assert_eq!(policy.initial_backoff, Duration::from_millis(11));
    assert_eq!(policy.max_backoff, Duration::from_millis(33));
    assert_eq!(policy.backoff_multiplier, 2.0);
    assert_eq!(policy.on_max_attempts, OnMaxAttempts::Fail);
    assert_eq!(policy.max_next_delay, None);
    assert_eq!(policy.retry_on.http_status, vec![503]);
    assert_eq!(policy.retry_on.errors, vec!["timeout"]);

    let mut node = NodeDefinition::default();
    node.policies.retries = Some(RetryPolicy {
        max_attempts: 2,
        backoff_ms: 5,
        max_backoff_ms: Some(20),
        backoff_multiplier: Some(1.5),
        retry_on: None,
        on_max_attempts: OnMaxAttempts::Pause,
        max_next_delay_ms: Some(9),
        expiration_ms: None,
        non_retryable: None,
        retry_if: None,
    });
    let from_node = policy_from_node(&node);
    assert_eq!(from_node.max_attempts, 2);
    assert_eq!(from_node.max_next_delay, Some(Duration::from_millis(9)));
}

#[tokio::test]
async fn non_retryable_exact_code_stops_before_the_next_attempt() {
    // Arrange
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 5;
    policy.non_retryable = vec!["EXECUTION_CONFLICT".into()];
    let failure = NodeFailure::new(
        ErrorCode::ExecutionConflict,
        "permanent",
        FailureBehavior::retry(),
    );

    // Act
    let (_, result, _) = run(&context, policy, 0, move |_| {
        let counter = counter.clone();
        let failure = failure.clone();
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            Err::<RunOutcome, _>(ClassifiedTestError(failure))
        }
    })
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        result
            .failure
            .expect("non-retryable resolution")
            .failure
            .code,
        ErrorCode::RetryNonRetryable
    );
}

#[tokio::test]
async fn non_retryable_category_stops_before_the_next_attempt() {
    // Arrange
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 5;
    policy.non_retryable = vec!["category:conflict".into()];
    let failure = NodeFailure::new(
        ErrorCode::ExecutionConflict,
        "conflict",
        FailureBehavior::retry(),
    );

    // Act
    let (_, result, _) = run(&context, policy, 0, move |_| {
        let counter = counter.clone();
        let failure = failure.clone();
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            Err::<RunOutcome, _>(ClassifiedTestError(failure))
        }
    })
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        result.failure.expect("category resolution").failure.code,
        ErrorCode::RetryNonRetryable
    );
}

#[tokio::test]
async fn retry_if_uses_the_error_and_event_envelopes() {
    // Arrange
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::ZERO;
    policy.retry_if = Some(map(json!({
        "$and": [
            {"$eq": ["@error.code", "NODE_FAILED"]},
            {"$eq": ["@event.allow", true]}
        ]
    })));
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();

    // Act
    let (_, result, _) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            event: Some(Arc::new(map(json!({"allow": false})))),
            node_id: "worker".into(),
            ..super::RetryInputs::default()
        },
        move |_| {
            let counter = counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        result.failure.expect("predicate resolution").failure.code,
        ErrorCode::RetryNonRetryable
    );
}

#[tokio::test]
async fn retry_if_evaluation_error_fails_closed() {
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::ZERO;
    policy.retry_if = Some(map(json!({
        "$math": { "formula": "sin(1)" }
    })));
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();

    let (_, result, _) = run(&context, policy, 0, move |_| {
        let counter = counter.clone();
        let failure = failure.clone();
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            Err::<RunOutcome, _>(ClassifiedTestError(failure))
        }
    })
    .await;

    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        result.failure.expect("predicate resolution").failure.code,
        ErrorCode::RetryNonRetryable
    );
}

#[tokio::test]
async fn strict_null_mode_rejects_null_retry_predicates_without_changing_legacy_mode() {
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::ZERO;
    policy.retry_if = Some(map(json!({"$neq": ["@event.status", "approved"]})));
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
    let strict_calls = Arc::new(AtomicUsize::new(0));
    let strict_counter = strict_calls.clone();
    let (_, strict_result, _) = run_with_inputs(
        &context,
        policy.clone(),
        0,
        RetryInputs {
            event: Some(Arc::new(map(json!({"status": null})))),
            strict_null_comparisons: true,
            ..RetryInputs::default()
        },
        move |_| {
            let counter = strict_counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    let legacy_calls = Arc::new(AtomicUsize::new(0));
    let legacy_counter = legacy_calls.clone();
    let (_, legacy_result, _) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            event: Some(Arc::new(map(json!({"status": null})))),
            ..RetryInputs::default()
        },
        move |_| {
            let counter = legacy_counter.clone();
            let failure =
                NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    assert_eq!(strict_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        strict_result
            .failure
            .expect("strict retry predicate")
            .failure
            .code,
        ErrorCode::RetryNonRetryable
    );
    assert_eq!(legacy_calls.load(Ordering::Relaxed), 2);
    assert_eq!(legacy_result.attempt, 2);
}

#[tokio::test]
async fn a_true_retry_if_keeps_the_retry_policy() {
    // Arrange
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::ZERO;
    policy.retry_if = Some(map(json!({
        "$eq": ["@error.code", "NODE_FAILED"]
    })));
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();

    // Act
    let (_, result, _) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            event: Some(Arc::new(map(json!({})))),
            node_id: "worker".into(),
            ..super::RetryInputs::default()
        },
        move |_| {
            let counter = counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(result.history.len(), 2);
}

#[tokio::test]
async fn do_not_retry_hint_overrides_a_retryable_policy() {
    // Arrange
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 4;
    let mut failure = NodeFailure::new(ErrorCode::NodeFailed, "hinted", FailureBehavior::retry());
    failure.retry_hint = Some(RetryHint::DoNotRetry);
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();

    // Act
    let (_, result, _) = run(&context, policy, 0, move |_| {
        let counter = counter.clone();
        let failure = failure.clone();
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            Err::<RunOutcome, _>(ClassifiedTestError(failure))
        }
    })
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        result.failure.expect("hint resolution").failure.code,
        ErrorCode::RetryNonRetryable
    );
}

#[tokio::test]
async fn retry_after_hint_becomes_a_durable_retry_timer() {
    // Arrange
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.initial_backoff = Duration::from_secs(30);
    let mut failure = NodeFailure::new(ErrorCode::NodeFailed, "hinted", FailureBehavior::retry());
    failure.retry_hint = Some(RetryHint::RetryAfter { delay_ms: 7 });

    // Act
    let (outcome, result, error) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            durable: true,
            ..super::RetryInputs::default()
        },
        move |_| {
            let failure = failure.clone();
            async move { Err::<RunOutcome, _>(ClassifiedTestError(failure)) }
        },
    )
    .await;

    // Assert
    assert!(error.is_none());
    assert!(result.retry_scheduled);
    assert!(matches!(
        outcome,
        RunOutcome::Suspend(SuspendRequest::Retry { duration, .. })
            if duration == Duration::from_millis(7)
    ));
}

#[tokio::test]
async fn failure_breakpoint_stops_before_a_retry_is_scheduled() {
    // Arrange
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 3;
    policy.initial_backoff = Duration::from_secs(30);
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::retry());

    // Act
    let (outcome, result, error) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            durable: true,
            breakpoint: Some(BreakpointMode::Failure),
            ..super::RetryInputs::default()
        },
        move |_| {
            let counter = counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(error.is_some());
    assert!(result.debug_suspension);
    assert!(!result.retry_scheduled);
    assert_eq!(result.history.len(), 1);
}

#[tokio::test]
async fn exhausted_breakpoint_waits_until_the_last_attempt() {
    // Arrange
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 3;
    policy.initial_backoff = Duration::ZERO;
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::retry());

    // Act
    let (outcome, result, error) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            breakpoint: Some(BreakpointMode::Exhausted),
            ..super::RetryInputs::default()
        },
        move |_| {
            let counter = counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert!(error.is_some());
    assert!(result.debug_suspension);
    assert!(!result.retry_scheduled);
    assert_eq!(result.attempt, 3);
    assert_eq!(
        result.failure.expect("exhausted failure").failure.code,
        ErrorCode::NodeFailed
    );
}

#[tokio::test]
async fn exhausted_breakpoint_does_not_override_a_non_retryable_failure() {
    // Arrange
    let context = NodeContext::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut policy = default_policy();
    policy.max_attempts = 3;
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::Fail);

    // Act
    let (_, result, _) = run_with_inputs(
        &context,
        policy,
        0,
        RetryInputs {
            breakpoint: Some(BreakpointMode::Exhausted),
            ..super::RetryInputs::default()
        },
        move |_| {
            let counter = counter.clone();
            let failure = failure.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Err::<RunOutcome, _>(ClassifiedTestError(failure))
            }
        },
    )
    .await;

    // Assert
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!result.debug_suspension);
    assert_eq!(result.attempt, 1);
}

#[tokio::test]
async fn expiration_resolves_pause_and_fail_without_an_extra_attempt() {
    // Arrange
    let durable_now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "expired", FailureBehavior::retry());

    // Act
    let mut resolutions = Vec::new();
    for on_max_attempts in [OnMaxAttempts::Pause, OnMaxAttempts::Fail] {
        let context = NodeContext {
            execution: ExecutionContext {
                now: Some(durable_now),
                ..ExecutionContext::default()
            },
            ..NodeContext::new()
        };
        let mut policy = default_policy();
        policy.max_attempts = 3;
        policy.expiration = Some(Duration::ZERO);
        policy.on_max_attempts = on_max_attempts;
        let (_, result, error) = run(&context, policy, 0, {
            let failure = failure.clone();
            move |_| {
                let failure = failure.clone();
                async move { Err::<RunOutcome, _>(ClassifiedTestError(failure)) }
            }
        })
        .await;
        resolutions.push((result, error));
    }

    // Assert
    assert_eq!(resolutions[0].0.history.len(), 1);
    assert_eq!(resolutions[1].0.history.len(), 1);
    assert_eq!(
        resolutions[0].0.failure.as_ref().unwrap().failure.code,
        ErrorCode::RetryExpired
    );
    assert_eq!(
        resolutions[1].0.failure.as_ref().unwrap().failure.code,
        ErrorCode::RetryExpired
    );
    assert_eq!(
        resolutions[0].0.failure.as_ref().unwrap().failure.details["originalError"]["code"],
        "NODE_FAILED"
    );
    assert_eq!(
        resolutions[1].0.failure.as_ref().unwrap().failure.details["originalError"]["code"],
        "NODE_FAILED"
    );
    assert!(resolutions[0].0.failure.as_ref().unwrap().is_pause());
    assert!(!resolutions[1].0.failure.as_ref().unwrap().is_pause());
    assert_eq!(
        resolutions[0].1.as_deref(),
        Some("retry expiration reached")
    );
    assert_eq!(
        resolutions[1].1.as_deref(),
        Some("retry expiration reached")
    );
}

struct ReplayWallClock(chrono::DateTime<chrono::Utc>);

impl Clock for ReplayWallClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.0
    }
}

#[tokio::test]
async fn replay_uses_the_journalized_time_across_wall_clock_instants() {
    // Arrange
    let durable_now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let first_context = NodeContext {
        execution: ExecutionContext {
            now: Some(durable_now),
            random_seed: Some(7),
            ..ExecutionContext::default()
        },
        clock: Arc::new(ReplayWallClock(
            chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
        )),
        ..NodeContext::new()
    };
    let second_context = NodeContext {
        execution: first_context.execution.clone(),
        clock: Arc::new(ReplayWallClock(
            chrono::DateTime::parse_from_rfc3339("2036-01-02T00:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc),
        )),
        ..NodeContext::new()
    };
    let mut policy = default_policy();
    policy.max_attempts = 2;
    policy.expiration = Some(Duration::from_secs(10));
    policy.initial_backoff = Duration::from_secs(1);
    let failure = NodeFailure::new(ErrorCode::NodeFailed, "transient", FailureBehavior::retry());

    // Act
    let first = run_with_inputs(
        &first_context,
        policy.clone(),
        0,
        RetryInputs {
            durable: true,
            node_id: "worker".into(),
            ..super::RetryInputs::default()
        },
        {
            let failure = failure.clone();
            move |_| {
                let failure = failure.clone();
                async move { Err::<RunOutcome, _>(ClassifiedTestError(failure)) }
            }
        },
    )
    .await;
    let second = run_with_inputs(
        &second_context,
        policy,
        0,
        RetryInputs {
            durable: true,
            node_id: "worker".into(),
            ..super::RetryInputs::default()
        },
        move |_| {
            let failure = failure.clone();
            async move { Err::<RunOutcome, _>(ClassifiedTestError(failure)) }
        },
    )
    .await;

    // Assert
    assert!(matches!(
        (&first.0, &second.0),
        (
            RunOutcome::Suspend(SuspendRequest::Retry {
                duration: first_duration,
                deadline_at: first_deadline,
            }),
            RunOutcome::Suspend(SuspendRequest::Retry {
                duration: second_duration,
                deadline_at: second_deadline,
            })
        ) if first_duration == second_duration && first_deadline == second_deadline
    ));
    assert_eq!(first.1.attempt, second.1.attempt);
    assert_eq!(first.1.max_attempts, second.1.max_attempts);
    let mut first_history = first.1.history.clone();
    let mut second_history = second.1.history.clone();
    for attempt in first_history.iter_mut().chain(&mut second_history) {
        // Attempt duration measures wall-clock work and is intentionally not replay-stable.
        attempt.execution_duration_ms = None;
    }
    assert_eq!(first_history, second_history);
    assert_eq!(first.1.failure, second.1.failure);
    assert_eq!(first.1.finished_at, second.1.finished_at);
    assert_eq!(first.1.retry_deadline_at, second.1.retry_deadline_at);
    assert_eq!(first.2, second.2);
}

#[test]
fn an_expiration_window_rejects_a_retry_that_would_cross_its_deadline() {
    // Arrange
    let context = NodeContext::new();
    let mut policy = default_policy();
    policy.max_attempts = 4;
    policy.expiration = Some(Duration::from_secs(10));
    policy.initial_backoff = Duration::from_secs(20);
    let start = context.now();
    let deadline = decision::expiration_deadline(start, Duration::from_secs(10)).expect("deadline");

    // Act
    let fits = execution::retry_fits_deadline(start, Duration::from_secs(9), Some(deadline));
    let crosses = execution::retry_fits_deadline(start, Duration::from_secs(10), Some(deadline));

    // Assert
    assert!(fits);
    assert!(!crosses);
}

#[test]
fn normalize_rejects_values_that_would_break_the_loop() {
    let broken = Policy {
        max_attempts: 0,
        max_backoff: Duration::ZERO,
        backoff_multiplier: 0.5,
        ..default_policy()
    };
    let fixed = normalize_policy(broken);
    assert_eq!(fixed.max_attempts, 1);
    assert!(!fixed.max_backoff.is_zero());
    assert!(fixed.backoff_multiplier >= 1.0);
}

#[test]
fn a_cancellation_never_retries_and_the_code_decides_not_the_text() {
    let policy = policy_from_map(&map(json!({"maxAttempts": 5})));

    assert!(!should_retry(
        &policy,
        ErrorCode::Cancelled,
        "the host stopped the execution",
        ErrorClass::default()
    ));
    assert!(
        should_retry(
            &policy,
            ErrorCode::NodeFailed,
            "the upstream job was cancelled by its owner",
            ErrorClass::default()
        ),
        "mentioning `cancelled` in the message cannot determine the code"
    );

    assert!(
        should_retry(&policy, ErrorCode::NodeFailed, "", ErrorClass::default()),
        "the typed retryable code applies even when the diagnostic is empty"
    );
    assert!(should_retry(
        &policy,
        ErrorCode::NodeFailed,
        "boom",
        ErrorClass::default()
    ));
}

#[test]
fn code_for_classifies_the_boundary_that_is_still_textual() {
    assert_eq!(code_for(DEADLINE_EXPIRED), ErrorCode::DeadlineExpired);
    assert_eq!(code_for("context canceled"), ErrorCode::Cancelled);
    assert_eq!(code_for("deadline exceeded"), ErrorCode::NodeTimeout);
    assert_eq!(code_for("payment gateway 502"), ErrorCode::NodeFailed);
}

#[test]
fn retry_on_restricts_to_the_declared_statuses_and_codes() {
    let policy = policy_from_map(&map(json!({
        "maxAttempts": 3,
        "retryOn": {"httpStatus": [503], "errors": ["timeout"]}
    })));
    assert!(policy.retry_on_configured);

    let failed = ErrorCode::NodeFailed;

    assert!(should_retry(
        &policy,
        failed,
        "upstream unavailable",
        ErrorClass {
            code: String::new(),
            http_status: 503,
            ..ErrorClass::default()
        }
    ));
    assert!(!should_retry(
        &policy,
        failed,
        "upstream unavailable",
        ErrorClass {
            code: String::new(),
            http_status: 500,
            ..ErrorClass::default()
        }
    ));
    assert!(should_retry(
        &policy,
        failed,
        "boom",
        ErrorClass {
            code: "timeout".into(),
            http_status: 0,
            ..ErrorClass::default()
        }
    ));
    assert!(
        !should_retry(&policy, failed, "request timeout", ErrorClass::default()),
        "retryOn compares against the code, not the message"
    );
    assert!(!should_retry(
        &policy,
        failed,
        "bad request",
        ErrorClass::default()
    ));
}

#[test]
fn the_backoff_ceiling_grows_geometrically_and_is_capped() {
    let policy = policy_from_map(&map(json!({
        "initialBackoffMs": 100,
        "maxBackoffMs": 400,
        "backoffMultiplier": 2.0
    })));

    assert_eq!(backoff_ceiling(&policy, 1), Duration::from_millis(100));
    assert_eq!(backoff_ceiling(&policy, 2), Duration::from_millis(200));
    assert_eq!(backoff_ceiling(&policy, 3), Duration::from_millis(400));
    assert_eq!(backoff_ceiling(&policy, 9), Duration::from_millis(400));
    assert_eq!(backoff_ceiling(&policy, 20), Duration::from_millis(400));
    assert_eq!(backoff_ceiling(&policy, 0), Duration::ZERO);
}

#[test]
fn the_backoff_is_uniform_over_the_whole_window() {
    let policy = policy_from_map(&map(json!({
        "initialBackoffMs": 100,
        "maxBackoffMs": 1000,
        "backoffMultiplier": 2.0
    })));
    let ceiling = backoff_ceiling(&policy, 3).as_nanos() as f64;
    assert_eq!(ceiling as u64, Duration::from_millis(400).as_nanos() as u64);

    let mut rng = RngsStdRng::seed_from_u64(0xF1EC704);
    let samples = 10_000;
    let mut total = 0f64;
    for _ in 0..samples {
        let picked = backoff(&policy, 3, &mut rng);
        assert!(
            picked.as_nanos() as f64 <= ceiling,
            "a sample exceeded the cap: {picked:?}"
        );
        total += picked.as_nanos() as f64;
    }

    let mean_ratio = total / samples as f64 / ceiling;
    assert!(
        (0.45..=0.55).contains(&mean_ratio),
        "the mean should be near 50% of the cap (full jitter), got {mean_ratio:.3}"
    );
}

#[test]
fn a_zero_window_never_waits() {
    let mut rng = RngsStdRng::seed_from_u64(1);

    let no_backoff = policy_from_map(&map(json!({"initialBackoffMs": 0})));
    assert_eq!(backoff(&no_backoff, 3, &mut rng), Duration::ZERO);

    let normal = policy_from_map(&map(json!({"initialBackoffMs": 100})));
    assert_eq!(backoff(&normal, 0, &mut rng), Duration::ZERO);
}

#[test]
fn the_default_classifier_recognizes_the_transient_families() {
    assert_eq!(
        default_classifier_message("request TIMEOUT").code,
        "timeout"
    );
    assert_eq!(
        default_classifier_message("context deadline exceeded").code,
        "timeout"
    );
    assert_eq!(
        default_classifier_message("connection reset by peer").code,
        "connection_reset"
    );
    assert!(default_classifier_message("bad request").code.is_empty());
}

mod properties {
    use crate::execute::retry::decision::expiration_deadline;
    use crate::execute::retry::execution::retry_fits_deadline;
    use crate::execute::retry::tests::{Policy, backoff, backoff_ceiling, map, policy_from_map};
    use proptest::prelude::{Strategy, prop_assert, prop_assert_eq, proptest};
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use serde_json::json;
    use std::time::Duration;

    fn policy() -> impl Strategy<Value = Policy> {
        (1i64..10_000, 1i64..600_000, 1.0f64..8.0).prop_map(|(initial_ms, max_ms, multiplier)| {
            policy_from_map(&map(json!({
                "initialBackoffMs": initial_ms,
                "maxBackoffMs": max_ms,
                "backoffMultiplier": multiplier,
            })))
        })
    }

    proptest! {
        #[test]
        fn the_wait_never_leaves_the_window(
            policy in policy(),
            attempt in 1i32..24,
            seed: u64,
        ) {
            let mut rng = StdRng::seed_from_u64(seed);
            let ceiling = backoff_ceiling(&policy, attempt);
            let waited = backoff(&policy, attempt, &mut rng);
            prop_assert!(
                waited <= ceiling,
                "waited {waited:?} with a cap of {ceiling:?}"
            );
        }

        #[test]
        fn the_ceiling_is_monotonic_in_the_attempt(
            policy in policy(),
            attempt in 1i32..24,
        ) {
            let current = backoff_ceiling(&policy, attempt);
            let next = backoff_ceiling(&policy, attempt + 1);
            prop_assert!(
                next >= current,
            "the cap dropped from {current:?} to {next:?} on attempt {attempt}"
            );
        }

        #[test]
        fn the_ceiling_is_capped_by_max_backoff(
            policy in policy(),
            attempt in 1i32..64,
        ) {
            prop_assert!(backoff_ceiling(&policy, attempt) <= policy.max_backoff);
        }

        #[test]
        fn growing_backoff_never_schedules_an_attempt_at_or_after_expiration(
            delay_ms in 0u64..10_000,
            expiration_ms in 1u64..10_000,
        ) {
            let start = chrono::DateTime::from_timestamp(1_700_000_000, 0)
                .expect("fixed timestamp");
            let deadline = expiration_deadline(
                start,
                Duration::from_millis(expiration_ms),
            ).expect("deadline");
            let fits = retry_fits_deadline(
                start,
                Duration::from_millis(delay_ms),
                Some(deadline),
            );
            prop_assert_eq!(fits, delay_ms < expiration_ms);
        }

        #[test]
        fn an_attempt_below_one_never_waits(
            policy in policy(),
            attempt in -8i32..1,
            seed: u64,
        ) {
            let mut rng = StdRng::seed_from_u64(seed);
            prop_assert_eq!(backoff_ceiling(&policy, attempt), Duration::ZERO);
            prop_assert_eq!(backoff(&policy, attempt, &mut rng), Duration::ZERO);
        }
    }
}
