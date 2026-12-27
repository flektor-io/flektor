use crate::domain::error::{
    ErrorCode, ErrorOrigin, FailureBehavior, NodeFailure, RetryHint as NodeRetryHint,
};
use crate::domain::node::OnMaxAttempts;
use crate::domain::workflow::DepthError;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use std::time::Duration as TimeDuration;

use super::execution::DEADLINE_EXPIRED;
use super::policy;
use crate::execute::retry::attempts::FailureResolution;
use crate::execute::retry::{ErrorClass, Policy};

#[cfg(test)]
pub(super) fn resolve_failure(
    policy: &Policy,
    current: i32,
    code: ErrorCode,
    message: String,
    classified: Option<NodeFailure>,
    requested: FailureBehavior,
    error_class: ErrorClass,
) -> FailureResolution {
    resolve_failure_with(FailureResolutionInput {
        policy,
        current,
        code,
        message,
        classified,
        requested,
        error_class,
        retry_if: None,
        retry_hint: None,
    })
}

pub(super) struct FailureResolutionInput<'a> {
    pub(super) policy: &'a Policy,
    pub(super) current: i32,
    pub(super) code: ErrorCode,
    pub(super) message: String,
    pub(super) classified: Option<NodeFailure>,
    pub(super) requested: FailureBehavior,
    pub(super) error_class: ErrorClass,
    pub(super) retry_if: Option<bool>,
    pub(super) retry_hint: Option<NodeRetryHint>,
}

pub(super) fn resolve_failure_with(input: FailureResolutionInput<'_>) -> FailureResolution {
    let FailureResolutionInput {
        policy,
        current,
        code,
        message,
        classified,
        requested,
        error_class,
        retry_if,
        retry_hint,
    } = input;
    let mut failure =
        classified.unwrap_or_else(|| NodeFailure::new(code, message.clone(), requested.clone()));
    let application_code = application_error_code(&failure).map(str::to_owned);
    if retry_hint.is_some() {
        failure.retry_hint = retry_hint;
    }
    if DepthError::guard_depth(&serde_json::Value::Object(failure.details.clone())).is_err() {
        failure.details.clear();
        failure.message = "node failure details exceed the depth limit".into();
        failure.code = ErrorCode::PolicyRejected;
    }

    let applied = match requested.clone() {
        FailureBehavior::Pause { reason } => FailureBehavior::Pause { reason },
        FailureBehavior::Terminate { reason } if policy.allow_terminate => {
            FailureBehavior::Terminate { reason }
        }
        FailureBehavior::Terminate { reason: _ } => {
            failure.code = ErrorCode::TerminateRejected;
            failure.details.insert(
                "requested_behavior".into(),
                serde_json::Value::String("terminate".into()),
            );
            FailureBehavior::Fail
        }
        FailureBehavior::Fail => FailureBehavior::Fail,
        FailureBehavior::Retry { next_delay_ms } => {
            let hinted_stop = matches!(failure.retry_hint, Some(NodeRetryHint::DoNotRetry));
            let predicate_stop = retry_if == Some(false);
            let policy_stop = is_non_retryable(policy, code)
                || application_code.as_deref().is_some_and(|application_code| {
                    is_non_retryable_application(policy, application_code)
                });
            if hinted_stop || predicate_stop || policy_stop {
                if hinted_stop || predicate_stop || policy_stop {
                    let original_code = application_code
                        .as_deref()
                        .unwrap_or_else(|| failure.code.as_str())
                        .to_string();
                    failure.code = ErrorCode::RetryNonRetryable;
                    failure.details.insert(
                        "original_code".into(),
                        serde_json::Value::String(original_code),
                    );
                }
                FailureBehavior::Fail
            } else if current < policy.max_attempts
                && should_retry(policy, code, &message, error_class)
            {
                FailureBehavior::Retry { next_delay_ms }
            } else if current >= policy.max_attempts {
                match policy.on_max_attempts {
                    OnMaxAttempts::Pause => FailureBehavior::Pause {
                        reason: format!("maximum attempts exhausted: {message}"),
                    },
                    OnMaxAttempts::Fail => FailureBehavior::Fail,
                }
            } else {
                FailureBehavior::Fail
            }
        }
    };
    FailureResolution {
        failure,
        requested,
        applied,
    }
}

pub fn is_non_retryable(policy: &Policy, code: ErrorCode) -> bool {
    let wire_code = code.as_str();
    let category = code.category();
    policy.non_retryable.iter().any(|entry| {
        let entry = entry.trim();
        entry.strip_prefix("category:").map_or_else(
            || entry.eq_ignore_ascii_case(wire_code),
            |expected| category.is_some_and(|actual| expected.eq_ignore_ascii_case(actual)),
        )
    })
}

fn is_non_retryable_application(policy: &Policy, code: &str) -> bool {
    policy.non_retryable.iter().any(|entry| {
        let entry = entry.trim();
        !entry.starts_with("category:") && entry.eq_ignore_ascii_case(code)
    })
}

fn application_error_code(failure: &NodeFailure) -> Option<&str> {
    let code = failure.details.get("applicationCode")?.as_str()?;
    application_wire_code(code).map(|_| code)
}

fn application_wire_code(code: &str) -> Option<&str> {
    let (namespace, code_suffix) = code.split_once('.')?;
    (namespace.eq_ignore_ascii_case("APP")
        && ErrorOrigin {
            namespace: namespace.into(),
            code: code_suffix.into(),
        }
        .is_safe())
    .then_some(code)
}

pub(super) fn requested_behavior(
    policy: &Policy,
    message: &str,
    code: ErrorCode,
) -> FailureBehavior {
    if code.is_retryable() {
        FailureBehavior::retry()
    } else if code.is_pausable() {
        match policy.on_max_attempts {
            OnMaxAttempts::Pause => FailureBehavior::Pause {
                reason: message.to_string(),
            },
            OnMaxAttempts::Fail => FailureBehavior::Fail,
        }
    } else {
        FailureBehavior::Fail
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Published retry API signature is deferred to CQ-1 WP5"
)]
pub fn should_retry(
    policy: &Policy,
    code: ErrorCode,
    _err_message: &str,
    classified: ErrorClass,
) -> bool {
    let application_code = application_wire_code(&classified.code);
    if !code.is_retryable() && application_code.is_none() {
        return false;
    }
    if is_non_retryable(policy, code)
        || application_code
            .is_some_and(|application_code| is_non_retryable_application(policy, application_code))
    {
        return false;
    }
    let policy = policy::normalize_policy(policy.clone());
    if !policy.retry_on_configured {
        return true;
    }
    for status in &policy.retry_on.http_status {
        if *status == classified.http_status {
            return true;
        }
    }
    let classified_code = classified.code.trim().to_ascii_lowercase();
    for candidate in &policy.retry_on.errors {
        let candidate = candidate.trim().to_ascii_lowercase();
        if !candidate.is_empty() && candidate == classified_code {
            return true;
        }
    }
    for candidate in policy
        .retry_on
        .transport_kinds
        .iter()
        .chain(policy.retry_on.domain_codes.iter())
    {
        if candidate.eq_ignore_ascii_case(classified_code.as_str()) {
            return true;
        }
    }
    false
}

pub fn expiration_reached(
    policy: &Policy,
    started_at: Option<DateTime<Utc>>,
    now: Option<DateTime<Utc>>,
) -> bool {
    let Some(expiration) = policy.expiration else {
        return false;
    };
    let (Some(started_at), Some(now)) = (started_at, now) else {
        return false;
    };
    expiration_deadline(started_at, expiration).is_some_and(|deadline| now >= deadline)
}

pub fn expiration_deadline(
    started_at: DateTime<Utc>,
    expiration: TimeDuration,
) -> Option<DateTime<Utc>> {
    let expiration = ChronoDuration::from_std(expiration).ok()?;
    started_at.checked_add_signed(expiration)
}

pub fn code_for(message: &str) -> ErrorCode {
    if message == DEADLINE_EXPIRED {
        return ErrorCode::DeadlineExpired;
    }
    let lowered = message.to_ascii_lowercase();
    if lowered.contains("canceled") || lowered.contains("cancelled") {
        return ErrorCode::Cancelled;
    }
    if lowered.contains("deadline exceeded") || lowered.contains("timeout") {
        return ErrorCode::NodeTimeout;
    }
    ErrorCode::NodeFailed
}

pub fn default_classifier_message(message: &str) -> ErrorClass {
    let lowered = message.to_ascii_lowercase();
    if lowered.contains("timeout") || lowered.contains("deadline exceeded") {
        return ErrorClass {
            code: "timeout".into(),
            http_status: 0,
        };
    }
    if lowered.contains("connection reset") {
        return ErrorClass {
            code: "connection_reset".into(),
            http_status: 0,
        };
    }
    ErrorClass::default()
}

#[cfg(test)]
mod tests {
    use super::expiration_reached;
    use crate::execute::retry::decision::{
        ErrorClass, ErrorCode, FailureBehavior, NodeFailure, OnMaxAttempts, requested_behavior,
        resolve_failure, should_retry,
    };
    use crate::execute::retry::policy::default_policy;
    use chrono::{TimeZone, Utc};
    use std::time::Duration as TimeDuration;

    #[test]
    fn requested_behaviors_and_retry_filters_cover_policy_edges() {
        let mut pause_policy = default_policy();
        pause_policy.on_max_attempts = OnMaxAttempts::Pause;
        assert!(matches!(
            requested_behavior(&pause_policy, "wait", ErrorCode::ProfileVersionUnavailable),
            FailureBehavior::Pause { ref reason } if reason == "wait"
        ));
        let mut fail_policy = default_policy();
        fail_policy.on_max_attempts = OnMaxAttempts::Fail;
        assert_eq!(
            requested_behavior(&fail_policy, "wait", ErrorCode::InvalidInput),
            FailureBehavior::Fail
        );
        assert_eq!(
            requested_behavior(&fail_policy, "bad", ErrorCode::InvalidInput),
            FailureBehavior::Fail
        );
        let mut filtered = default_policy();
        filtered.retry_on_configured = true;
        filtered.retry_on.http_status = vec![429];
        filtered.retry_on.errors = vec!["connection_reset".into()];
        assert!(!should_retry(
            &filtered,
            ErrorCode::NodeFailed,
            "failure",
            ErrorClass {
                code: "timeout".into(),
                http_status: 500,
            }
        ));
    }

    #[test]
    fn application_error_codes_participate_in_retry_filters() {
        // Arrange
        let mut details = serde_json::Map::new();
        details.insert(
            "applicationCode".into(),
            serde_json::Value::String("APP.SDK10.BUSY".into()),
        );
        let failure = NodeFailure::new(
            ErrorCode::NodeFailed,
            "service busy",
            FailureBehavior::retry(),
        )
        .with_details(details);
        let error_class = ErrorClass {
            code: "app.sdk10.busy".into(),
            http_status: 0,
        };
        let mut policy = default_policy();
        policy.max_attempts = 2;
        policy.retry_on_configured = true;
        policy.retry_on.errors = vec!["APP.SDK10.BUSY".into()];

        // Act
        let retry = resolve_failure(
            &policy,
            1,
            ErrorCode::NodeFailed,
            "service busy".into(),
            Some(failure.clone()),
            FailureBehavior::retry(),
            error_class.clone(),
        );

        // Assert
        assert!(matches!(retry.applied, FailureBehavior::Retry { .. }));

        // Arrange
        policy.non_retryable = vec!["APP.SDK10.BUSY".into()];

        // Act
        let blocked = resolve_failure(
            &policy,
            1,
            ErrorCode::NodeFailed,
            "service busy".into(),
            Some(failure),
            FailureBehavior::retry(),
            error_class,
        );

        // Assert
        assert_eq!(blocked.applied, FailureBehavior::Fail);
        assert_eq!(blocked.failure.code, ErrorCode::RetryNonRetryable);
        assert_eq!(blocked.failure.details["original_code"], "APP.SDK10.BUSY");
    }

    #[test]
    fn failure_resolution_normalizes_depth_and_rejected_termination() {
        let mut policy = default_policy();
        policy.allow_terminate = false;
        let requested = FailureBehavior::Terminate {
            reason: "stop".into(),
        };
        let resolved = resolve_failure(
            &policy,
            1,
            ErrorCode::NodeFailed,
            "failed".into(),
            None,
            requested,
            ErrorClass::default(),
        );
        assert_eq!(resolved.applied, FailureBehavior::Fail);
        assert_eq!(resolved.failure.code, ErrorCode::TerminateRejected);

        let mut details = serde_json::Map::new();
        let mut value = serde_json::Value::Null;
        for _ in 0..80 {
            value = serde_json::json!([value]);
        }
        details.insert("nested".into(), value);
        let classified = NodeFailure {
            details,
            ..NodeFailure::new(ErrorCode::NodeFailed, "too deep", FailureBehavior::Fail)
        };
        let resolved = resolve_failure(
            &default_policy(),
            1,
            ErrorCode::NodeFailed,
            "too deep".into(),
            Some(classified),
            FailureBehavior::Fail,
            ErrorClass::default(),
        );
        assert_eq!(resolved.failure.code, ErrorCode::PolicyRejected);
        assert!(resolved.failure.details.is_empty());
    }

    #[test]
    fn expiration_uses_the_durable_context_time() {
        // Arrange
        let mut policy = default_policy();
        policy.expiration = Some(TimeDuration::from_secs(10));
        let started = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();

        // Act
        let before = expiration_reached(
            &policy,
            Some(started),
            Some(started + chrono::Duration::seconds(9)),
        );
        let at_deadline = expiration_reached(
            &policy,
            Some(started),
            Some(started + chrono::Duration::seconds(10)),
        );

        // Assert
        assert!(!before);
        assert!(at_deadline);
    }
}
