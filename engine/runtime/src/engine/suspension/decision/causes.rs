use crate::domain::node::SubscriptionKind;
use crate::domain::workflow::SuspensionCause;
use serde_json::Value;

pub(super) fn from_metadata(metadata: &Value) -> Option<SuspensionCause> {
    let kind = metadata.get("kind").and_then(Value::as_str)?;
    match kind {
        "timer" => metadata
            .get("wakeAt")
            .and_then(Value::as_str)
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .map(|value| SuspensionCause::Timer {
                wake_at: value.with_timezone(&chrono::Utc),
            }),
        "awaiting_repeat" => Some(SuspensionCause::AwaitingRepeat {
            node: metadata
                .get("node")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            iteration: metadata
                .get("iteration")
                .and_then(Value::as_u64)
                .unwrap_or_default() as u32,
            next_at: metadata
                .get("nextAt")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc))
                .unwrap_or_default(),
        }),
        "event" => Some(SuspensionCause::Event {
            event_name: metadata
                .get("eventName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            correlation_digest: metadata
                .get("correlationKey")
                .and_then(Value::as_str)
                .map(SubscriptionKind::correlation_digest)
                .unwrap_or_default(),
            expires_at: metadata
                .get("expiresAt")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc)),
        }),
        "external_signal" => Some(SuspensionCause::ExternalSignal {
            topic: metadata
                .get("eventName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            correlation_digest: metadata
                .get("correlationKey")
                .and_then(Value::as_str)
                .map(SubscriptionKind::correlation_digest)
                .unwrap_or_default(),
            expires_at: metadata
                .get("expiresAt")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc)),
        }),
        "promise" => promise_cause(metadata),
        "human_task" => Some(SuspensionCause::AwaitingHuman {
            task_id: metadata
                .get("taskId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            form_fingerprint: metadata
                .get("formFingerprint")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            deadline_at: metadata
                .get("expiresAt")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc)),
        }),
        "debug" => Some(SuspensionCause::Debug {
            node_id: metadata
                .get("node")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            attempt: metadata
                .get("attempt")
                .and_then(Value::as_u64)
                .unwrap_or_default() as u32,
            resumed: metadata
                .get("resumed")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        _ => None,
    }
}

fn promise_cause(metadata: &Value) -> Option<SuspensionCause> {
    let promise_ref = metadata
        .get("promiseRef")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())?;
    Some(SuspensionCause::Promise {
        promise_ref,
        expires_at: metadata
            .get("expiresAt")
            .and_then(Value::as_str)
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .map(|value| value.with_timezone(&chrono::Utc)),
    })
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::SuspensionCause;
    use crate::engine::suspension::decision::causes::from_metadata;
    use serde_json::json;

    #[test]
    fn decodes_a_debug_suspension_without_exposing_unredacted_state() {
        // Arrange
        let metadata =
            json!({"kind":"debug","node":"charge","attempt":2,"resumed":false,"secret":"ignored"});

        // Act
        let cause = from_metadata(&metadata);

        // Assert
        assert_eq!(
            cause,
            Some(SuspensionCause::Debug {
                node_id: "charge".into(),
                attempt: 2,
                resumed: false,
            })
        );
    }
}
