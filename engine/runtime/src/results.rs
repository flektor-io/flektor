use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::domain::workflow::NodeStatus;
use crate::policy::redaction::{Policy as RedactionPolicy, redact_json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AggregateStatus {
    Stored,
    Partial,
    Failed,
    Pending,
}

impl AggregateStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stored => "stored",
            Self::Partial => "partial",
            Self::Failed => "failed",
            Self::Pending => "pending",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DestinationOutcome {
    pub kind: String,
    pub status: String,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub stored_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    pub payload_ref: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Destination {
    pub kind: String,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub ttl_seconds: Option<i64>,
    #[serde(default)]
    pub bucket_ref: Option<String>,
    #[serde(default)]
    pub key_template: Option<String>,
    #[serde(default)]
    pub connection_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum IncludeActivities {
    All(String),
    Names(Vec<String>),
}

impl Default for IncludeActivities {
    fn default() -> Self {
        Self::Names(Vec::new())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultStorePolicy {
    #[serde(default)]
    pub destinations: Vec<Destination>,
    #[serde(default)]
    pub redact: Option<bool>,
    #[serde(default)]
    pub redact_fields: Vec<String>,
    #[serde(default)]
    pub include_nodes: IncludeActivities,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PolicyError {
    #[error("result store policy requires at least one destination")]
    DestinationsRequired,
    #[error("destination {0} has invalid kind \"<redacted>\"")]
    InvalidKind(usize, String),
    #[error("destination {0} (<redacted>) requires mode metadata or full")]
    ModeRequired(usize, String),
    #[error("destination {0} (<redacted>) has invalid mode \"<redacted>\"")]
    InvalidMode(usize, String, String),
    #[error("destination {0} (redis) requires ttlSeconds > 0")]
    TtlRequired(usize),
    #[error("destination {0} (s3) requires bucketRef")]
    BucketRequired(usize),
    #[error("destination {0} (s3) requires keyTemplate")]
    KeyTemplateRequired(usize),
    #[error(
        "destination {0} (s3) keyTemplate requires at least one placeholder among {{namespace}},{{environment}},{{workflowId}},{{executionId}},{{date}}"
    )]
    KeyTemplatePlaceholder(usize),
    #[error("destination {0} (<redacted>) requires connectionId")]
    ConnectionRequired(usize, String),
}

pub fn compute_aggregate_status(outcomes: &[DestinationOutcome]) -> AggregateStatus {
    if outcomes.is_empty() {
        return AggregateStatus::Pending;
    }
    let (mut stored, mut failed, mut pending) = (0usize, 0usize, 0usize);
    for outcome in outcomes {
        match outcome.status.as_str() {
            "stored" => stored += 1,
            "failed" => failed += 1,
            _ => pending += 1,
        }
    }
    if pending > 0 && stored == 0 && failed == 0 {
        AggregateStatus::Pending
    } else if failed == 0 && pending == 0 {
        AggregateStatus::Stored
    } else if stored == 0 && pending == 0 {
        AggregateStatus::Failed
    } else {
        AggregateStatus::Partial
    }
}

const VALID_DESTINATION_KINDS: &[&str] = &[
    "postgres",
    "mongodb",
    "redis",
    "s3",
    "datalake",
    "eventbridge",
];
const KEY_TEMPLATE_PLACEHOLDERS: &[&str] = &[
    "{namespace}",
    "{environment}",
    "{workflowId}",
    "{executionId}",
    "{date}",
];

pub fn validate_policy(policy: &ResultStorePolicy) -> Result<(), PolicyError> {
    if policy.destinations.is_empty() {
        return Err(PolicyError::DestinationsRequired);
    }
    for (index, destination) in policy.destinations.iter().enumerate() {
        validate_destination(index, destination)?;
    }
    Ok(())
}

fn validate_destination(index: usize, destination: &Destination) -> Result<(), PolicyError> {
    let kind = destination.kind.trim().to_ascii_lowercase();
    if !VALID_DESTINATION_KINDS.contains(&kind.as_str()) {
        return Err(PolicyError::InvalidKind(index, destination.kind.clone()));
    }
    match kind.as_str() {
        "postgres" | "mongodb" => validate_database_mode(index, kind, destination),
        "redis" => validate_redis_ttl(index, destination),
        "s3" => validate_s3_key(index, destination),
        "datalake" | "eventbridge" => validate_connection_id(index, kind, destination),
        _ => unreachable!("kind validated above"),
    }
}

fn validate_database_mode(
    index: usize,
    kind: String,
    destination: &Destination,
) -> Result<(), PolicyError> {
    let mode = destination
        .mode
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if mode.is_empty() {
        return Err(PolicyError::ModeRequired(index, kind));
    }
    if mode != "metadata" && mode != "full" {
        return Err(PolicyError::InvalidMode(
            index,
            kind,
            destination.mode.clone().unwrap_or_default(),
        ));
    }
    Ok(())
}

fn validate_redis_ttl(index: usize, destination: &Destination) -> Result<(), PolicyError> {
    if destination.ttl_seconds.unwrap_or(0) <= 0 {
        return Err(PolicyError::TtlRequired(index));
    }
    Ok(())
}

fn validate_s3_key(index: usize, destination: &Destination) -> Result<(), PolicyError> {
    if destination
        .bucket_ref
        .as_deref()
        .unwrap_or("")
        .trim()
        .is_empty()
    {
        return Err(PolicyError::BucketRequired(index));
    }
    let template = destination.key_template.as_deref().unwrap_or("").trim();
    if template.is_empty() {
        return Err(PolicyError::KeyTemplateRequired(index));
    }
    if !KEY_TEMPLATE_PLACEHOLDERS
        .iter()
        .any(|placeholder| template.contains(placeholder))
    {
        return Err(PolicyError::KeyTemplatePlaceholder(index));
    }
    Ok(())
}

fn validate_connection_id(
    index: usize,
    kind: String,
    destination: &Destination,
) -> Result<(), PolicyError> {
    if destination
        .connection_id
        .as_deref()
        .unwrap_or("")
        .trim()
        .is_empty()
    {
        return Err(PolicyError::ConnectionRequired(index, kind));
    }
    Ok(())
}

pub fn project(snapshot: &Value, policy: &Value) -> Value {
    let state = snapshot.get("state").unwrap_or(&Value::Null);
    let empty_outputs = Value::Object(Map::new());
    let outputs = state.get("outputs").unwrap_or(&empty_outputs);
    let include = policy.get("includeActivities");
    let outputs = filter_outputs(outputs, include);
    let redaction = RedactionPolicy {
        redact: policy
            .get("redact")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        redact_fields: policy
            .get("redactFields")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        replacement: None,
    };
    json!({
        "input": redact_json(snapshot.get("context").unwrap_or(&Value::Object(Map::new())), &redaction),
        "outputs": redact_json(&outputs, &redaction),
        "terminal": {
            "status": snapshot.get("status").cloned().unwrap_or(Value::Null),
            "finishedAt": snapshot.get("finishedAt").cloned().unwrap_or(Value::Null),
            "error": snapshot.get("terminationError").cloned().unwrap_or(Value::Null),
        },
    })
}

pub fn aggregate_status(outcomes: &[Value]) -> &'static str {
    if outcomes.iter().any(|outcome| {
        outcome.get("status").and_then(Value::as_str) == Some(NodeStatus::Failed.as_str())
    }) {
        NodeStatus::Failed.as_str()
    } else if outcomes.iter().any(|outcome| {
        outcome.get("status").and_then(Value::as_str) == Some(NodeStatus::Pending.as_str())
    }) {
        NodeStatus::Pending.as_str()
    } else {
        NodeStatus::Succeeded.as_str()
    }
}

fn filter_outputs(outputs: &Value, include: Option<&Value>) -> Value {
    let Some(object) = outputs.as_object() else {
        return Value::Object(Map::new());
    };
    let Some(include) = include else {
        return Value::Object(object.clone());
    };
    if include.as_str() == Some("*") {
        return Value::Object(object.clone());
    }
    let Some(names) = include.as_array() else {
        return Value::Object(object.clone());
    };
    Value::Object(
        object
            .iter()
            .filter(|(name, _)| {
                names
                    .iter()
                    .any(|value| value.as_str() == Some(name.as_str()))
            })
            .map(|(name, output)| (name.clone(), output.clone()))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use crate::domain::workflow::NodeStatus;
    use crate::results::{
        AggregateStatus, Destination, DestinationOutcome, IncludeActivities, PolicyError,
        ResultStorePolicy, aggregate_status, compute_aggregate_status, project, validate_policy,
    };

    fn outcome(status: &str) -> DestinationOutcome {
        DestinationOutcome {
            kind: "postgres".into(),
            status: status.into(),
            ..DestinationOutcome::default()
        }
    }

    #[test]
    fn aggregate_status_matches_go_semantics() {
        assert_eq!(compute_aggregate_status(&[]), AggregateStatus::Pending);
        assert_eq!(
            compute_aggregate_status(&[outcome("pending"), outcome("pending")]),
            AggregateStatus::Pending
        );
        assert_eq!(
            compute_aggregate_status(&[outcome("stored"), outcome("stored")]),
            AggregateStatus::Stored
        );
        assert_eq!(
            compute_aggregate_status(&[outcome("failed"), outcome("failed")]),
            AggregateStatus::Failed
        );
        assert_eq!(
            compute_aggregate_status(&[outcome("stored"), outcome("failed")]),
            AggregateStatus::Partial
        );
        assert_eq!(
            compute_aggregate_status(&[outcome("stored"), outcome("pending")]),
            AggregateStatus::Partial
        );
    }

    #[test]
    fn policy_validation_rules_per_destination_kind() {
        assert_eq!(
            validate_policy(&ResultStorePolicy::default()).unwrap_err(),
            PolicyError::DestinationsRequired
        );

        let bad_kind = ResultStorePolicy {
            destinations: vec![Destination {
                kind: "kafka".into(),
                ..Destination::default()
            }],
            ..ResultStorePolicy::default()
        };
        assert!(matches!(
            validate_policy(&bad_kind).unwrap_err(),
            PolicyError::InvalidKind(0, _)
        ));

        let postgres_without_mode = ResultStorePolicy {
            destinations: vec![Destination {
                kind: "postgres".into(),
                ..Destination::default()
            }],
            ..ResultStorePolicy::default()
        };
        assert!(matches!(
            validate_policy(&postgres_without_mode).unwrap_err(),
            PolicyError::ModeRequired(0, _)
        ));

        let redis_without_ttl = ResultStorePolicy {
            destinations: vec![Destination {
                kind: "redis".into(),
                ..Destination::default()
            }],
            ..ResultStorePolicy::default()
        };
        assert_eq!(
            validate_policy(&redis_without_ttl).unwrap_err(),
            PolicyError::TtlRequired(0)
        );

        let s3_without_placeholder = ResultStorePolicy {
            destinations: vec![Destination {
                kind: "s3".into(),
                bucket_ref: Some("bucket".into()),
                key_template: Some("static/key".into()),
                ..Destination::default()
            }],
            ..ResultStorePolicy::default()
        };
        assert_eq!(
            validate_policy(&s3_without_placeholder).unwrap_err(),
            PolicyError::KeyTemplatePlaceholder(0)
        );

        let valid = ResultStorePolicy {
            destinations: vec![
                Destination {
                    kind: "postgres".into(),
                    mode: Some("metadata".into()),
                    ..Destination::default()
                },
                Destination {
                    kind: "s3".into(),
                    bucket_ref: Some("bucket".into()),
                    key_template: Some("{namespace}/{executionId}.json".into()),
                    ..Destination::default()
                },
            ],
            ..ResultStorePolicy::default()
        };
        assert!(validate_policy(&valid).is_ok());
    }

    #[test]
    fn go_result_store_policy_fixtures_parse_and_validate() {
        for name in ["p1", "p2"] {
            let document: Value = serde_json::json!({
                "resultStorePolicy": {
                    "destinations": [{
                        "kind": "s3",
                        "bucketRef": format!("bucket-{name}"),
                        "keyTemplate": "{workflowId}/{executionId}.json"
                    }],
                    "includeNodes": "all"
                }
            });
            let policy: ResultStorePolicy =
                serde_json::from_value(document["resultStorePolicy"].clone())
                    .unwrap_or_else(|err| panic!("{name} policy does not parse: {err}"));
            validate_policy(&policy)
                .unwrap_or_else(|err| panic!("{name} policy is invalid: {err}"));
        }
    }

    #[test]
    fn aggregate_status_names_and_node_statuses_are_observable() {
        // Arrange
        let destination_statuses = [
            ("stored", AggregateStatus::Stored),
            ("failed", AggregateStatus::Failed),
            ("pending", AggregateStatus::Pending),
            ("other", AggregateStatus::Pending),
        ];

        // Act
        let names: Vec<_> = [
            AggregateStatus::Stored,
            AggregateStatus::Partial,
            AggregateStatus::Failed,
            AggregateStatus::Pending,
        ]
        .into_iter()
        .map(AggregateStatus::as_str)
        .collect();
        let computed: Vec<_> = destination_statuses
            .iter()
            .map(|(status, _)| compute_aggregate_status(&[outcome(status)]))
            .collect();
        let node = [
            json!({"status": NodeStatus::Failed.as_str()}),
            json!({"status": NodeStatus::Pending.as_str()}),
            json!({"status": NodeStatus::Succeeded.as_str()}),
        ];

        // Assert
        assert_eq!(names, ["stored", "partial", "failed", "pending"]);
        assert_eq!(computed, destination_statuses.map(|(_, expected)| expected));
        assert_eq!(aggregate_status(&node[..1]), NodeStatus::Failed.as_str());
        assert_eq!(aggregate_status(&node[1..]), NodeStatus::Pending.as_str());
        assert_eq!(aggregate_status(&node[2..]), NodeStatus::Succeeded.as_str());
    }

    #[test]
    fn policy_validation_rejects_each_configurable_destination_error() {
        // Arrange
        let cases = [
            (
                Destination {
                    kind: "postgres".into(),
                    mode: Some("compact".into()),
                    ..Destination::default()
                },
                PolicyError::InvalidMode(0, "postgres".into(), "compact".into()),
            ),
            (
                Destination {
                    kind: "s3".into(),
                    ..Destination::default()
                },
                PolicyError::BucketRequired(0),
            ),
            (
                Destination {
                    kind: "s3".into(),
                    bucket_ref: Some("bucket".into()),
                    ..Destination::default()
                },
                PolicyError::KeyTemplateRequired(0),
            ),
            (
                Destination {
                    kind: "datalake".into(),
                    ..Destination::default()
                },
                PolicyError::ConnectionRequired(0, "datalake".into()),
            ),
            (
                Destination {
                    kind: "eventbridge".into(),
                    ..Destination::default()
                },
                PolicyError::ConnectionRequired(0, "eventbridge".into()),
            ),
        ];

        // Act
        let errors: Vec<_> = cases
            .iter()
            .map(|(destination, _)| {
                validate_policy(&ResultStorePolicy {
                    destinations: vec![destination.clone()],
                    ..ResultStorePolicy::default()
                })
                .unwrap_err()
            })
            .collect();
        let valid = ResultStorePolicy {
            destinations: vec![
                Destination {
                    kind: " POSTGRES ".into(),
                    mode: Some(" FULL ".into()),
                    ..Destination::default()
                },
                Destination {
                    kind: "DATALAKE".into(),
                    connection_id: Some("connection".into()),
                    ..Destination::default()
                },
                Destination {
                    kind: "redis".into(),
                    ttl_seconds: Some(60),
                    ..Destination::default()
                },
                Destination {
                    kind: "eventbridge".into(),
                    connection_id: Some("events".into()),
                    ..Destination::default()
                },
            ],
            ..ResultStorePolicy::default()
        };

        // Assert
        assert_eq!(errors, cases.map(|(_, expected)| expected));
        assert!(validate_policy(&valid).is_ok());
    }

    #[test]
    fn result_projection_filters_outputs_redacts_fields_and_handles_missing_shapes() {
        // Arrange
        let snapshot = json!({
            "context": {"public": "ok", "secret": "hidden"},
            "state": {"outputs": {
                "first": {"public": "one", "secret": "a"},
                "second": {"public": "two", "secret": "b"}
            }},
            "status": "completed",
            "finishedAt": "2026-08-24T00:00:00Z",
            "terminationError": {"code": "none"}
        });
        let policy = json!({
            "includeActivities": ["second"],
            "redact": true,
            "redactFields": ["secret"]
        });

        // Act
        let filtered = project(&snapshot, &policy);
        let all = project(&snapshot, &json!({"includeActivities": "*"}));
        let invalid_include = project(&snapshot, &json!({"includeActivities": 42}));
        let non_object_outputs = project(
            &json!({"context": {}, "state": {"outputs": []}}),
            &Value::Null,
        );

        // Assert
        assert_eq!(filtered["outputs"]["second"]["public"], "two");
        assert_eq!(filtered["outputs"]["second"]["secret"], "••••");
        assert_eq!(filtered["input"]["public"], "ok");
        assert_eq!(filtered["input"]["secret"], "••••");
        assert_eq!(filtered["terminal"]["status"], "completed");
        assert_eq!(filtered["terminal"]["finishedAt"], "2026-08-24T00:00:00Z");
        assert_eq!(filtered["terminal"]["error"], json!({"code": "none"}));
        assert_eq!(all["outputs"]["first"]["secret"], "a");
        assert_eq!(
            invalid_include["outputs"].as_object().map(Map::len),
            Some(2)
        );
        assert_eq!(non_object_outputs["outputs"], json!({}));
    }

    #[test]
    fn result_projection_preserves_outputs_for_absent_and_array_includes() {
        // Arrange
        let snapshot = json!({"state": {"outputs": {"first": 1, "second": 2}}});

        // Act
        let absent = project(&snapshot, &Value::Null);
        let names = project(&snapshot, &json!({"includeActivities": ["first", 7]}));
        let scalar_outputs = project(
            &json!({"context": {}, "state": {"outputs": "not-an-object"}}),
            &json!({}),
        );

        // Assert
        assert_eq!(absent["outputs"], json!({"first": 1, "second": 2}));
        assert_eq!(names["outputs"], json!({"first": 1}));
        assert_eq!(scalar_outputs["outputs"], json!({}));
        assert_eq!(absent["terminal"]["status"], Value::Null);
        assert_eq!(absent["terminal"]["finishedAt"], Value::Null);
        assert_eq!(absent["terminal"]["error"], Value::Null);
        let default_include = IncludeActivities::default();
        let all_include: IncludeActivities =
            serde_json::from_value(json!("*")).expect("all include variant");
        assert!(matches!(default_include, IncludeActivities::Names(names) if names.is_empty()));
        assert!(matches!(all_include, IncludeActivities::All(name) if name == "*"));
    }
}
