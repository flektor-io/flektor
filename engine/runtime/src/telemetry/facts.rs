use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const SCHEMA: &str = "execution_fact.v1";
pub const SCHEMA_MINOR: i64 = 0;

pub const EVENT_EXECUTION_STARTED: &str = "execution.started";
pub const EVENT_EXECUTION_EXPOSED: &str = "execution.exposed";
pub const EVENT_NODE_COMPLETED: &str = "node.completed";
pub const EVENT_NODE_FAILED: &str = "node.failed";
pub const EVENT_EXECUTION_COMPLETED: &str = "execution.completed";
pub const EVENT_EXECUTION_FAILED: &str = "execution.failed";
pub const EVENT_EXECUTION_CANCELLED: &str = "execution.cancelled";
pub const EVENT_METRIC_OBSERVED: &str = "metric.observed";

const EVENT_TYPES: &[&str] = &[
    EVENT_EXECUTION_STARTED,
    EVENT_EXECUTION_EXPOSED,
    EVENT_NODE_COMPLETED,
    EVENT_NODE_FAILED,
    EVENT_EXECUTION_COMPLETED,
    EVENT_EXECUTION_FAILED,
    EVENT_EXECUTION_CANCELLED,
    EVENT_METRIC_OBSERVED,
];

const OBSERVATION_TYPES: &[&str] = &["boolean", "number", "counter", "category"];

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub name: String,
    #[serde(rename = "type")]
    pub observation_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dimensions: Option<BTreeMap<String, String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecutionFactV1 {
    pub schema: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub schema_minor: i64,
    pub event_id: String,
    pub event_type: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub namespace: String,
    pub environment: String,
    pub execution_id: String,
    pub workflow_id: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correlation_id: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub revision: i64,
    #[serde(
        rename = "execution_status",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub invocation_id: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub attempt: i64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub experiment_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub assignment_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub arm: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mode: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cohort_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub shadow_of: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub observations: Vec<Observation>,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_zero(value: &i64) -> bool {
    *value == 0
}

fn validate_observation(observation: &Observation) -> Result<(), FactError> {
    if observation.name.trim().is_empty() || observation.observation_type.trim().is_empty() {
        return Err(FactError::ObservationIncomplete);
    }
    if !OBSERVATION_TYPES.contains(&observation.observation_type.as_str()) {
        return Err(FactError::UnsupportedObservationType(
            observation.observation_type.clone(),
        ));
    }
    if let Some(value) = &observation.value
        && !matches!(value, Value::Bool(_) | Value::String(_) | Value::Number(_))
    {
        return Err(FactError::ObservationNotScalar(observation.name.clone()));
    }
    Ok(())
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FactError {
    #[error("unsupported execution fact schema \"<redacted>\"")]
    UnsupportedSchema(String),
    #[error("unsupported execution fact schema minor {0}")]
    UnsupportedSchemaMinor(i64),
    #[error("execution fact <redacted> is required")]
    MissingField(&'static str),
    #[error("unsupported execution fact event type \"<redacted>\"")]
    UnsupportedEventType(String),
    #[error("execution fact occurred_at is required")]
    MissingOccurredAt,
    #[error("execution fact observation name and type are required")]
    ObservationIncomplete,
    #[error("unsupported execution fact observation type \"<redacted>\"")]
    UnsupportedObservationType(String),
    #[error("execution fact observation \"<redacted>\" must be scalar")]
    ObservationNotScalar(String),
}

impl ExecutionFactV1 {
    pub fn validate(&self) -> Result<(), FactError> {
        if self.schema != SCHEMA {
            return Err(FactError::UnsupportedSchema(self.schema.clone()));
        }
        if self.schema_minor < 0 || self.schema_minor > SCHEMA_MINOR {
            return Err(FactError::UnsupportedSchemaMinor(self.schema_minor));
        }
        for (name, value) in [
            ("event_id", &self.event_id),
            ("event_type", &self.event_type),
            ("namespace", &self.namespace),
            ("environment", &self.environment),
            ("execution_id", &self.execution_id),
            ("workflow_id", &self.workflow_id),
            ("version", &self.version),
        ] {
            if value.trim().is_empty() {
                return Err(FactError::MissingField(name));
            }
        }
        if !EVENT_TYPES.contains(&self.event_type.as_str()) {
            return Err(FactError::UnsupportedEventType(self.event_type.clone()));
        }
        if self.occurred_at.is_none() {
            return Err(FactError::MissingOccurredAt);
        }
        for observation in &self.observations {
            validate_observation(observation)?;
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: fact serializes."
    )]
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, FactError> {
        let mut fact = self.clone();
        fact.schema = SCHEMA.into();
        fact.schema_minor = SCHEMA_MINOR;
        fact.validate()?;
        Ok(serde_json::to_vec(&fact).expect("fact serializes"))
    }

    pub fn parse(data: &[u8]) -> Result<Self, FactError> {
        let fact: Self = serde_json::from_slice(data)
            .map_err(|_| FactError::UnsupportedSchema("<unparseable>".into()))?;
        fact.validate()?;
        Ok(fact)
    }
}

pub fn event_id(
    namespace: &str,
    environment: &str,
    execution_id: &str,
    suffixes: &[&str],
) -> String {
    let mut parts = vec![namespace, environment, execution_id];
    parts.extend_from_slice(suffixes);
    parts.join("/")
}

pub fn terminal_event_id(
    namespace: &str,
    environment: &str,
    execution_id: &str,
    revision: i64,
    status: &str,
) -> String {
    event_id(
        namespace,
        environment,
        execution_id,
        &[&format!("terminal/{revision}/{status}")],
    )
}

pub fn metric_event_id(
    namespace: &str,
    environment: &str,
    execution_id: &str,
    name: &str,
) -> String {
    event_id(
        namespace,
        environment,
        execution_id,
        &[&format!("metric/{name}")],
    )
}

pub fn metric_observation_event_id(
    namespace: &str,
    environment: &str,
    execution_id: &str,
    invocation_id: &str,
    name: &str,
) -> String {
    event_id(
        namespace,
        environment,
        execution_id,
        &["metric", invocation_id, name],
    )
}

pub fn hash_key(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hasher.update([0]);
        }
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RuntimeFact {
    pub schema: String,
    pub event_id: String,
    pub event_type: String,
    pub occurred_at: DateTime<Utc>,
    pub namespace: String,
    pub environment: String,
    pub execution_id: String,
    pub workflow_id: String,
    pub version: String,
    pub execution_status: String,
    #[serde(default)]
    pub node_id: String,
    #[serde(default)]
    pub node_type: String,
    #[serde(default)]
    pub attempt: i32,
    #[serde(default)]
    pub duration_ms: i64,
    #[serde(default)]
    pub observations: Vec<Value>,
    #[serde(default)]
    pub attributes: serde_json::Map<String, Value>,
}

#[cfg(test)]
mod tests {
    use crate::telemetry::facts::{
        EVENT_EXECUTION_STARTED, ExecutionFactV1, FactError, Observation, SCHEMA, Utc, Value,
        event_id, hash_key, metric_observation_event_id, terminal_event_id,
    };
    use serde_json::json;

    fn valid_fact() -> ExecutionFactV1 {
        ExecutionFactV1 {
            schema: SCHEMA.into(),
            event_id: event_id("default", "development", "exec-1", &["started"]),
            event_type: EVENT_EXECUTION_STARTED.into(),
            occurred_at: Some(Utc::now()),
            namespace: "default".into(),
            environment: "development".into(),
            execution_id: "exec-1".into(),
            workflow_id: "wf-1".into(),
            version: "1.0.0".into(),
            ..ExecutionFactV1::default()
        }
    }

    #[test]
    fn event_ids_are_joined_not_hashed() {
        assert_eq!(
            event_id("ns", "env", "e-1", &["started"]),
            "ns/env/e-1/started"
        );
        assert_eq!(
            terminal_event_id("ns", "env", "e-1", 7, "completed"),
            "ns/env/e-1/terminal/7/completed"
        );
        assert_eq!(
            metric_observation_event_id("ns", "env", "e-1", "e-1:0:A", "score"),
            "ns/env/e-1/metric/e-1:0:A/score"
        );
    }

    #[test]
    fn fact_round_trips_through_json() {
        let fact = valid_fact();
        let bytes = fact.to_json_bytes().unwrap();
        let parsed = ExecutionFactV1::parse(&bytes).unwrap();
        assert_eq!(parsed, fact);
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["event_type"], json!("execution.started"));
        assert_eq!(value["schema"], json!(SCHEMA));
    }

    #[test]
    fn fact_validation_rejects_bad_input() {
        let mut missing = valid_fact();
        missing.workflow_id = String::new();
        assert_eq!(
            missing.validate().unwrap_err(),
            FactError::MissingField("workflow_id")
        );

        let mut bad_type = valid_fact();
        bad_type.event_type = "workflow.exploded".into();
        assert!(matches!(
            bad_type.validate().unwrap_err(),
            FactError::UnsupportedEventType(_)
        ));

        let mut bad_schema = valid_fact();
        bad_schema.schema = "v2".into();
        assert!(matches!(
            bad_schema.validate().unwrap_err(),
            FactError::UnsupportedSchema(_)
        ));
    }

    #[test]
    fn observations_must_be_scalar_and_typed() {
        let mut fact = valid_fact();
        fact.observations = vec![Observation {
            name: "score".into(),
            observation_type: "number".into(),
            value: Some(json!(0.93)),
            dimensions: None,
        }];
        assert!(fact.validate().is_ok());

        fact.observations[0].observation_type = "gauge".into();
        assert!(matches!(
            fact.validate().unwrap_err(),
            FactError::UnsupportedObservationType(_)
        ));

        fact.observations[0].observation_type = "number".into();
        fact.observations[0].value = Some(json!({"nested": true}));
        assert!(matches!(
            fact.validate().unwrap_err(),
            FactError::ObservationNotScalar(_)
        ));
    }

    #[test]
    fn hash_key_is_stable_and_separator_sensitive() {
        assert_eq!(hash_key(&["a", "b"]), hash_key(&["a", "b"]));
        assert_ne!(hash_key(&["a", "b"]), hash_key(&["ab"]));
    }
}
