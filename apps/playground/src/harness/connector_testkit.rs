use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use flektor_plugin_sdk::{CapabilityInvoker, ConnectorServices, OperatorError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Default)]
pub struct ConnectorTestkit {
    state: Arc<Mutex<TestkitState>>,
}

#[derive(Default)]
struct TestkitState {
    sequences: BTreeMap<String, VecDeque<Result<Value, OperatorError>>>,
    interactions: Vec<Interaction>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Interaction {
    pub ordinal: usize,
    pub capability: String,
    pub input: Value,
}

impl ConnectorTestkit {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn sequence<I>(&self, capability: impl Into<String>, outcomes: I)
    where
        I: IntoIterator<Item = Result<Value, OperatorError>>,
    {
        self.state
            .lock()
            .expect("testkit state lock")
            .sequences
            .insert(capability.into(), outcomes.into_iter().collect());
    }

    pub fn responses<I>(&self, capability: impl Into<String>, responses: I)
    where
        I: IntoIterator<Item = Value>,
    {
        self.sequence(capability, responses.into_iter().map(Ok));
    }

    pub fn failures<I>(&self, capability: impl Into<String>, failures: I)
    where
        I: IntoIterator<Item = OperatorError>,
    {
        self.sequence(capability, failures.into_iter().map(Err));
    }

    pub fn interactions(&self) -> Vec<Interaction> {
        self.state
            .lock()
            .expect("testkit state lock")
            .interactions
            .clone()
    }

    pub fn assert_interactions(&self, expected: &[(&str, Value)]) -> Result<(), String> {
        let actual = self.interactions();
        if actual.len() != expected.len() {
            return Err(format!(
                "expected {} interactions, observed {}: {:?}",
                expected.len(),
                actual.len(),
                actual
            ));
        }
        for (interaction, (capability, input)) in actual.iter().zip(expected) {
            if interaction.capability != *capability || interaction.input != redact(input) {
                return Err(format!(
                    "interaction mismatch at {}: expected ({capability}, {:?}), observed {:?}",
                    interaction.ordinal, "<redacted>", "<redacted>"
                ));
            }
        }
        Ok(())
    }

    pub fn services(&self) -> ConnectorServices {
        ConnectorServices {
            capabilities: Arc::new(self.clone()),
            ..ConnectorServices::default()
        }
    }
}

#[async_trait]
impl CapabilityInvoker for ConnectorTestkit {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        let mut state = self.state.lock().expect("testkit state lock");
        let ordinal = state.interactions.len();
        state.interactions.push(Interaction {
            ordinal,
            capability: capability.to_owned(),
            input: redact(&input),
        });
        let Some(sequence) = state.sequences.get_mut(capability) else {
            return Err(OperatorError::new(
                "testkit_capability_unconfigured",
                format!("no deterministic sequence configured for {capability}"),
            ));
        };
        sequence.pop_front().unwrap_or_else(|| {
            Err(OperatorError::new(
                "testkit_sequence_exhausted",
                format!("deterministic sequence exhausted for {capability}"),
            ))
        })
    }
}

pub fn redact(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut redacted = Map::new();
            for (key, value) in object {
                if is_sensitive_key(key) {
                    redacted.insert(key.clone(), Value::String("[REDACTED]".into()));
                } else {
                    redacted.insert(key.clone(), redact(value));
                }
            }
            Value::Object(redacted)
        }
        Value::Array(values) => Value::Array(values.iter().map(redact).collect()),
        value => value.clone(),
    }
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized = key
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase();
    normalized.contains("authorization")
        || normalized.contains("cookie")
        || normalized.contains("password")
        || normalized.contains("secret")
        || normalized.contains("accesstoken")
        || normalized == "token"
        || normalized == "clientid"
}

#[cfg(test)]
mod tests {
    use crate::harness::connector_testkit::{ConnectorTestkit, redact};
    use flektor_plugin_sdk::OperatorError;
    use serde_json::json;

    #[tokio::test]
    async fn sequences_and_interactions_are_deterministic_and_redacted() {
        let kit = ConnectorTestkit::new();
        kit.responses(
            "flektor.http.request.v1",
            [json!({"statusCode": 503}), json!({"statusCode": 200})],
        );
        let services = kit.services();
        assert_eq!(
            services
                .capabilities
                .invoke(
                    "flektor.http.request.v1",
                    json!({"headers":{"Authorization":"Bearer secret"},"id":7}),
                )
                .await
                .expect("first response")["statusCode"],
            503
        );
        assert_eq!(
            services
                .capabilities
                .invoke("flektor.http.request.v1", json!({"id":7}))
                .await
                .expect("second response")["statusCode"],
            200
        );
        kit.assert_interactions(&[
            (
                "flektor.http.request.v1",
                json!({"headers":{"Authorization":"Bearer secret"},"id":7}),
            ),
            ("flektor.http.request.v1", json!({"id":7})),
        ])
        .expect("normalized interactions");
    }

    #[tokio::test]
    async fn failures_are_consumed_in_order_and_exhaustion_is_typed() {
        let kit = ConnectorTestkit::new();
        kit.failures(
            "flektor.http.request.v1",
            [OperatorError::new("timeout", "upstream timeout")],
        );
        let error = kit
            .services()
            .capabilities
            .invoke("flektor.http.request.v1", json!({}))
            .await
            .expect_err("first result is a failure");
        assert_eq!(error.code, "timeout");
        let error = kit
            .services()
            .capabilities
            .invoke("flektor.http.request.v1", json!({}))
            .await
            .expect_err("second result exhausts the sequence");
        assert_eq!(error.code, "testkit_sequence_exhausted");
    }

    #[test]
    fn redaction_preserves_shape_and_nested_values() {
        assert_eq!(
            redact(&json!({"client_secret":"value","nested":[{"token":"raw"}],"ok":true})),
            json!({"client_secret":"[REDACTED]","nested":[{"token":"[REDACTED]"}],"ok":true})
        );
    }

    #[test]
    fn connector_matrix_fixture_is_versioned_and_static() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../scenarios/fixtures/connector-v1/catalog-lookup-matrix.json"
        ))
        .expect("connector matrix fixture JSON");
        assert_eq!(fixture["version"], "connector-v1");
        assert_eq!(fixture["scenarios"].as_array().map(Vec::len), Some(3));
    }
}
