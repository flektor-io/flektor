use crate::domain::utils::JsonMap;
use std::time::Duration;

use crate::domain::error::CoreError;
use crate::domain::error::CoreError::InvalidCommand;
use crate::domain::node::VariablePatch;
use crate::domain::state::{StateKey, StateOperation};
use serde::{Deserialize, Serialize};

pub type VariablesPatch = VariablePatch;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionWait {
    Timer {
        #[serde(with = "duration_millis")]
        duration: Duration,
    },
    Event {
        event_name: String,
        correlation_key: String,
        #[serde(with = "duration_millis")]
        timeout: Duration,
    },
    ExternalSignal {
        topic: String,
        correlation_key: String,
        #[serde(with = "duration_millis")]
        timeout: Duration,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatePatch {
    #[serde(default)]
    pub set: JsonMap,
    #[serde(default)]
    pub unset: Vec<String>,
}

impl StatePatch {
    pub const MAX_KEYS: usize = 256;
    pub const MAX_BYTES: usize = 1024 * 1024;

    pub fn validate(&self) -> Result<(), ExtensionExecutionError> {
        if self.set.len() > Self::MAX_KEYS || self.unset.len() > Self::MAX_KEYS {
            return Err(ExtensionExecutionError::StateTooLarge);
        }
        let encoded =
            serde_json::to_vec(self).map_err(|_| ExtensionExecutionError::InvalidState)?;
        if encoded.len() > Self::MAX_BYTES {
            return Err(ExtensionExecutionError::StateTooLarge);
        }
        if self.unset.iter().any(|key| key.trim().is_empty()) {
            return Err(ExtensionExecutionError::InvalidState);
        }
        Ok(())
    }

    pub fn apply_to(&self, state: &mut JsonMap) -> Result<(), ExtensionExecutionError> {
        self.validate()?;
        for key in &self.unset {
            state.remove(key);
        }
        for (key, value) in &self.set {
            state.insert(key.clone(), value.clone());
        }
        Ok(())
    }

    pub fn to_state_operations(
        &self,
        extension_id: impl Into<String>,
    ) -> Result<Vec<StateOperation>, CoreError> {
        self.validate().map_err(|error| InvalidCommand {
            reason: format!("{error:?}"),
        })?;
        let extension_id = extension_id.into();
        let mut operations = Vec::with_capacity(self.set.len() + self.unset.len());
        for (name, value) in &self.set {
            operations.push(StateOperation::Set {
                key: StateKey::extension(extension_id.clone(), name)?,
                value: value.clone(),
                expected_revision: None,
            });
        }
        for name in &self.unset {
            operations.push(StateOperation::Clear {
                key: StateKey::extension(extension_id.clone(), name)?,
                expected_revision: None,
            });
        }
        Ok(operations)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExtensionExecutionError {
    VersionUnavailable,
    StateIncompatible,
    WaitRejected,
    StateTooLarge,
    InvalidState,
    InvalidResult,
    Message(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ExtensionResult {
    Complete {
        #[serde(default)]
        output: JsonMap,
        #[serde(default)]
        variables_patch: VariablePatch,
    },
    Suspend {
        wait: ExtensionWait,
        #[serde(default)]
        state_patch: StatePatch,
    },
    Fail {
        error: ExtensionExecutionError,
        #[serde(default)]
        retryable_hint: bool,
    },
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(value.as_millis() as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::plugin::execution::{
        ExtensionExecutionError, ExtensionResult, ExtensionWait, StatePatch,
    };
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn state_patches_validate_apply_and_convert_to_operations() {
        // Arrange
        let mut state =
            serde_json::Map::from_iter([("old".into(), json!(1)), ("keep".into(), json!(true))]);
        let patch = StatePatch {
            set: serde_json::Map::from_iter([("new".into(), json!(2))]),
            unset: vec!["old".into()],
        };

        // Act
        patch.apply_to(&mut state).unwrap();
        let operations = patch.to_state_operations("extension").unwrap();

        // Assert
        assert_eq!(state.get("old"), None);
        assert_eq!(state.get("new"), Some(&json!(2)));
        assert_eq!(operations.len(), 2);
        assert!(patch.validate().is_ok());
    }

    #[test]
    fn state_patches_reject_empty_unsets_and_excessive_keys() {
        // Arrange
        let invalid = StatePatch {
            unset: vec![" ".into()],
            ..StatePatch::default()
        };
        let excessive = StatePatch {
            set: (0..=StatePatch::MAX_KEYS)
                .map(|index| (format!("key-{index}"), json!(index)))
                .collect(),
            ..StatePatch::default()
        };

        // Act
        let invalid_result = invalid.validate();
        let excessive_result = excessive.validate();

        // Assert
        assert!(invalid_result.is_err());
        assert!(excessive_result.is_err());
    }

    #[test]
    fn state_patches_reject_oversized_payloads_and_propagate_validation_errors() {
        // Arrange
        let oversized = StatePatch {
            set: serde_json::Map::from_iter([(
                "payload".into(),
                json!("x".repeat(StatePatch::MAX_BYTES)),
            )]),
            ..StatePatch::default()
        };
        let invalid = StatePatch {
            unset: vec!["".into()],
            ..StatePatch::default()
        };
        let mut state = serde_json::Map::new();

        // Act
        let oversized_result = oversized.validate();
        let apply_result = invalid.apply_to(&mut state);
        let operations_result = invalid.to_state_operations("extension");

        // Assert
        assert_eq!(
            oversized_result,
            Err(ExtensionExecutionError::StateTooLarge)
        );
        assert_eq!(apply_result, Err(ExtensionExecutionError::InvalidState));
        assert!(operations_result.is_err());
    }

    #[test]
    fn extension_results_serialize_all_outcomes_with_default_fields() {
        // Arrange
        let results = [
            ExtensionResult::Complete {
                output: serde_json::Map::new(),
                variables_patch: Default::default(),
            },
            ExtensionResult::Suspend {
                wait: ExtensionWait::Timer {
                    duration: Duration::from_millis(25),
                },
                state_patch: StatePatch::default(),
            },
            ExtensionResult::Fail {
                error: ExtensionExecutionError::Message("failed".into()),
                retryable_hint: true,
            },
        ];

        // Act
        let round_tripped = results
            .iter()
            .map(|result| serde_json::from_value(serde_json::to_value(result).unwrap()).unwrap())
            .collect::<Vec<ExtensionResult>>();

        // Assert
        assert_eq!(round_tripped, results);
    }

    #[test]
    fn extension_wait_variants_round_trip_duration_units() {
        // Arrange
        let waits = [
            ExtensionWait::Timer {
                duration: Duration::from_millis(1500),
            },
            ExtensionWait::Event {
                event_name: "ready".into(),
                correlation_key: "id".into(),
                timeout: Duration::from_secs(2),
            },
            ExtensionWait::ExternalSignal {
                topic: "topic".into(),
                correlation_key: "id".into(),
                timeout: Duration::from_secs(3),
            },
        ];

        // Act
        let round_tripped = waits
            .iter()
            .map(|wait| serde_json::from_value(serde_json::to_value(wait).unwrap()).unwrap())
            .collect::<Vec<ExtensionWait>>();

        // Assert
        assert_eq!(round_tripped, waits);
    }
}
