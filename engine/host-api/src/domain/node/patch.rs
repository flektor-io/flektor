use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

use crate::domain::extension::WorkflowExtensionJournalPatch;
use crate::domain::utils::JsonMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
/// Validation failure for bounded variable and extension state patches.
pub enum PatchValidationError {
    /// The patch exceeds the allowed number of keys.
    #[error("{label} exceeds the key limit")]
    KeyLimitExceeded { label: &'static str },
    /// The patch contains an empty key in its unset list.
    #[error("{label} contains an empty key")]
    EmptyKey { label: &'static str },
    /// The serialized patch exceeds the allowed byte size.
    #[error("{label} exceeds the byte limit")]
    ByteLimitExceeded { label: &'static str },
}

/// Borrowed set and unset collections shared by the bounded patch types.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
struct PatchEntries<'a> {
    set: &'a JsonMap,
    unset: &'a [String],
}

impl PatchEntries<'_> {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: patches are serializable."
    )]
    fn validate(self, label: &'static str) -> Result<(), PatchValidationError> {
        if self.set.len() > 256 || self.unset.len() > 256 {
            return Err(PatchValidationError::KeyLimitExceeded { label });
        }
        if self.unset.iter().any(|key| key.trim().is_empty()) {
            return Err(PatchValidationError::EmptyKey { label });
        }
        let encoded = serde_json::to_vec(&self).expect("patches are serializable");
        if encoded.len() > 1024 * 1024 {
            return Err(PatchValidationError::ByteLimitExceeded { label });
        }
        Ok(())
    }

    fn apply(self, map: &mut JsonMap) {
        for key in self.unset {
            map.remove(key);
        }
        for (key, value) in self.set {
            map.insert(key.clone(), value.clone());
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Bounded variable changes returned by a node execution.
pub struct VariablePatch {
    #[serde(default)]
    /// Values to insert or replace in workflow variables.
    pub set: JsonMap,
    #[serde(default)]
    /// Variable keys to remove before applying `set` values.
    pub unset: Vec<String>,
}

impl VariablePatch {
    /// Maximum number of keys accepted in either patch collection.
    pub const MAX_KEYS: usize = 256;
    /// Maximum serialized patch size, in bytes.
    pub const MAX_BYTES: usize = 1024 * 1024;

    fn entries(&self) -> PatchEntries<'_> {
        PatchEntries {
            set: &self.set,
            unset: &self.unset,
        }
    }

    /// Applies the patch by removing keys first, then inserting values.
    pub fn apply_to(&self, map: &mut JsonMap) {
        self.entries().apply(map);
    }

    /// Checks the key count and serialized byte limit before applying the patch.
    pub fn validate(&self) -> Result<(), PatchValidationError> {
        self.entries().validate("variable patch")
    }

    /// Validates and then applies the patch to the target map.
    pub fn apply_validated(&self, map: &mut JsonMap) -> Result<(), PatchValidationError> {
        self.validate()?;
        self.apply_to(map);
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Bounded state changes returned by a workflow extension.
pub struct ExtensionStatePatch {
    #[serde(default)]
    /// Values to insert or replace in extension state.
    pub set: JsonMap,
    #[serde(default)]
    /// Extension state keys to remove before applying `set` values.
    pub unset: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional workflow journal patch committed with the state update.
    pub workflow_journal: Option<WorkflowExtensionJournalPatch>,
}

/// Extension state patches keyed by extension name.
pub type ExtensionStatePatches = BTreeMap<String, ExtensionStatePatch>;

impl ExtensionStatePatch {
    /// Maximum number of keys accepted in either patch collection.
    pub const MAX_KEYS: usize = 256;
    /// Maximum serialized patch size, in bytes.
    pub const MAX_BYTES: usize = 1024 * 1024;

    fn entries(&self) -> PatchEntries<'_> {
        PatchEntries {
            set: &self.set,
            unset: &self.unset,
        }
    }

    /// Checks the key count and serialized byte limit.
    pub fn validate(&self) -> Result<(), PatchValidationError> {
        self.entries().validate("extension state patch")
    }

    /// Validates and applies this patch to extension state.
    pub fn apply_to(&self, state: &mut JsonMap) -> Result<(), PatchValidationError> {
        self.validate()?;
        self.entries().apply(state);
        Ok(())
    }

    /// Applies the patch after validating its size and key constraints.
    pub fn apply_validated(&self, state: &mut JsonMap) -> Result<(), PatchValidationError> {
        self.apply_to(state)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{ExtensionStatePatch, JsonMap, PatchValidationError, VariablePatch};
    use serde_json::json;

    fn patch(set: JsonMap, unset: Vec<String>) -> VariablePatch {
        VariablePatch { set, unset }
    }

    #[test]
    fn a_patch_unsets_before_it_sets() {
        // Arrange
        let mut map =
            JsonMap::from_iter([("a".to_string(), json!(1)), ("b".to_string(), json!(2))]);
        let patch = patch(
            JsonMap::from_iter([("b".to_string(), json!(3))]),
            vec!["a".to_string(), "b".to_string()],
        );

        // Act
        patch.apply_to(&mut map);

        // Assert
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("b"), Some(&json!(3)));
    }

    #[test]
    fn an_empty_patch_leaves_the_map_untouched() {
        // Arrange
        let mut map = JsonMap::from_iter([("a".to_string(), json!(1))]);
        let patch = VariablePatch::default();

        // Act
        patch.apply_to(&mut map);

        // Assert
        assert_eq!(map.len(), 1);
        assert!(patch.validate().is_ok());
    }

    #[test]
    fn a_patch_over_the_key_limit_is_rejected() {
        // Arrange
        let many_set = patch(
            (0..=VariablePatch::MAX_KEYS)
                .map(|index| (format!("k{index}"), json!(1)))
                .collect(),
            Vec::new(),
        );
        let many_unset = patch(
            JsonMap::new(),
            (0..=VariablePatch::MAX_KEYS)
                .map(|index| format!("k{index}"))
                .collect(),
        );

        // Act
        let set_result = many_set.validate();
        let unset_result = many_unset.validate();

        // Assert
        assert_eq!(
            set_result,
            Err(PatchValidationError::KeyLimitExceeded {
                label: "variable patch"
            })
        );
        assert_eq!(
            unset_result,
            Err(PatchValidationError::KeyLimitExceeded {
                label: "variable patch"
            })
        );
    }

    #[test]
    fn a_patch_with_a_blank_unset_key_is_rejected() {
        // Arrange
        let patch = patch(JsonMap::new(), vec!["  ".to_string()]);

        // Act
        let result = patch.validate();

        // Assert
        assert_eq!(
            result,
            Err(PatchValidationError::EmptyKey {
                label: "variable patch"
            })
        );
    }

    #[test]
    fn a_patch_over_the_byte_limit_is_rejected() {
        // Arrange
        let patch = patch(
            JsonMap::from_iter([(
                "big".to_string(),
                json!("x".repeat(VariablePatch::MAX_BYTES + 1)),
            )]),
            Vec::new(),
        );

        // Act
        let result = patch.validate();

        // Assert
        assert_eq!(
            result,
            Err(PatchValidationError::ByteLimitExceeded {
                label: "variable patch"
            })
        );
    }

    #[test]
    fn applying_a_validated_patch_reports_the_validation_error() {
        // Arrange
        let mut map = JsonMap::new();
        let valid = patch(
            JsonMap::from_iter([("a".to_string(), json!(1))]),
            Vec::new(),
        );
        let invalid = patch(JsonMap::new(), vec!["  ".to_string()]);

        // Act
        let ok = valid.apply_validated(&mut map);
        let rejected = invalid.apply_validated(&mut map);

        // Assert
        assert!(ok.is_ok());
        assert_eq!(map.get("a"), Some(&json!(1)));
        assert!(rejected.is_err());
    }

    #[test]
    fn an_extension_state_patch_validates_before_it_applies() {
        // Arrange
        let mut state = JsonMap::from_iter([("old".to_string(), json!(1))]);
        let valid = ExtensionStatePatch {
            set: JsonMap::from_iter([("new".to_string(), json!(2))]),
            unset: vec!["old".to_string()],
            workflow_journal: None,
        };
        let invalid = ExtensionStatePatch {
            set: JsonMap::new(),
            unset: vec!["  ".to_string()],
            workflow_journal: None,
        };

        // Act
        let applied = valid.apply_to(&mut state);
        let rejected = invalid.apply_validated(&mut state);

        // Assert
        assert!(applied.is_ok());
        assert_eq!(state.get("new"), Some(&json!(2)));
        assert_eq!(state.get("old"), None);
        assert!(rejected.is_err());
        assert!(valid.validate().is_ok());
    }

    #[test]
    fn both_patch_shapes_round_trip_through_camel_case_json() {
        // Arrange
        let variable = patch(
            JsonMap::from_iter([("a".to_string(), json!(1))]),
            vec!["b".into()],
        );
        let extension = ExtensionStatePatch {
            set: JsonMap::from_iter([("a".to_string(), json!(1))]),
            unset: vec!["b".into()],
            workflow_journal: None,
        };

        // Act
        let variable_encoded = serde_json::to_value(&variable).expect("serialize");
        let variable_decoded: VariablePatch =
            serde_json::from_value(variable_encoded.clone()).expect("decode");
        let extension_encoded = serde_json::to_value(&extension).expect("serialize");
        let extension_decoded: ExtensionStatePatch =
            serde_json::from_value(extension_encoded).expect("decode");

        // Assert
        assert_eq!(variable_encoded["unset"], json!(["b"]));
        assert_eq!(variable_decoded, variable);
        assert_eq!(extension_decoded, extension);
        assert_eq!(ExtensionStatePatch::MAX_KEYS, 256);
        assert_eq!(ExtensionStatePatch::MAX_BYTES, 1024 * 1024);
    }
}
