use crate::code::code_contracts::{CodeBoundaryOutcome, CodeVersionDecision};
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet as CollectionsBTreeSet;

const CODE_EXTENSION_STATE_VERSION: u32 = 1;

/// Persisted history owned by the Code extension. Shared Core stores and replays these bytes
/// without interpreting the Code-specific records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CodeExtensionState {
    pub(crate) version: u32,
    pub(crate) boundaries: Vec<CodeBoundaryOutcome>,
    pub(crate) version_decisions: Vec<CodeVersionDecision>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredCodeExtensionState {
    Current(CodeExtensionState),
    LegacyBoundaries(Vec<CodeBoundaryOutcome>),
}

impl CodeExtensionState {
    pub(crate) fn empty() -> Self {
        Self {
            version: CODE_EXTENSION_STATE_VERSION,
            boundaries: Vec::new(),
            version_decisions: Vec::new(),
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, CoreError> {
        if bytes.is_empty() {
            return Ok(Self::empty());
        }
        let stored: StoredCodeExtensionState =
            serde_json::from_slice(bytes).map_err(|_error| CoreError::InvalidCommand {
                reason: format!(
                    "Code extension state is invalid: {error}",
                    error = "<redacted>"
                ),
            })?;
        let state = match stored {
            StoredCodeExtensionState::Current(state) => state,
            StoredCodeExtensionState::LegacyBoundaries(boundaries) => Self {
                version: CODE_EXTENSION_STATE_VERSION,
                boundaries,
                version_decisions: Vec::new(),
            },
        };
        state.validate()?;
        Ok(state)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, CoreError> {
        self.validate()?;
        serde_json::to_vec(self).map_err(|_error| CoreError::InvalidCommand {
            reason: format!(
                "Code extension state could not be encoded: {error}",
                error = "<redacted>"
            ),
        })
    }

    fn validate(&self) -> Result<(), CoreError> {
        if self.version != CODE_EXTENSION_STATE_VERSION {
            return Err(CoreError::InvalidCommand {
                reason: "Code extension state version is unsupported".into(),
            });
        }
        let mut boundary_ids = CollectionsBTreeSet::new();
        for boundary in &self.boundaries {
            boundary.validate()?;
            if !boundary_ids.insert(&boundary.boundary_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "Code extension state contains duplicate boundaries".into(),
                });
            }
        }
        let mut change_ids = CollectionsBTreeSet::new();
        for decision in &self.version_decisions {
            decision.validate()?;
            if !change_ids.insert(&decision.change_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "Code extension state contains duplicate version decisions".into(),
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CodeExtensionState;
    use crate::code::code_contracts::CodeBoundaryOutcome;
    use crate::code::code_contracts::CodePayload;
    use serde_json::json;

    #[test]
    fn legacy_boundary_arrays_decode_and_upgrade_on_the_next_write() {
        let boundary = CodeBoundaryOutcome::success(
            "read-order",
            "boundary:stable",
            CodePayload::inline_json(&json!({ "id": 42 })).expect("payload"),
        )
        .expect("boundary");
        let legacy = serde_json::to_vec(&vec![boundary.clone()]).expect("legacy state");

        let decoded = CodeExtensionState::decode(&legacy).expect("decode legacy state");

        assert_eq!(decoded.boundaries, vec![boundary]);
        assert!(decoded.version_decisions.is_empty());
        assert_ne!(decoded.encode().expect("encode upgraded state"), legacy);
    }
}
