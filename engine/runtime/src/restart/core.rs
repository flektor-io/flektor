use crate::domain::context::ProfileSelector;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowDocument;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeSet;

use crate::contracts::ports::RestartLink;
use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;
use crate::domain::state::{StateEntry, StateKey};
use crate::domain::utils::JsonMap;
use crate::restart::{JournalSequence, PreviewToken};

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartRequest {
    pub up_to_sequence: JournalSequence,

    pub target_definition: Option<WorkflowDocument>,
    pub target_version: Option<Version>,

    pub preview_token: Option<PreviewToken>,

    pub profile_override: Option<ProfileSelector>,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartAsNewSelector {
    #[serde(default)]
    pub state_keys: Vec<String>,
    #[serde(default)]
    pub invocation_outputs: Vec<String>,
    #[serde(default)]
    pub promise_views: Vec<String>,
}

impl RestartAsNewSelector {
    pub fn validate(&self) -> Result<(), CoreError> {
        let mut state_keys = BTreeSet::new();
        for key in &self.state_keys {
            if key.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "restartAsNew state keys must not be empty".into(),
                });
            }
            if !state_keys.insert(key) {
                return Err(CoreError::InvalidCommand {
                    reason: "restartAsNew state keys must be unique".into(),
                });
            }
        }
        validate_unique(&self.invocation_outputs, "invocation outputs")?;
        validate_unique(&self.promise_views, "promise views")?;
        Ok(())
    }

    pub fn canonical(&self) -> serde_json::Value {
        serde_json::json!({
            "stateKeys": self.state_keys,
            "invocationOutputs": self.invocation_outputs,
            "promiseViews": self.promise_views,
        })
    }
}

fn validate_unique(values: &[String], label: &str) -> Result<(), CoreError> {
    let mut unique = BTreeSet::new();
    for value in values {
        if value.trim().is_empty() || !unique.insert(value) {
            return Err(CoreError::InvalidCommand {
                reason: format!("restartAsNew {label} must contain unique non-empty values"),
            });
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RestartReceiptOutcome {
    Created,
    Deduplicated,
    Conflict,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartReceipt {
    pub source_execution: ExecutionRef,
    pub new_execution: ExecutionRef,
    pub outcome: RestartReceiptOutcome,
    pub dedupe_key: String,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RestartAsNewSeed {
    pub state: JsonMap,
    pub outputs: CollectionsBTreeMap<String, JsonMap>,
    pub kv_state: CollectionsBTreeMap<StateKey, StateEntry>,
    pub promises: Option<serde_json::Value>,
}

const FINGERPRINT_KEY_BYTES: usize = 16;

pub fn restart_key(
    original: &ExecutionRef,
    up_to_sequence: JournalSequence,
    target_fingerprint: &str,
) -> String {
    let discriminator = target_fingerprint
        .get(..FINGERPRINT_KEY_BYTES)
        .unwrap_or(target_fingerprint);
    format!(
        "{}#restart@{up_to_sequence}#{discriminator}",
        original.execution_id
    )
}

pub fn restart_as_new_key(
    original: &ExecutionRef,
    target_definition_fingerprint: &str,
    selector: &RestartAsNewSelector,
) -> String {
    let material = serde_json::json!({
        "sourceExecution": original,
        "targetDefinition": target_definition_fingerprint,
        "derive": selector.canonical(),
    });
    let encoded = serde_json::to_vec(&material).unwrap_or_default();
    let digest = sha2::Sha256::digest(encoded);
    format!(
        "{}#restart-as-new#{}",
        original.execution_id,
        hex::encode(digest)
    )
}

pub fn link(
    original: ExecutionRef,
    restarted_execution: ExecutionRef,
    up_to_sequence: JournalSequence,
    restarted_at: chrono::DateTime<chrono::Utc>,
    reason: String,
) -> RestartLink {
    RestartLink {
        restarted_from: original,
        restarted_execution,
        up_to_sequence: up_to_sequence.into(),
        restarted_at,
        reason,
    }
}
