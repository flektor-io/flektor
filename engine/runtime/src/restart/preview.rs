use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::domain::error::CoreError;
use crate::domain::state::{ExecutionPins, ExecutionView, RetentionMarks};
use crate::domain::utils::Version;

use crate::restart::JournalRange;
use crate::restart::reuse::{REUSE_POLICY_VERSION, ReusePlan};

pub const DEFAULT_PREVIEW_TTL_SECONDS: i64 = 15 * 60;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewToken {
    pub digest: String,
    pub expires_at: DateTime<Utc>,
}

impl PreviewToken {
    pub fn verify(&self, expected_digest: &str, now: DateTime<Utc>) -> Result<(), CoreError> {
        if now > self.expires_at {
            return Err(CoreError::PreviewExpired {
                reason: "the preview window closed".into(),
            });
        }
        if self.digest != expected_digest {
            return Err(CoreError::PreviewExpired {
                reason: "the execution, definition or retention changed since the preview".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestartPreview {
    #[serde(flatten)]
    pub plan: ReusePlan,
    pub token: PreviewToken,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discarded_suffix: Option<JournalRange>,
}

pub struct PreviewInputs<'a> {
    pub plan: &'a ReusePlan,

    pub boundary: &'a ExecutionView,
    pub retention: Option<&'a RetentionMarks>,
    pub pins: &'a ExecutionPins,
    pub target_version: Option<Version>,
    pub target_profile: Option<&'a str>,
    pub engine_semantics: Version,
}

pub fn preview_digest(inputs: &PreviewInputs<'_>) -> String {
    let plan = inputs.plan;
    let entries = plan
        .entries
        .iter()
        .map(|entry| {
            json!({
                "node": entry.node_id,
                "occurrence": entry.occurrence,
                "decision": entry.decision,
                "range": entry.source_range,
                "output": entry.output_fingerprint,
            })
        })
        .collect::<Vec<_>>();

    let material = json!({
        "policy": REUSE_POLICY_VERSION,
        "semantics": inputs.engine_semantics,
        "sourceExecution": plan.source_execution,
        "prefix": plan.prefix,
        "seed": plan.seed,
        "boundaryRevision": inputs.boundary.revision,
        "boundaryTimeline": inputs.boundary.timeline_boundary,
        "sourceFingerprint": plan.source_definition_fingerprint,
        "targetFingerprint": plan.target_definition_fingerprint,
        "targetVersion": inputs.target_version,
        "targetProfile": inputs.target_profile,
        "retention": inputs.retention,
        "pins": inputs.pins,
        "entries": entries,
        "blockers": plan.blockers,
    });

    digest(&material)
}

pub fn issue_token(inputs: &PreviewInputs<'_>, now: DateTime<Utc>) -> PreviewToken {
    PreviewToken {
        digest: preview_digest(inputs),
        expires_at: now + Duration::seconds(DEFAULT_PREVIEW_TTL_SECONDS),
    }
}

fn digest(value: &Value) -> String {
    let encoded = serde_json::to_vec(value).unwrap_or_default();
    format!("sha256:{}", hex::encode(Sha256::digest(encoded)))
}
