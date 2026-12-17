use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionTableResult {
    pub matched: Vec<String>,
    pub output: Value,
}

/// Bounded, value-redacted summary of decision-table rule coverage.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionTableCoverageReport {
    pub regions_checked: usize,
    pub findings: Vec<DecisionTableCoverageFinding>,
    pub truncated: bool,
}

/// A gap or overlap identified in the table's finite condition partition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionTableCoverageFinding {
    pub code: String,
    pub rule_ids: Vec<String>,
    pub regions: Vec<Vec<DecisionTableCoverageAxis>>,
    pub region_count: usize,
}

/// One input's stable index in the analyzer's value-free partition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionTableCoverageAxis {
    pub input: String,
    pub partition: usize,
}

/// Failure to parse or bound an asset supplied for offline analysis.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum DecisionTableCoverageError {
    #[error("decision table asset is invalid")]
    AssetInvalid,
    #[error("decision table asset exceeds a configured limit")]
    LimitExceeded,
}
