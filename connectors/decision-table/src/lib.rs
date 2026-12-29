//! Deterministic evaluation of versioned decision-table assets.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

use flektor_plugin_sdk::{OperatorRegistration, StaticConnectorPackage};
use serde_json::Value;

use crate::decision_table::evaluation::{DecisionError, DecisionTableAsset};

extern crate self as decision_table;

pub mod config;
pub mod contract;
pub mod definition;
mod evaluation;
mod provider;

pub use config::DecisionTableConfig;
pub use contract::DecisionTableResult;
pub use contract::{
    DecisionTableCoverageAxis, DecisionTableCoverageError, DecisionTableCoverageFinding,
    DecisionTableCoverageReport,
};
pub use definition::{
    DECISION_TABLE_COVERAGE_CHECK_BUDGET, DECISION_TABLE_COVERAGE_REGION_BUDGET,
    DECISION_TABLE_MAX_ASSET_BYTES, DECISION_TABLE_MAX_MATCHED_RULES, DECISION_TABLE_MAX_OUTPUTS,
    DECISION_TABLE_MAX_RULES, DECISION_TABLE_MAX_VALUE_BYTES, DECISION_TABLE_MAX_VALUES,
    DecisionTableConnector, KIND, OWNER,
};
pub use provider::{package, registration};

/// Analyzes rule gaps and overlaps before a decision-table asset is registered.
pub fn analyze_decision_table_coverage(
    payload: &Value,
) -> Result<DecisionTableCoverageReport, DecisionTableCoverageError> {
    let asset = DecisionTableAsset::parse(payload.clone()).map_err(|error| match error {
        DecisionError::LimitExceeded => DecisionTableCoverageError::LimitExceeded,
        _ => DecisionTableCoverageError::AssetInvalid,
    })?;
    Ok(asset.coverage_report())
}

impl DecisionTableConnector {
    pub fn registration() -> OperatorRegistration {
        registration()
    }

    pub fn package() -> StaticConnectorPackage {
        package()
    }
}
