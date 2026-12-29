use flektor_core::application::semantic::{
    AuthoringWorkflow, ExplainLevel as CoreExplainLevel, ExplainService, OperationCatalog,
    ResourceLimits,
};
use serde::{Deserialize, Serialize};

use crate::authoring::Diagnostic;

/// Version of the serialized explain response schema.
pub const EXPLAIN_SCHEMA_VERSION: u64 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Structural or semantic analysis of an authoring workflow.
pub struct Explain {
    /// Schema version of this explain response.
    pub schema_version: u64,
    /// Whether the workflow passed the requested analysis level.
    pub valid: bool,
    /// Deepest analysis level used for the result.
    pub level: ExplainLevel,
    /// Stable digest of the analyzed workflow structure.
    pub digest: String,
    /// Diagnostics produced by validation and analysis.
    pub diagnostics: Vec<Diagnostic>,
    /// Nodes found in the workflow and their operation dependencies.
    pub nodes: Vec<ExplainNode>,
    /// Entry node identifiers for the workflow.
    pub entry: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Validation depth used when explaining an authoring workflow.
pub enum ExplainLevel {
    /// Checks document shape, identifiers, and structural invariants.
    Structural,
    /// Includes semantic checks that depend on the operation catalog.
    Semantic,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Compact description of an operation node in an explain result.
pub struct ExplainNode {
    /// Stable identifier of the node in the workflow document.
    pub id: String,
    /// Operation name declared by the node.
    pub operation: String,
    /// Side-effect classification assigned to the operation.
    pub effect_class: String,
    /// Node identifiers whose results this node depends on.
    pub depends_on: Vec<String>,
}

/// Validates and analyzes an authoring workflow for consumer inspection.
pub fn explain(document: &AuthoringWorkflow, catalog: Option<&OperationCatalog>) -> Explain {
    let explained = ExplainService::explain(document, catalog, ResourceLimits::default());
    Explain {
        schema_version: EXPLAIN_SCHEMA_VERSION,
        valid: explained.valid,
        level: match explained.level {
            CoreExplainLevel::Structural => ExplainLevel::Structural,
            CoreExplainLevel::Semantic => ExplainLevel::Semantic,
        },
        digest: explained.digest,
        diagnostics: explained
            .diagnostics
            .into_iter()
            .map(Diagnostic::from)
            .collect(),
        nodes: explained
            .nodes
            .into_iter()
            .map(|node| ExplainNode {
                id: node.id,
                operation: node.operation,
                effect_class: node.effect_class,
                depends_on: node.depends_on,
            })
            .collect(),
        entry: explained.entry,
    }
}
