use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLimits {
    pub max_document_bytes: usize,
    pub max_json_depth: usize,
    pub max_nodes: usize,
    pub max_edges: usize,
    pub max_fan_out: usize,
    pub max_diagnostics: usize,
    pub max_journal_facts: usize,
    pub max_journal_bytes: usize,
    pub max_effects: usize,
    pub max_effect_bytes: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_document_bytes: 1024 * 1024,
            max_json_depth: 64,
            max_nodes: 10_000,
            max_edges: 100_000,
            max_fan_out: 1_000,
            max_diagnostics: 100,
            max_journal_facts: 100_000,
            max_journal_bytes: 16 * 1024 * 1024,
            max_effects: 10_000,
            max_effect_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LimitViolation {
    pub code: String,
    pub measured: usize,
    pub maximum: usize,
}

impl LimitViolation {
    pub fn new(code: impl Into<String>, measured: usize, maximum: usize) -> Self {
        Self {
            code: code.into(),
            measured,
            maximum,
        }
    }
}
