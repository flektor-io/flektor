use serde::{Deserialize, Serialize};

pub const DEFAULT_BUDGET_RESERVE_MS: u32 = 10;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionBudgetConfig {
    #[serde(default)]
    pub default_budget_ms: Option<u32>,
    #[serde(default = "default_budget_reserve_ms")]
    pub reserve_ms: u32,
}

impl Default for DecisionBudgetConfig {
    fn default() -> Self {
        Self {
            default_budget_ms: None,
            reserve_ms: DEFAULT_BUDGET_RESERVE_MS,
        }
    }
}

fn default_budget_reserve_ms() -> u32 {
    DEFAULT_BUDGET_RESERVE_MS
}
