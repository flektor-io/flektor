use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulationConfig {
    pub force_failure: bool,

    #[serde(default)]
    pub failure_message: Option<String>,

    #[serde(default)]
    pub latency_ms: Option<u64>,
}
