use crate::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const SIMULATION_SUITE_API_VERSION: &str = "workflow.dylan/simulation-suite/v2";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowPin {
    pub id: String,
    pub version: u64,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssetPin {
    pub id: String,
    pub version: u64,
    pub digest: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SimulationCaseV2 {
    pub name: String,
    pub workflow: WorkflowPin,
    #[serde(default)]
    pub definition: Value,
    #[serde(default)]
    pub assets: BTreeMap<String, AssetPin>,
    #[serde(default)]
    pub event: Value,
    #[serde(default)]
    pub context: Value,
    #[serde(default)]
    pub expect: Value,
    #[serde(default)]
    pub expect_trace: Value,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SimulationSuiteV2 {
    pub api_version: String,
    pub cases: Vec<SimulationCaseV2>,
    #[serde(default)]
    pub seed: String,
    #[serde(default)]
    pub fault_plan: Value,
    #[serde(default)]
    pub record_replay: bool,
    #[serde(default)]
    pub mocks: Value,
}

impl SimulationSuiteV2 {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.api_version != SIMULATION_SUITE_API_VERSION {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "unsupported simulation suite apiVersion {:?}",
                    self.api_version
                ),
            });
        }
        if self.cases.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "simulation suite must include at least one case".into(),
            });
        }
        for case in &self.cases {
            if case.name.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "simulation case name is required".into(),
                });
            }
            validate_digest(&case.workflow.digest, "workflow")?;
            if case.workflow.id.trim().is_empty() || case.workflow.version == 0 {
                return Err(CoreError::InvalidCommand {
                    reason: "simulation workflow id and version are required".into(),
                });
            }
            for (asset_id, asset) in &case.assets {
                if asset_id.trim().is_empty() || asset.id != *asset_id || asset.version == 0 {
                    return Err(CoreError::InvalidCommand {
                        reason: "simulation asset pins require id and version".into(),
                    });
                }
                validate_digest(&asset.digest, "asset")?;
            }
            for capability in &case.capabilities {
                if !capability.starts_with("mock:") {
                    return Err(CoreError::CapabilityIncompatible {
                        capability: capability.clone(),
                        reason: "simulation requires an explicit mock adapter".into(),
                    });
                }
            }
        }
        Ok(())
    }

    pub fn normalized_json(&self) -> Result<Value, CoreError> {
        self.validate()?;
        serde_json::to_value(self).map_err(|_error| CoreError::InvalidCommand {
            reason: format!("encode simulation suite: {error}", error = "<redacted>"),
        })
    }

    pub fn cannot_start_productive_execution(&self) -> Result<(), CoreError> {
        Err(CoreError::CapabilityIncompatible {
            capability: "simulation".into(),
            reason: "a simulation result cannot be promoted to a productive execution".into(),
        })
    }
}

fn validate_digest(value: &str, label: &str) -> Result<(), CoreError> {
    if !value.starts_with("sha256:")
        || value.len() != "sha256:".len() + 64
        || value["sha256:".len()..]
            .bytes()
            .any(|byte| !byte.is_ascii_hexdigit() || byte.is_ascii_uppercase())
    {
        return Err(CoreError::InvalidCommand {
            reason: format!("{label} digest must be sha256:<64 lowercase hex chars>"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::simulation::{
        AssetPin, BTreeMap, CoreError, SIMULATION_SUITE_API_VERSION, SimulationCaseV2,
        SimulationSuiteV2, WorkflowPin,
    };

    fn suite() -> SimulationSuiteV2 {
        SimulationSuiteV2 {
            api_version: SIMULATION_SUITE_API_VERSION.into(),
            cases: vec![SimulationCaseV2 {
                name: "case".into(),
                workflow: WorkflowPin {
                    id: "wf".into(),
                    version: 7,
                    digest: format!("sha256:{}", "a".repeat(64)),
                },
                assets: BTreeMap::from([(
                    "rules".into(),
                    AssetPin {
                        id: "rules".into(),
                        version: 2,
                        digest: format!("sha256:{}", "b".repeat(64)),
                    },
                )]),
                event: json!({"score": 720}),
                ..SimulationCaseV2::default()
            }],
            seed: "seed".into(),
            record_replay: true,
            ..SimulationSuiteV2::default()
        }
    }

    #[test]
    fn v2_requires_workflow_and_asset_digests() {
        let mut suite = suite();
        suite.cases[0].assets.get_mut("rules").unwrap().digest = "latest".into();
        assert!(suite.validate().is_err());
    }

    #[test]
    fn v2_normalization_is_stable_and_cannot_be_promoted() {
        let suite = suite();
        assert_eq!(
            suite.normalized_json().unwrap(),
            suite.normalized_json().unwrap()
        );
        assert!(matches!(
            suite.cannot_start_productive_execution(),
            Err(CoreError::CapabilityIncompatible { .. })
        ));
    }
}
