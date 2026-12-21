use crate::domain::error::CoreError;
use crate::domain::workflow::WorkflowStatus;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::future::Future;
use std::mem::take as MemTake;

pub const SUITE_API_VERSION: &str = "workflow.dylan/simulation-suite/v1";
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

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimulationCaseResultV2 {
    pub name: String,
    pub passed: bool,
    pub result: Option<Value>,
    pub error: Option<SimulationErrorV2>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimulationErrorV2 {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SimulationSuiteResultV2 {
    pub api_version: String,
    pub passed: bool,
    pub cases: Vec<SimulationCaseResultV2>,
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

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuiteResult {
    pub api_version: String,
    pub passed: bool,
    pub cases: Vec<CaseResult>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CaseResult {
    pub name: String,
    pub passed: bool,
    pub result: Option<Value>,
    pub error: Option<String>,
}

pub fn matches_expected(result: &Value, expected: &Value) -> bool {
    let status_matches = expected
        .get("status")
        .and_then(Value::as_str)
        .is_none_or(|value| result.get("status").and_then(Value::as_str) == Some(value));
    let output_matches = expected
        .get("output")
        .is_none_or(|value| result.get("output") == Some(value));
    let contains_matches = expected
        .get("error_contains")
        .and_then(Value::as_str)
        .is_none_or(|value| result.to_string().contains(value));
    status_matches && output_matches && contains_matches
}

pub fn failed_case(
    name: impl Into<String>,
    error: impl Into<String>,
    expected: &Value,
) -> CaseResult {
    let error = error.into();
    CaseResult {
        name: name.into(),
        passed: expected.get("status").and_then(Value::as_str)
            == Some(WorkflowStatus::Failed.as_str())
            || expected
                .get("error_contains")
                .and_then(Value::as_str)
                .is_some_and(|value| error.contains(value)),
        result: None,
        error: Some(error),
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Published simulation API signature is deferred to CQ-1 WP5"
)]
pub fn suite_json(api_version: Option<&Value>, cases: Vec<CaseResult>) -> Value {
    json!({
        "apiVersion": api_version.cloned().unwrap_or_else(|| json!(SUITE_API_VERSION)),
        "passed": cases.iter().all(|case| case.passed),
        "cases": cases,
    })
}

pub async fn run_suite<F, Fut>(suite: &Value, mut run: F) -> Result<Value, String>
where
    F: FnMut(Value, Value, Value) -> Fut,
    Fut: Future<Output = Result<Value, String>>,
{
    let api_version = suite
        .get("apiVersion")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(SUITE_API_VERSION);
    if api_version == SIMULATION_SUITE_API_VERSION {
        let typed: SimulationSuiteV2 = SimulationSuiteV2::deserialize(suite).map_err(|_error| {
            format!("invalid simulation suite v2: {error}", error = "<redacted>")
        })?;
        typed.validate().map_err(|error| error.to_string())?;
    } else if api_version != SUITE_API_VERSION {
        return Err(format!(
            "unsupported simulation suite apiVersion \"{api_version}\""
        ));
    }
    let cases = suite
        .get("cases")
        .and_then(Value::as_array)
        .ok_or_else(|| "simulation suite cases are required".to_string())?;
    if cases.is_empty() {
        return Err("simulation suite must include at least one case".into());
    }
    let mut results = Vec::with_capacity(cases.len());
    for (index, case) in cases.iter().enumerate() {
        let name = case
            .get("name")
            .and_then(Value::as_str)
            .map_or_else(|| format!("case-{index}"), ToOwned::to_owned);
        let definition = case
            .get("definition")
            .cloned()
            .ok_or_else(|| format!("simulation case {name} definition is required"))?;
        let event = case.get("event").cloned().unwrap_or_else(|| json!({}));
        let context = case.get("context").cloned().unwrap_or_else(|| json!({}));
        let expected = case.get("expect").cloned().unwrap_or_else(|| json!({}));
        match run(definition, event, context).await {
            Ok(result) => results.push(CaseResult {
                name,
                passed: matches_expected(&result, &expected),
                result: Some(normalize_simulation_value(result)),
                error: None,
            }),
            Err(error) => results.push(failed_case(name, error, &expected)),
        }
    }
    Ok(suite_json(
        Some(&Value::String(api_version.to_owned())),
        results,
    ))
}

fn normalize_simulation_value(mut value: Value) -> Value {
    const EPHEMERAL: &[&str] = &["executionId", "runId", "createdAt", "recordedAt"];
    match &mut value {
        Value::Object(object) => {
            for key in EPHEMERAL {
                object.remove(*key);
            }
            for child in object.values_mut() {
                let normalized = normalize_simulation_value(MemTake(child));
                *child = normalized;
            }
        }
        Value::Array(items) => {
            for item in items {
                *item = normalize_simulation_value(MemTake(item));
            }
        }
        _ => {}
    }
    value
}

#[cfg(test)]
mod tests {
    use crate::simulation::{
        AssetPin, BTreeMap, CoreError, SIMULATION_SUITE_API_VERSION, SUITE_API_VERSION,
        SimulationCaseV2, SimulationSuiteV2, WorkflowPin, failed_case, json, matches_expected,
        run_suite, suite_json,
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

    #[test]
    fn simulation_expectations_match_status_output_and_error_fragments() {
        // Arrange
        let result = json!({"status": "completed", "output": {"ok": true}});

        // Act
        let exact = matches_expected(
            &result,
            &json!({"status": "completed", "output": {"ok": true}}),
        );
        let wrong = matches_expected(&result, &json!({"status": "failed"}));
        let failed = failed_case("case", "invalid input", &json!({"error_contains": "input"}));
        let suite = suite_json(None, vec![failed.clone()]);

        // Assert
        assert!(exact);
        assert!(!wrong);
        assert!(failed.passed);
        assert_eq!(suite["passed"], true);
        assert_eq!(suite["cases"][0]["name"], "case");
    }

    #[tokio::test]
    async fn simulation_suite_runs_cases_and_normalizes_ephemeral_fields() {
        // Arrange
        let input = json!({
            "apiVersion": SUITE_API_VERSION,
            "cases": [{
                "name": "happy",
                "definition": {"id": "definition"},
                "expect": {"status": "completed"}
            }]
        });

        // Act
        let output = run_suite(&input, |definition, event, context| async move {
            Ok(json!({
                "status": "completed",
                "output": {"definition": definition, "event": event, "context": context},
                "executionId": "ephemeral"
            }))
        })
        .await
        .unwrap();

        // Assert
        assert_eq!(output["passed"], true);
        assert!(output["cases"][0]["result"].get("executionId").is_none());
        assert_eq!(output["cases"][0]["name"], "happy");
    }
}
