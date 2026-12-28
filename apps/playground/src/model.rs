use std::error::Error;
use std::fmt;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScenarioLevel {
    Quickstart = 1,
    Expressions = 2,
    ControlFlow = 3,
    DurableCode = 4,
    Policies = 5,
    Plugins = 6,
    Connectors = 7,
    Infrastructure = 8,
    Protocols = 9,
    Orchestration = 10,
    DurableRuntime = 11,
    DocumentsSdk = 12,
    PoliciesSecurity = 13,
    HostProtocols = 14,
    PluginsConnectors = 15,
    DataPlane = 16,
    Showcase = 17,
    Kernel = 18,
}

impl ScenarioLevel {
    pub const fn number(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScenarioStatus {
    #[default]
    Succeeded,
    Failed,
    Suspended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverageKind {
    Execution,
    Contract,
    Diagnostic,
    External,
}

impl fmt::Display for CoverageKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Execution => "execution",
            Self::Contract => "contract",
            Self::Diagnostic => "diagnostic",
            Self::External => "external",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case", tag = "status", content = "code")]
pub enum ExpectedOutcome {
    Succeeded,
    Failed(&'static str),
}

impl ExpectedOutcome {
    pub const fn status(self) -> ScenarioStatus {
        match self {
            Self::Succeeded => ScenarioStatus::Succeeded,
            Self::Failed(_) => ScenarioStatus::Failed,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CaseExecution {
    pub status: ScenarioStatus,
    pub output: Value,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub steps: Vec<ScenarioStep>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_before: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_after: Option<Value>,
    #[serde(default)]
    pub effects: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default)]
    pub events: Vec<Value>,
    #[serde(default)]
    pub snapshots: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_result: Option<Value>,
    #[serde(default)]
    pub errors: Vec<ScenarioErrorDetail>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Debug)]
pub struct ScenarioError(pub String);

impl ScenarioError {
    /// Adds the failed action to an error so that the report explains what went wrong.
    pub fn with_context(context: &str, error: impl fmt::Display) -> Self {
        Self([context, ": ", &error.to_string()].concat())
    }
}

impl fmt::Display for ScenarioError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for ScenarioError {}

pub type ScenarioFuture = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;
pub type ScenarioRunner = fn() -> ScenarioFuture;

#[derive(Clone, Debug)]
pub struct ScenarioCase {
    pub id: &'static str,
    pub expected: ExpectedOutcome,
    pub run: ScenarioRunner,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TutorialStep {
    pub id: String,
    pub title: String,
    pub instruction: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioTutorial {
    pub goal: String,
    pub input: Value,
    pub language: String,
    pub source: String,
    pub source_anchor: String,
    pub dependencies: Vec<String>,
    pub expected_steps: Vec<TutorialStep>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioErrorDetail {
    pub code: String,
    pub phase: String,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioStep {
    pub id: String,
    pub title: String,
    pub action: String,
    pub status: ScenarioStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_before: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_after: Option<Value>,
    #[serde(default)]
    pub effects: Vec<Value>,
    #[serde(default)]
    pub events: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ScenarioErrorDetail>,
}

#[derive(Clone, Debug)]
pub struct PlaygroundScenario {
    pub id: &'static str,
    pub level: ScenarioLevel,
    pub title: &'static str,
    pub description: &'static str,
    pub features: &'static [&'static str],
    pub replaced_infrastructure: &'static [&'static str],
    pub coverage_tags: &'static [&'static str],
    pub coverage_kind: CoverageKind,
    pub coverage_evidence: &'static str,
    pub cases: Vec<ScenarioCase>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CaseResult {
    pub id: String,
    pub expected: ExpectedOutcome,
    pub tutorial: ScenarioTutorial,
    pub actual: CaseExecution,
    pub passed: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioResult {
    pub schema_version: u64,
    pub id: String,
    pub level: ScenarioLevel,
    pub title: String,
    pub description: String,
    pub features: Vec<String>,
    pub coverage_tags: Vec<String>,
    pub coverage_kind: CoverageKind,
    pub coverage_evidence: String,
    pub passed: bool,
    pub cases: Vec<CaseResult>,
}

impl fmt::Display for ScenarioLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "L{}", self.number())
    }
}

pub fn success(output: Value) -> CaseExecution {
    CaseExecution {
        status: ScenarioStatus::Succeeded,
        output,
        ..CaseExecution::default()
    }
}

pub fn failure(code: &'static str, message: impl Into<String>) -> CaseExecution {
    CaseExecution {
        status: ScenarioStatus::Failed,
        output: Value::Null,
        error_code: Some(code.into()),
        events: vec![json!({"code": code, "message": message.into()})],
        ..CaseExecution::default()
    }
}
