mod level_01_quickstart;
mod level_02_expressions;
mod level_03_control_flow;
mod level_04_durable_code;
mod level_05_policies;
mod level_06_plugins;
mod level_07_connectors;
mod level_08_infra_sec;
mod level_09_protocols;
mod level_10_orchestration;
mod level_11_durable_runtime;
mod level_12_documents_sdk;
mod level_13_policies_security;
mod level_14_host_protocols;
mod level_15_plugins_connectors;
mod level_16_data_plane;
mod level_17_showcase;
mod level_18_kernel;
mod native_authoring;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef};
use flektor_contracts::domain::runtime::{SecretMode, SecretScope, SecretString};
use flektor_core::expressions::{Env, Environment};
use flektor_sdk::Workflow;
use flektor_sdk::testing::{TestExecutionResult, TestSession, TestWorkflowRegistration};
use serde_json::{Map, Value, json};

use crate::model::{
    CaseExecution, CaseResult, CoverageKind, ExpectedOutcome, PlaygroundScenario, ScenarioCase,
    ScenarioError, ScenarioLevel, ScenarioResult, ScenarioRunner, failure, success,
};
use crate::tutorials;

#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FeatureDefinition {
    pub id: &'static str,
    pub title: &'static str,
    pub kind: CoverageKind,
    pub description: &'static str,
    pub evidence: &'static str,
}

const FEATURE_CATALOG: &[FeatureDefinition] = &[
    FeatureDefinition {
        id: "authoring",
        title: "Workflow authoring",
        kind: CoverageKind::Execution,
        description: "Create, validate, normalize, diff, and export workflow documents.",
        evidence: "Authoring scenarios and versioned contract fixtures.",
    },
    FeatureDefinition {
        id: "expressions",
        title: "Expressions and operators",
        kind: CoverageKind::Execution,
        description: "Evaluate deterministic expressions, references, collections, and operators.",
        evidence: "Deterministic expression scenarios with success and typed failure cases.",
    },
    FeatureDefinition {
        id: "durable-code",
        title: "Durable code",
        kind: CoverageKind::Execution,
        description: "Compose replayable code with durable effects, state, promises, and output.",
        evidence: "Rust SDK shared-core scenarios and replay assertions.",
    },
    FeatureDefinition {
        id: "control-flow",
        title: "Control flow",
        kind: CoverageKind::Execution,
        description: "Use branching, loops, waits, cancellation, termination, and lifecycle controls.",
        evidence: "Control-flow and orchestration scenarios.",
    },
    FeatureDefinition {
        id: "events",
        title: "Events and signals",
        kind: CoverageKind::Execution,
        description: "Suspend on durable events or signals and resume deterministically.",
        evidence: "Event ingress, signal, promise, and resumption scenarios.",
    },
    FeatureDefinition {
        id: "child-workflows",
        title: "Child workflows",
        kind: CoverageKind::Execution,
        description: "Call child workflows and schedule terminal follow-up work.",
        evidence: "Workflow-call and terminal-defer showcase stages.",
    },
    FeatureDefinition {
        id: "policies",
        title: "Runtime policies",
        kind: CoverageKind::Execution,
        description: "Apply retries, deadlines, cache, circuit breakers, limits, and compensation.",
        evidence: "Policy, runtime enforcement, and showcase scenarios.",
    },
    FeatureDefinition {
        id: "plugins",
        title: "Plugins",
        kind: CoverageKind::Execution,
        description: "Describe, register, invoke, package, and verify operators.",
        evidence: "Plugin manifest, invocation, package, and connector scenarios.",
    },
    FeatureDefinition {
        id: "connectors",
        title: "Connectors",
        kind: CoverageKind::Execution,
        description: "Use capability-backed HTTP, SQL, cache, validation, table, data, and WASM connectors.",
        evidence: "Connector matrix scenarios using deterministic capability mocks.",
    },
    FeatureDefinition {
        id: "host",
        title: "Engine host",
        kind: CoverageKind::Execution,
        description: "Start, serve, quiesce, diagnose, and shut down a durable host.",
        evidence: "Host lifecycle, readiness, persistence, and admission scenarios.",
    },
    FeatureDefinition {
        id: "protocols",
        title: "Protocols and workers",
        kind: CoverageKind::Contract,
        description: "Negotiate capabilities and exchange bounded worker activations.",
        evidence: "In-memory protocol, authentication, framing, and flow-control scenarios.",
    },
    FeatureDefinition {
        id: "sdk",
        title: "Rust SDK",
        kind: CoverageKind::Execution,
        description: "Author workflows and execute durable code through the supported Rust entry point.",
        evidence: "Public SDK testkit and shared-core scenarios.",
    },
    FeatureDefinition {
        id: "kernel",
        title: "Host-free workflow kernel",
        kind: CoverageKind::Execution,
        description: "Interpret the versioned kernel profile while the application performs external operations.",
        evidence: "Kernel playground scenarios and shared Rust/Wasm conformance fixtures.",
    },
    FeatureDefinition {
        id: "security",
        title: "Security boundaries",
        kind: CoverageKind::Diagnostic,
        description: "Apply redaction, secrets, authorization, placement, and environment policies.",
        evidence: "Security, policy, connector, and host diagnostic scenarios.",
    },
    FeatureDefinition {
        id: "observability",
        title: "Observability",
        kind: CoverageKind::Diagnostic,
        description: "Capture structured logs, events, metrics, traces, and decision records.",
        evidence: "Deterministic observability sink scenarios.",
    },
    FeatureDefinition {
        id: "schedules",
        title: "Schedules",
        kind: CoverageKind::Execution,
        description: "Evaluate cron and calendar occurrences, overlap, backfill, and DST rules.",
        evidence: "Schedule and logical-clock scenarios.",
    },
    FeatureDefinition {
        id: "schemas",
        title: "Schemas and migrations",
        kind: CoverageKind::Contract,
        description: "Validate input schemas and preview durable schema or graph migrations.",
        evidence: "Semantic validation, migration, and contract fixtures.",
    },
    FeatureDefinition {
        id: "snapshots",
        title: "Persistence and snapshots",
        kind: CoverageKind::Contract,
        description: "Persist, replay, inspect, back up, and recover durable execution state.",
        evidence: "Runtime persistence and snapshot repository scenarios.",
    },
    FeatureDefinition {
        id: "ingress",
        title: "Durable ingress",
        kind: CoverageKind::Execution,
        description: "Publish events durably, deliver waiting executions, and deduplicate ingress.",
        evidence: "Event ingress and data-plane recovery scenarios.",
    },
    FeatureDefinition {
        id: "typed-errors",
        title: "Typed errors",
        kind: CoverageKind::Contract,
        description: "Preserve stable error codes, attribution, and root causes across boundaries.",
        evidence: "Expected failure cases and protocol error projections.",
    },
    FeatureDefinition {
        id: "data-plane",
        title: "Data plane",
        kind: CoverageKind::Execution,
        description: "Coordinate leases, checkpoints, CDC recovery, batches, quality, and ledgers.",
        evidence: "Deterministic CDC and ETL scenarios.",
    },
    FeatureDefinition {
        id: "conformance",
        title: "Cross-language conformance",
        kind: CoverageKind::Contract,
        description: "Validate shared fixtures and stable scenario results across language lanes.",
        evidence: "Conformance manifest, fixture lanes, and Playground scenario lane.",
    },
    FeatureDefinition {
        id: "operations",
        title: "Operations and diagnostics",
        kind: CoverageKind::External,
        description: "Run offline diagnostics and operate durable stores through host-injected ports.",
        evidence: "flektorctl and specialized host/CLI validation lanes; not a workflow feature.",
    },
    FeatureDefinition {
        id: "plugin-security",
        title: "Plugin process security",
        kind: CoverageKind::Diagnostic,
        description: "Enforce package verification, sidecar lifecycle, cancellation, and resource boundaries.",
        evidence: "Plugin-host tests and deterministic package diagnostics.",
    },
    FeatureDefinition {
        id: "ffi",
        title: "C ABI and bindings",
        kind: CoverageKind::External,
        description: "Expose the shared runtime through C and WebAssembly ownership-safe boundaries.",
        evidence: "C ABI and Wasm specialized lanes; not executable as Rust Playground scenarios.",
    },
    FeatureDefinition {
        id: "typescript-sdk",
        title: "TypeScript SDK",
        kind: CoverageKind::External,
        description: "Consume generated contracts and the remote worker/client boundary from TypeScript.",
        evidence: "TypeScript fixture, quality, and Wasm lanes; not a Rust Playground surface.",
    },
    FeatureDefinition {
        id: "build-and-ci",
        title: "Build and CI policy",
        kind: CoverageKind::External,
        description: "Enforce API, MSRV, dependency, performance, and reproducible artifact policy.",
        evidence: "Repository check scripts and CI jobs; not a runtime workflow feature.",
    },
];

pub fn feature_catalog() -> &'static [FeatureDefinition] {
    FEATURE_CATALOG
}

pub(crate) fn case(
    id: &'static str,
    expected: ExpectedOutcome,
    run: ScenarioRunner,
) -> ScenarioCase {
    ScenarioCase { id, expected, run }
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
pub(crate) fn env() -> Environment {
    Environment {
        event: json!({"body": {"id": 7}, "items": [1, 2, 3]}),
        context: json!({"tenant": "acme", "region": "ar"}),
        node_output: HashMap::from([("load".into(), json!({"rows": [{"id": 7}]}))]),
        node_error: HashMap::from([("load".into(), json!({"message": "boom"}))]),
        node_status: HashMap::from([("load".into(), "succeeded".into())]),
        cache_generation: 4,
        variables: Map::from_iter([("counter".into(), json!(2))]),
        config: Map::from_iter([("url".into(), json!("https://example.invalid"))]),
        consts: Map::new(),
        item: None,
        item_bindings: Map::new(),
        strict_null_comparisons: false,
        function_declarations: Vec::new(),
        execution: ExecutionContext {
            execution: ExecutionRef::new("exec-1", "run-0").expect("fixed execution"),
            invocation_id: "inv-1".into(),
            workflow_id: "playground".into(),
            version: "1.0.0".into(),
            namespace: "demo".into(),
            environment: "test".into(),
            now: Some(
                chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
                    .expect("fixed timestamp")
                    .with_timezone(&chrono::Utc),
            ),
            attempt: 1,
            random_seed: Some(42),
            ..ExecutionContext::default()
        },
    }
}

pub(crate) fn exposed_env<'a>(environment: &'a Environment) -> Env<'a> {
    let scope = SecretScope::new(HashMap::from([(
        "DB_PASS".into(),
        SecretString::new("secret-value"),
    )]));
    // Leak only this tiny test fixture: the environment has to keep a borrowed
    // SecretScope in the domain's `Env` contract while the future is running.
    let scope = Box::leak(Box::new(scope));
    Env {
        secrets: SecretMode::Expose(scope),
        ..environment.as_env()
    }
}

/// Workflow documents in a test session.
pub(crate) trait DocumentSession {
    /// Registers a workflow document.
    async fn register_document(
        &self,
        document: &Value,
    ) -> Result<TestWorkflowRegistration, ScenarioError>;

    /// Registers a workflow document and runs it to its end.
    async fn run_document(
        &self,
        document: &Value,
        event: Value,
    ) -> Result<TestExecutionResult, ScenarioError>;
}

impl DocumentSession for TestSession {
    async fn register_document(
        &self,
        document: &Value,
    ) -> Result<TestWorkflowRegistration, ScenarioError> {
        let workflow = Workflow::from_json(&document.to_string()).map_err(|report| {
            ScenarioError::with_context("workflow", format_args!("{:?}", report.diagnostics))
        })?;
        self.register(workflow)
            .await
            .map_err(|error| ScenarioError::with_context("registration", error))
    }

    async fn run_document(
        &self,
        document: &Value,
        event: Value,
    ) -> Result<TestExecutionResult, ScenarioError> {
        let registration = self.register_document(document).await?;
        let event = event.as_object().cloned().unwrap_or_default();
        let execution = self
            .start(&registration, event)
            .await
            .map_err(|error| ScenarioError::with_context("start", error))?;
        self.run_until_idle()
            .await
            .map_err(|error| ScenarioError::with_context("run", error))?;
        while self.clock().pending_timers() > 0 {
            self.clock()
                .advance_to_next_timer()
                .await
                .map_err(|error| ScenarioError::with_context("clock", error))?;
        }
        execution
            .result()
            .await
            .map_err(|error| ScenarioError::with_context("result", error))
    }
}

pub(crate) async fn run_case(
    scenario: &PlaygroundScenario,
) -> Result<ScenarioResult, ScenarioError> {
    let mut cases = Vec::with_capacity(scenario.cases.len());
    for definition in &scenario.cases {
        let tutorial = tutorials::tutorial_for(scenario, definition);
        let actual = (definition.run)()
            .await
            .map_err(|error| ScenarioError::with_context(definition.id, error))?;
        let actual = tutorials::decorate_execution(scenario, definition, actual);
        let passed = matches_expected(definition.expected, &actual);
        cases.push(CaseResult {
            id: definition.id.to_string(),
            expected: definition.expected,
            tutorial,
            actual,
            passed,
        });
    }
    Ok(ScenarioResult {
        schema_version: 1,
        id: scenario.id.to_string(),
        level: scenario.level,
        title: scenario.title.to_string(),
        description: scenario.description.to_string(),
        features: scenario
            .features
            .iter()
            .map(|feature| (*feature).to_string())
            .collect(),
        coverage_tags: scenario
            .coverage_tags
            .iter()
            .map(|tag| (*tag).to_string())
            .collect(),
        coverage_kind: scenario.coverage_kind,
        coverage_evidence: scenario.coverage_evidence.to_string(),
        passed: cases.iter().all(|case| case.passed),
        cases,
    })
}

fn matches_expected(expected: ExpectedOutcome, actual: &CaseExecution) -> bool {
    if actual.status != expected.status() {
        return false;
    }
    match expected {
        ExpectedOutcome::Failed(code) => actual.error_code.as_deref() == Some(code),
        ExpectedOutcome::Succeeded => true,
    }
}

pub fn catalog() -> Vec<PlaygroundScenario> {
    let mut scenarios = Vec::new();
    scenarios.extend(level_01_quickstart::scenarios());
    scenarios.extend(level_02_expressions::scenarios());
    scenarios.extend(level_03_control_flow::scenarios());
    scenarios.extend(level_04_durable_code::scenarios());
    scenarios.extend(level_05_policies::scenarios());
    scenarios.extend(level_06_plugins::scenarios());
    scenarios.extend(level_07_connectors::scenarios());
    scenarios.extend(level_08_infra_sec::scenarios());
    scenarios.extend(level_09_protocols::scenarios());
    scenarios.extend(level_10_orchestration::scenarios());
    scenarios.extend(level_11_durable_runtime::scenarios());
    scenarios.extend(level_12_documents_sdk::scenarios());
    scenarios.extend(level_13_policies_security::scenarios());
    scenarios.extend(level_14_host_protocols::scenarios());
    scenarios.extend(level_15_plugins_connectors::scenarios());
    scenarios.extend(level_16_data_plane::scenarios());
    scenarios.extend(level_17_showcase::scenarios());
    scenarios.extend(level_18_kernel::scenarios());
    scenarios
}

pub fn validate_catalog(scenarios: &[PlaygroundScenario]) -> Result<(), String> {
    let mut ids = BTreeMap::new();
    let mut case_keys = BTreeMap::new();
    let mut tags = BTreeMap::new();
    for scenario in scenarios {
        if ids.insert(scenario.id, ()).is_some() {
            return Err(format!("duplicate scenario id: {}", scenario.id));
        }
        if scenario.cases.is_empty() {
            return Err(format!("scenario has no cases: {}", scenario.id));
        }
        if scenario.coverage_tags.is_empty() {
            return Err(format!("scenario has no coverage tags: {}", scenario.id));
        }
        for tag in scenario.coverage_tags {
            tags.insert(*tag, ());
        }
        let mut case_ids = BTreeMap::new();
        for case in &scenario.cases {
            if case.id.is_empty() {
                return Err(format!("scenario {} has an unnamed case", scenario.id));
            }
            if case_ids.insert(case.id, ()).is_some() {
                return Err(format!(
                    "scenario {} has duplicate case id: {}",
                    scenario.id, case.id
                ));
            }
            let key = format!("{}/{}", scenario.id, case.id);
            if case_keys.insert(key.clone(), ()).is_some() {
                return Err(["duplicate case key: ", key.as_str()].concat());
            }
        }
    }
    if scenarios.len() != 83 {
        return Err(format!("expected 83 scenarios, found {}", scenarios.len()));
    }
    let known_features = FEATURE_CATALOG
        .iter()
        .map(|feature| (feature.id, ()))
        .collect::<BTreeMap<_, _>>();
    let mut covered_features = BTreeMap::new();
    for scenario in scenarios {
        if scenario.features.is_empty() {
            return Err(format!("scenario has no features: {}", scenario.id));
        }
        for feature in scenario.features {
            if !known_features.contains_key(feature) {
                return Err(format!(
                    "scenario {} references unknown feature: {feature}",
                    scenario.id
                ));
            }
            covered_features.insert(*feature, ());
        }
    }
    for feature in FEATURE_CATALOG {
        if feature.kind != CoverageKind::External && !covered_features.contains_key(feature.id) {
            return Err(format!("missing feature coverage: {}", feature.id));
        }
        if feature.evidence.is_empty() {
            return Err(format!(
                "feature has no evidence description: {}",
                feature.id
            ));
        }
    }
    let operators = level_02_expressions::operator_catalog_names();
    let unique_operators = operators.iter().collect::<BTreeSet<_>>();
    if operators.is_empty()
        || unique_operators.len() != operators.len()
        || operators.iter().any(|operator| !operator.starts_with('$'))
    {
        return Err("expression operator catalog must list unique $-prefixed operators".into());
    }
    for prefix in [
        "@config",
        "@consts",
        "@context",
        "@event",
        "@execution",
        "@node",
        "@outcome",
        "@variables",
        "@secret",
        "@item",
    ] {
        if !reference_prefixes().contains(&prefix) {
            return Err(["missing reference prefix: ", prefix].concat());
        }
    }
    for required in REQUIRED_COVERAGE_TAGS {
        if !tags.contains_key(required) {
            return Err(["missing coverage tag: ", required].concat());
        }
    }
    tutorials::validate_catalog_examples(scenarios)?;
    Ok(())
}

const REQUIRED_COVERAGE_TAGS: &[&str] = &[
    "authoring",
    "expressions",
    "operators",
    "references",
    "control-flow",
    "durable-code",
    "sdk",
    "policies",
    "plugins",
    "connectors",
    "host",
    "observability",
    "security",
    "protocols",
    "execution-kernel",
    "events",
    "signals",
    "promises",
    "locks",
    "human-tasks",
    "for-each",
    "try",
    "compensation",
    "continue-as-new",
    "pause-resume",
    "cancel",
    "terminate",
    "rerun",
    "lifecycle-hooks",
    "child-workflow",
    "transitions",
    "cas",
    "retry",
    "deadline",
    "cancellation",
    "backoff",
    "queue",
    "delivery",
    "checkpoint",
    "heartbeat",
    "outbox",
    "idempotency",
    "schedules",
    "cron",
    "calendar",
    "dst",
    "backfill",
    "overlap",
    "restart",
    "preview",
    "reuse",
    "prefix",
    "simulation",
    "batch",
    "entity",
    "reproducibility",
    "semantic-validation",
    "schemas",
    "limits",
    "observe",
    "enforce",
    "templates",
    "graph-mutations",
    "diff",
    "export",
    "layout",
    "manifest",
    "registration",
    "program",
    "pins",
    "catalog",
    "completion-policy",
    "terminal-output",
    "result-projection",
    "statuses",
    "shared-core",
    "call",
    "state",
    "output",
    "controls",
    "runtime-policy",
    "circuit-breaker",
    "cache",
    "decision-budget",
    "admission",
    "environment-rules",
    "bulkhead",
    "rate-limit",
    "rulebook",
    "experiments",
    "segmentation",
    "sticky-assignment",
    "rollout",
    "profiles",
    "secrets",
    "authorization",
    "bindings",
    "placement",
    "durable-lifecycle",
    "serve",
    "worker",
    "shutdown",
    "persistence-bundle",
    "readiness",
    "health",
    "execution-client",
    "control-service",
    "rpc",
    "authentication",
    "identity",
    "metadata",
    "worker-activation",
    "compatibility",
    "framing",
    "fragmentation",
    "checksums",
    "backpressure",
    "plugin-package",
    "installation",
    "verification",
    "permissions",
    "digest",
    "sidecar",
    "connector-matrix",
    "variants",
    "failures",
    "capability-mock",
    "cdc",
    "leases",
    "deduplication",
    "crash",
    "recovery",
    "etl",
    "quality",
    "ledger",
    "schema-policy",
    "dead-letters",
];

pub fn reference_prefixes() -> Vec<&'static str> {
    vec![
        "@config",
        "@consts",
        "@context",
        "@event",
        "@execution",
        "@node",
        "@outcome",
        "@variables",
        "@secret",
        "@item",
    ]
}

pub fn find(id: &str) -> Option<PlaygroundScenario> {
    catalog().into_iter().find(|scenario| scenario.id == id)
}

pub async fn run_named(id: &str) -> Result<ScenarioResult, ScenarioError> {
    let scenario = find(id).ok_or_else(|| ScenarioError(format!("unknown scenario: {id}")))?;
    run_case(&scenario).await
}

pub async fn run_level(level: u8) -> Result<Vec<ScenarioResult>, ScenarioError> {
    let scenarios = catalog()
        .into_iter()
        .filter(|scenario| scenario.level.number() == level)
        .collect::<Vec<_>>();
    if scenarios.is_empty() {
        return Err(ScenarioError(format!("unknown level: {level}")));
    }
    let mut results = Vec::with_capacity(scenarios.len());
    for scenario in scenarios {
        results.push(run_case(&scenario).await?);
    }
    Ok(results)
}

pub async fn run_all() -> Result<Vec<ScenarioResult>, ScenarioError> {
    let mut results = Vec::with_capacity(83);
    for scenario in catalog() {
        results.push(run_case(&scenario).await?);
    }
    Ok(results)
}

pub(crate) fn simple_scenario(
    id: &'static str,
    level: ScenarioLevel,
    title: &'static str,
    description: &'static str,
    cases: Vec<ScenarioCase>,
) -> PlaygroundScenario {
    PlaygroundScenario {
        id,
        level,
        title,
        description,
        features: default_features(level),
        replaced_infrastructure: &["external services", "wall-clock time"],
        coverage_tags: default_tags(level),
        coverage_kind: default_coverage_kind(level),
        coverage_evidence: default_coverage_evidence(level),
        cases,
    }
}

pub(crate) fn tagged_scenario(
    id: &'static str,
    level: ScenarioLevel,
    title: &'static str,
    description: &'static str,
    coverage_tags: &'static [&'static str],
    cases: Vec<ScenarioCase>,
) -> PlaygroundScenario {
    PlaygroundScenario {
        id,
        level,
        title,
        description,
        features: default_features(level),
        replaced_infrastructure: &["external services", "wall-clock time"],
        coverage_tags,
        coverage_kind: default_coverage_kind(level),
        coverage_evidence: default_coverage_evidence(level),
        cases,
    }
}

fn default_features(level: ScenarioLevel) -> &'static [&'static str] {
    match level {
        ScenarioLevel::Quickstart => &["authoring"],
        ScenarioLevel::Expressions => &["expressions"],
        ScenarioLevel::ControlFlow => &["control-flow", "events", "typed-errors"],
        ScenarioLevel::DurableCode => &["durable-code", "sdk"],
        ScenarioLevel::Policies => &["policies"],
        ScenarioLevel::Plugins => &["plugins", "plugin-security"],
        ScenarioLevel::Connectors => &["connectors", "security"],
        ScenarioLevel::Infrastructure => &["host", "observability", "security", "typed-errors"],
        ScenarioLevel::Protocols => &["protocols", "typed-errors"],
        ScenarioLevel::Orchestration => &["control-flow", "events", "child-workflows"],
        ScenarioLevel::DurableRuntime => &["policies", "schedules", "snapshots", "data-plane"],
        ScenarioLevel::DocumentsSdk => &["authoring", "sdk", "schemas", "snapshots"],
        ScenarioLevel::Kernel => &["kernel", "authoring", "typed-errors"],
        ScenarioLevel::PoliciesSecurity => &["policies", "security"],
        ScenarioLevel::HostProtocols => &["host", "protocols", "security"],
        ScenarioLevel::PluginsConnectors => &["plugins", "connectors", "plugin-security"],
        ScenarioLevel::DataPlane => &["data-plane", "ingress", "snapshots"],
        ScenarioLevel::Showcase => &[
            "authoring",
            "durable-code",
            "control-flow",
            "events",
            "child-workflows",
            "policies",
            "plugins",
            "connectors",
            "host",
            "protocols",
            "sdk",
            "security",
            "observability",
            "schedules",
            "schemas",
            "snapshots",
            "ingress",
            "typed-errors",
            "data-plane",
            "conformance",
        ],
    }
}

fn default_coverage_kind(level: ScenarioLevel) -> CoverageKind {
    match level {
        ScenarioLevel::Infrastructure | ScenarioLevel::PoliciesSecurity => CoverageKind::Diagnostic,
        ScenarioLevel::Protocols
        | ScenarioLevel::DocumentsSdk
        | ScenarioLevel::HostProtocols
        | ScenarioLevel::PluginsConnectors => CoverageKind::Contract,
        _ => CoverageKind::Execution,
    }
}

fn default_coverage_evidence(level: ScenarioLevel) -> &'static str {
    match default_coverage_kind(level) {
        CoverageKind::Execution => "deterministic Playground execution assertions",
        CoverageKind::Contract => "deterministic contract and boundary assertions",
        CoverageKind::Diagnostic => "deterministic diagnostic and policy assertions",
        CoverageKind::External => "specialized repository validation lane",
    }
}

fn default_tags(level: ScenarioLevel) -> &'static [&'static str] {
    match level {
        ScenarioLevel::Kernel => &["kernel", "host-free", "operations"],
        ScenarioLevel::Expressions => &["expressions", "operators"],
        ScenarioLevel::ControlFlow => &["references", "control-flow"],
        ScenarioLevel::DurableCode => &["durable-code", "sdk"],
        ScenarioLevel::Policies => &["policies"],
        ScenarioLevel::Plugins => &["plugins"],
        ScenarioLevel::Connectors => &["connectors"],
        ScenarioLevel::Infrastructure => &["host", "observability", "security"],
        ScenarioLevel::Protocols => &["protocols"],
        _ => &["authoring"],
    }
}

pub(crate) fn successful_case(value: Value) -> CaseExecution {
    success(value)
}

pub(crate) fn failed_case(code: &'static str, message: impl Into<String>) -> CaseExecution {
    failure(code, message)
}
