use std::collections::{BTreeMap, BTreeSet};
use std::path::Path as PathPath;
use std::path::PathBuf as PathPathBuf;
use std::path::{Path, PathBuf};

use clap::{Subcommand, ValueEnum};
use flektor_decision_table::{DecisionTableCoverageError, analyze_decision_table_coverage};
use flektor_host::protocol_impl::flektor_control_v1::Scope;
use flektor_sdk::authoring::{ComparisonRequestOptions, compare_definitions};
use flektor_sdk::explain as explain_workflow;
use flektor_sdk::testing::{ReplayCheckTarget, check_replay as analyze_replay};
use flektor_sdk::{AuthoringProfile, AuthoringValidationOptions, Explain, Workflow};
use serde_json::{Value, json};
use std::fs;

use crate::client::ControlClient;
use crate::context::ResolvedContext;
use crate::operations::{
    HostAdminConnectionArgs, HostAdminMutationArgs, OperationError, RegisterArgs,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ExplainFormat {
    Name,
    Json,
    Mermaid,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum WorkflowValidationLevel {
    #[default]
    Structural,
    Catalog,
    Semantic,
}

#[derive(Clone, Debug, Subcommand)]
pub enum WorkflowCommand {
    Validate {
        definition_file: PathPathBuf,
        #[arg(long)]
        remote: bool,
        #[arg(long, value_enum, default_value_t = WorkflowValidationLevel::Structural)]
        level: WorkflowValidationLevel,
        #[arg(long = "allow")]
        allow: Vec<String>,
    },
    ValidateDecisionTableAsset {
        asset_file: PathBuf,
    },
    Register(RegisterArgs),
    Digest {
        definition_file: PathBuf,
    },
    Explain {
        definition_file: PathBuf,
        #[arg(long, value_enum, default_value = "name")]
        format: ExplainFormat,
    },
    Diff {
        base_definition_file: PathBuf,
        target_definition_file: PathBuf,
        #[arg(long)]
        include_values: bool,
    },
    CheckReplay {
        #[arg(long)]
        replay: PathBuf,
        #[arg(long)]
        target: PathBuf,
        #[arg(long, required = true)]
        target_version: String,
    },
    Tag(WorkflowTagArgs),
    Disable(WorkflowVersionMutationArgs),
    Enable(WorkflowVersionMutationArgs),
    Versions(WorkflowVersionsArgs),
}

#[derive(Clone, Debug, clap::Args)]
pub struct WorkflowTagArgs {
    pub workflow_id: String,
    pub tag: String,
    #[arg(long)]
    pub to: String,
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
}

#[derive(Clone, Debug, clap::Args)]
pub struct WorkflowVersionMutationArgs {
    pub workflow_id: String,
    pub version: String,
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
}

#[derive(Clone, Debug, clap::Args)]
pub struct WorkflowVersionsArgs {
    pub workflow_id: String,
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub after: Option<String>,
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
}

pub async fn validate(
    client: Option<&mut ControlClient>,
    context: &ResolvedContext,
    definition_file: &PathPath,
    remote: bool,
    level: WorkflowValidationLevel,
) -> Result<Value, OperationError> {
    validate_with_options(client, context, definition_file, remote, level, &[]).await
}

pub async fn validate_with_options(
    client: Option<&mut ControlClient>,
    context: &ResolvedContext,
    definition_file: &PathPath,
    remote: bool,
    level: WorkflowValidationLevel,
    allow: &[String],
) -> Result<Value, OperationError> {
    let bytes = fs::read(definition_file).map_err(|source| OperationError::Io {
        path: definition_file.to_path_buf(),
        source,
    })?;
    let parsed: Value = serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
        path: definition_file.to_path_buf(),
        source,
    })?;
    if remote {
        let client = client.ok_or_else(|| {
            OperationError::Message("remote validation requires a gRPC context".into())
        })?;
        let mut report = client
            .validate_graph(
                scope(context),
                format!("validate-{}", uuid::Uuid::new_v4()),
                parsed,
            )
            .await
            .map_err(OperationError::from)?;
        if let Some(fields) = report.as_object_mut() {
            fields.insert("levelsRun".into(), json!(["host"]));
        }
        apply_allowed_warnings(&mut report, allow);
        return Ok(report);
    }

    if level == WorkflowValidationLevel::Semantic {
        return Ok(semantic_validation_report_with_options(&bytes, None, allow));
    }

    match Workflow::parse(&bytes) {
        Ok(document) => {
            let report = match level {
                WorkflowValidationLevel::Structural => document.validate(),
                WorkflowValidationLevel::Catalog => document.validate_catalog(),
                WorkflowValidationLevel::Semantic => document.validate_semantic(),
            };
            Ok(json!({
                "valid": report.valid(),
                "digest": document.digest(),
                "structuralOnly": report.structural_only,
                "levelsRun": report.levels_run,
                "diagnostics": report.diagnostics,
            }))
        }
        Err(report) => Ok(json!({
            "valid": false,
            "structuralOnly": report.structural_only,
            "levelsRun": report.levels_run,
            "diagnostics": report.diagnostics,
        })),
    }
}

pub fn validate_decision_table_asset(asset_file: &Path) -> Result<Value, OperationError> {
    let bytes = fs::read(asset_file).map_err(|source| OperationError::Io {
        path: asset_file.to_path_buf(),
        source,
    })?;
    let payload = serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
        path: asset_file.to_path_buf(),
        source,
    })?;
    let report = analyze_decision_table_coverage(&payload).map_err(
        |source: DecisionTableCoverageError| OperationError::DecisionTableCoverage { source },
    )?;
    let valid = report.findings.is_empty() && !report.truncated;
    Ok(json!({"valid": valid, "coverage": report}))
}

#[cfg(test)]
fn semantic_validation_report(bytes: &[u8]) -> Value {
    semantic_validation_report_with_options(bytes, None, &[])
}

#[cfg(test)]
fn semantic_validation_report_with_profile(
    bytes: &[u8],
    profile: Option<&AuthoringProfile>,
) -> Value {
    semantic_validation_report_with_options(bytes, profile, &[])
}

fn semantic_validation_report_with_options(
    bytes: &[u8],
    profile: Option<&AuthoringProfile>,
    allow: &[String],
) -> Value {
    let mut options = AuthoringValidationOptions::default();
    options.allow = allow.to_vec();
    let report = Workflow::validate_semantic_bytes_with_options(bytes, profile, &options);
    let digest = if report.valid() {
        Workflow::parse(bytes)
            .ok()
            .map(|workflow| workflow.digest())
    } else {
        None
    };
    let mut result = json!({
        "valid": report.valid(),
        "digest": digest,
        "structuralOnly": report.structural_only,
        "levelsRun": report.levels_run,
        "diagnostics": report.diagnostics,
    });
    if let Some(summary) = report.compaction {
        result["compaction"] = json!(summary);
    }
    result
}

fn apply_allowed_warnings(report: &mut Value, allow: &[String]) {
    if allow.is_empty() {
        return;
    }
    let mut remaining_foldable_nodes = 0usize;
    let mut remaining_chains = 0usize;
    let mut compaction_present = false;
    let Some(fields) = report.as_object_mut() else {
        return;
    };
    if let Some(diagnostics) = fields.get_mut("diagnostics").and_then(Value::as_array_mut) {
        diagnostics.retain(|diagnostic| {
            let code = diagnostic.get("code").and_then(Value::as_str);
            let severity = diagnostic.get("severity").and_then(Value::as_str);
            !(severity == Some("warning")
                && code.is_some_and(|code| allow.iter().any(|allowed| allowed == code)))
        });
        for diagnostic in diagnostics.iter() {
            match diagnostic.get("code").and_then(Value::as_str) {
                Some("foldable_mapping_chain") => {
                    compaction_present = true;
                    remaining_chains += 1;
                    remaining_foldable_nodes += diagnostic
                        .get("subject")
                        .and_then(Value::as_str)
                        .map(|subject| subject.split(" -> ").count())
                        .unwrap_or(1);
                }
                Some("foldable_mapping_node" | "condition_only_node") => {
                    compaction_present = true;
                    remaining_foldable_nodes += 1;
                }
                _ => {}
            }
        }
    }
    if !compaction_present {
        fields.remove("compaction");
    } else if let Some(summary) = fields.get_mut("compaction").and_then(Value::as_object_mut) {
        let previous_foldable = summary
            .get("foldableNodes")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(remaining_foldable_nodes);
        let previous_after = summary
            .get("nodesAfterFolding")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(0);
        summary.insert("foldableNodes".into(), json!(remaining_foldable_nodes));
        summary.insert("chains".into(), json!(remaining_chains));
        summary.insert(
            "nodesAfterFolding".into(),
            json!(
                previous_after
                    .saturating_add(previous_foldable.saturating_sub(remaining_foldable_nodes))
            ),
        );
    }
}

pub fn digest(definition_file: &Path) -> Result<Value, OperationError> {
    let document = read_document(definition_file)?;
    Ok(json!({"digest": document.digest()}))
}

pub fn explain(definition_file: &Path, format: ExplainFormat) -> Result<Value, OperationError> {
    let document = read_document(definition_file)?;
    let explanation = explain_workflow(document.workflow(), None);
    match format {
        ExplainFormat::Name => Ok(Value::String(render_explain_name(
            &document.workflow().workflow.id,
            &explanation,
        ))),
        ExplainFormat::Json => serde_json::to_value(explanation)
            .map_err(|error| OperationError::Message(error.to_string())),
        ExplainFormat::Mermaid => Ok(Value::String(render_explain_mermaid(&explanation))),
    }
}

pub fn diff(
    base_definition_file: &Path,
    target_definition_file: &Path,
    include_values: bool,
) -> Result<Value, OperationError> {
    let base = fs::read_to_string(base_definition_file).map_err(|source| OperationError::Io {
        path: base_definition_file.to_path_buf(),
        source,
    })?;
    let target =
        fs::read_to_string(target_definition_file).map_err(|source| OperationError::Io {
            path: target_definition_file.to_path_buf(),
            source,
        })?;
    let mut options = ComparisonRequestOptions::default();
    options.include_values = include_values;
    let difference = compare_definitions(&base, &target, &options)
        .map_err(|error| OperationError::Message([error.code(), ": ", error.message()].concat()))?;
    serde_json::to_value(difference).map_err(|error| OperationError::Message(error.to_string()))
}

pub fn check_replay(
    replay_file: &Path,
    target_file: &Path,
    target_version: &str,
) -> Result<Value, OperationError> {
    let replay_bytes = fs::read(replay_file).map_err(|source| OperationError::Io {
        path: replay_file.to_path_buf(),
        source,
    })?;
    let replay: Value =
        serde_json::from_slice(&replay_bytes).map_err(|source| OperationError::Json {
            path: replay_file.to_path_buf(),
            source,
        })?;
    let target = read_document(target_file)?;
    let target = ReplayCheckTarget::new(target, target_version);
    let result = analyze_replay(&replay, &target)
        .map_err(|error| OperationError::Message(error.code().into()))?;
    serde_json::to_value(result).map_err(|error| OperationError::Message(error.to_string()))
}

fn read_document(definition_file: &Path) -> Result<Workflow, OperationError> {
    let bytes = fs::read(definition_file).map_err(|source| OperationError::Io {
        path: definition_file.to_path_buf(),
        source,
    })?;
    Workflow::parse(&bytes).map_err(|report| {
        let _diagnostics = report
            .diagnostics
            .into_iter()
            .map(|diagnostic| format!("{} at {}", diagnostic.code, diagnostic.path))
            .collect::<Vec<_>>()
            .join(", ");
        OperationError::Message(format!(
            "{}: {diagnostics}",
            "<redacted>",
            diagnostics = "<redacted>"
        ))
    })
}

fn render_explain_name(workflow_id: &str, explanation: &Explain) -> String {
    let mut lines = vec![
        format!("Workflow: {workflow_id}"),
        format!("Digest: {}", explanation.digest),
        format!("Valid: {}", explanation.valid),
        format!("Entry: {}", explanation.entry.join(", ")),
        "Nodes:".to_owned(),
    ];
    for node in &explanation.nodes {
        lines.push(format!("  {} ({})", node.id, node.operation));
        lines.push(format!("    effect: {}", node.effect_class));
        if !node.depends_on.is_empty() {
            lines.push(format!("    depends on: {}", node.depends_on.join(", ")));
        }
    }
    for diagnostic in &explanation.diagnostics {
        lines.push(format!(
            "Diagnostic: {} at {}",
            diagnostic.code, diagnostic.path
        ));
    }
    lines.join("\n")
}

fn render_explain_mermaid(explanation: &Explain) -> String {
    let ids = mermaid_ids(explanation.nodes.iter().map(|node| node.id.as_str()));
    let mut lines = vec!["graph TD".to_owned()];
    for node in &explanation.nodes {
        if let Some(id) = ids.get(node.id.as_str()) {
            lines.push(format!("  {id}"));
        }
    }
    for node in &explanation.nodes {
        let Some(target) = ids.get(node.id.as_str()) else {
            continue;
        };
        for dependency in &node.depends_on {
            if let Some(source) = ids.get(dependency.as_str()) {
                lines.push(format!("  {source} --> {target}"));
            }
        }
    }
    lines.join("\n")
}

fn mermaid_ids<'a>(node_ids: impl Iterator<Item = &'a str>) -> BTreeMap<String, String> {
    let originals = node_ids.map(str::to_owned).collect::<BTreeSet<_>>();
    let mut allocated = BTreeSet::new();
    let mut ids = BTreeMap::new();
    for original in originals {
        let base = sanitize_mermaid_id(&original);
        let mut candidate = base.clone();
        let mut suffix = 2usize;
        while !allocated.insert(candidate.clone()) {
            candidate = format!("{base}_{suffix}");
            suffix += 1;
        }
        ids.insert(original, candidate);
    }
    ids
}

fn sanitize_mermaid_id(value: &str) -> String {
    let mut sanitized = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect::<String>();
    if sanitized.is_empty()
        || sanitized.as_bytes()[0].is_ascii_digit()
        || matches!(sanitized.as_str(), "end" | "graph" | "subgraph")
    {
        sanitized.insert_str(0, "node_");
    }
    sanitized
}

pub fn scope(context: &ResolvedContext) -> Scope {
    Scope {
        organization: context.organization.clone(),
        project: context.project.clone(),
        environment: context.environment.clone(),
    }
}

#[cfg(test)]
mod tests {
    use crate::commands::workflow::{
        mermaid_ids, semantic_validation_report, semantic_validation_report_with_options,
        semantic_validation_report_with_profile, validate_decision_table_asset,
    };
    use flektor_sdk::AuthoringProfile;
    use flektor_sdk::Workflow;
    use serde_json::Value;
    use serde_json::json;
    use std::env::temp_dir as EnvTempDir;
    use std::fs::remove_file as FsRemoveFile;
    use std::fs::write as FsWrite;

    const VALIDATION_DIAGNOSTICS: &str =
        include_str!("../../../../contracts/1.0.0/fixtures/validation-diagnostics.json");
    const DECISION_TABLE_COVERAGE: &str =
        include_str!("../../../../contracts/1.0.0/fixtures/decision-table-coverage.json");

    #[test]
    fn decision_table_asset_command_matches_the_shared_coverage_fixtures() {
        let fixtures: Value = serde_json::from_str(DECISION_TABLE_COVERAGE)
            .expect("decision table coverage fixtures");
        for case in fixtures["cases"].as_array().expect("fixture cases") {
            let asset_file =
                EnvTempDir().join(format!("flektor-coverage-{}.json", uuid::Uuid::new_v4()));
            let asset = serde_json::to_vec(&case["asset"]).expect("asset fixture JSON");
            FsWrite(&asset_file, asset).expect("temporary asset fixture");
            let result = validate_decision_table_asset(&asset_file);
            let _ = FsRemoveFile(&asset_file);
            let result = result.expect("offline decision table analysis");

            let report = &result["coverage"];
            let mut actual_codes = report["findings"]
                .as_array()
                .expect("coverage findings")
                .iter()
                .filter_map(|finding| finding["code"].as_str())
                .collect::<Vec<_>>();
            let mut expected_codes = case["expectedCodes"]
                .as_array()
                .expect("expected codes")
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>();
            actual_codes.sort();
            expected_codes.sort();

            assert_eq!(actual_codes, expected_codes, "fixture {}", case["id"]);
            assert_eq!(
                report["truncated"], case["truncated"],
                "fixture {}",
                case["id"]
            );
            assert_eq!(
                result["valid"],
                expected_codes.is_empty(),
                "fixture {}",
                case["id"]
            );
        }
    }

    #[test]
    fn mermaid_ids_sanitize_reserved_numeric_and_colliding_names_deterministically() {
        // Arrange
        let node_ids = ["a-b", "a_b", "end", "2nd"];

        // Act
        let ids = mermaid_ids(node_ids.into_iter());

        // Assert
        assert_eq!(ids["a-b"], "a_b");
        assert_eq!(ids["a_b"], "a_b_2");
        assert_eq!(ids["end"], "node_end");
        assert_eq!(ids["2nd"], "node_2nd");
    }

    #[test]
    fn semantic_validation_output_labels_all_levels_and_keeps_structured_diagnostics() {
        // Arrange
        let document = br#"{"apiVersion":"1.0.0","workflow":{"id":"auth03-cli","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{"$eq":["@evnt.name",1]}}]}"#;

        // Act
        let report = semantic_validation_report(document);

        // Assert
        assert_eq!(
            report["levelsRun"],
            json!(["structural", "catalog", "semantic"])
        );
        assert_eq!(report["structuralOnly"], false);
        assert_eq!(report["valid"], false);
        assert_eq!(report["diagnostics"][0]["code"], "unknown_reference_prefix");
        assert_eq!(report["diagnostics"][0]["path"], "nodes[0].input.$eq[0]");
        assert_eq!(report["diagnostics"][0]["suggestions"], json!(["@event"]));
    }

    #[test]
    fn semantic_validation_allow_suppresses_compaction_warning_and_summary() {
        let document = br#"{
          "apiVersion":"1.0.0",
          "workflow":{"id":"cli-compaction","entry":["normalize"]},
          "nodes":[
            {"id":"normalize","operation":"core.mapping","input":{"name":"@event.customer.name"}},
            {"id":"store","operation":"core.mapping","input":{"customer":"@node.normalize.output.name"}}
          ],
          "edges":[{"from":"normalize","to":"store"}]
        }"#;
        let allow = vec!["foldable_mapping_node".to_owned()];

        let report = semantic_validation_report_with_options(document, None, &allow);

        assert_eq!(report["valid"], true);
        assert_eq!(report.get("compaction"), None);
        assert!(report["diagnostics"].as_array().is_some_and(|diagnostics| {
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic["code"] != "foldable_mapping_node")
        }));
    }

    #[test]
    fn semantic_validation_output_matches_the_shared_authoring_corpus() {
        // Arrange
        let corpus: Value =
            serde_json::from_str(VALIDATION_DIAGNOSTICS).expect("diagnostic corpus is valid JSON");
        let cases = corpus["cases"].as_array().expect("diagnostic cases");
        let semantic_cases = cases
            .iter()
            .filter(|case| case["module"] == "authoring_semantic")
            .collect::<Vec<_>>();

        // Act and Assert
        assert_eq!(semantic_cases.len(), 22);
        for case in semantic_cases {
            let id = case["id"].as_str().expect("case id");
            let input = serde_json::to_vec(&case["input"]).expect("case input serializes");
            let profile: Option<AuthoringProfile> = case
                .get("profile")
                .map(|value| serde_json::from_value(value.clone()).expect("profile is valid JSON"));
            let report = semantic_validation_report_with_profile(&input, profile.as_ref());
            let expected = case["expected"].as_array().expect("expected diagnostics");
            let actual = report["diagnostics"]
                .as_array()
                .expect("serialized diagnostics");
            let expected_levels =
                Workflow::validate_semantic_bytes(&input, profile.as_ref()).levels_run;

            assert_eq!(report["levelsRun"], json!(expected_levels), "{id} levels");
            let expected_valid = expected
                .iter()
                .all(|diagnostic| diagnostic["severity"].as_str() != Some("error"));
            assert_eq!(report["valid"], expected_valid, "{id} validity");
            assert_eq!(
                actual.len(),
                expected.len(),
                "{id} diagnostic count: {actual:?}"
            );
            for expected_diagnostic in expected {
                let code = expected_diagnostic["code"]
                    .as_str()
                    .expect("diagnostic code");
                let path = &expected_diagnostic["path"];
                let diagnostic = actual
                    .iter()
                    .find(|diagnostic| diagnostic["code"] == code && diagnostic["path"] == *path)
                    .unwrap_or_else(|| panic!("{id} is missing {code} at {path}: {actual:?}"));
                assert_eq!(diagnostic["path"], expected_diagnostic["path"], "{id} path");
                assert_eq!(
                    diagnostic["severity"], expected_diagnostic["severity"],
                    "{id} severity"
                );
                if let Some(subject) = expected_diagnostic.get("subject") {
                    assert_eq!(diagnostic["subject"], *subject, "{id} subject");
                }
                assert_eq!(
                    diagnostic["expected"].is_string(),
                    expected_diagnostic["suggestion"].as_bool().unwrap_or(false),
                    "{id} has suggestion"
                );
                if let Some(docs) = expected_diagnostic.get("docs") {
                    assert_eq!(diagnostic["docs"], *docs, "{id} docs");
                }
                if let Some(suggestions) = expected_diagnostic.get("suggestions") {
                    assert_eq!(diagnostic["suggestions"], *suggestions, "{id} suggestions");
                }
                let serialized = serde_json::to_string(diagnostic)
                    .expect("serialized diagnostic remains valid JSON");
                assert!(
                    !serialized.contains("USER_VALUE_SENTINEL"),
                    "{id} redaction"
                );
            }
        }
    }
}
