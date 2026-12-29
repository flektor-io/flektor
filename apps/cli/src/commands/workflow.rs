use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind as IoErrorKind;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand, ValueEnum};
use flektor_decision_table::{DecisionTableCoverageError, analyze_decision_table_coverage};
use flektor_host::protocol_impl::flektor_admin_v1 as admin_pb;
use flektor_host::protocol_impl::flektor_control_v1::Scope;
use flektor_sdk::authoring::{ComparisonRequestOptions, compare_definitions};
use flektor_sdk::explain as explain_workflow;
use flektor_sdk::testing::{ReplayCheckTarget, check_replay as analyze_replay};
use flektor_sdk::{AuthoringProfile, AuthoringValidationOptions, Explain, Workflow};
use serde_json::{Value, json};

use crate::admin_client::new_command_id;
use crate::client::ControlClient;
use crate::commands::documents::{
    new_id, read_definition, read_json_file, read_workflow, read_workflow_bytes,
};
use crate::commands::host::HostAdminMutationArgs;
use crate::context::ResolvedContext;
use crate::host_error::CliExitCode;
use crate::operation_error::OperationError;
use crate::session::{
    HostAdminConnectionArgs, Outcome, Page, Session, require_running_host, stop_temporary,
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
    /// Check a definition without running it
    #[command(
        after_help = "Examples:\n  flektorctl workflow validate order.yaml\n  flektorctl workflow validate order.json --level semantic\n  flektorctl --context production workflow validate order.json --remote"
    )]
    Validate {
        /// JSON or YAML workflow definition
        definition_file: PathBuf,
        /// Validate on the Host, with its operators and policies
        #[arg(long)]
        remote: bool,
        /// How deep the local validation goes
        #[arg(long, value_enum, default_value_t = WorkflowValidationLevel::Structural)]
        level: WorkflowValidationLevel,
        /// Warning code to ignore; repeat it for more codes
        #[arg(long = "allow", value_name = "CODE")]
        allow: Vec<String>,
    },
    /// Check that a decision table covers its inputs
    ValidateDecisionTableAsset {
        /// JSON decision table
        asset_file: PathBuf,
    },
    /// Store a workflow version on the Host
    #[command(after_help = "Examples:\n  flektorctl --context dev workflow register order.yaml")]
    Register(RegisterArgs),
    /// Print the canonical digest of a definition
    Digest {
        /// JSON or YAML workflow definition
        definition_file: PathBuf,
    },
    /// Show the nodes of a definition and how they depend on each other
    #[command(
        after_help = "Examples:\n  flektorctl workflow explain order.yaml\n  flektorctl workflow explain order.yaml --format mermaid"
    )]
    Explain {
        /// JSON or YAML workflow definition
        definition_file: PathBuf,
        /// Format of the explanation
        #[arg(long, value_enum, default_value = "name")]
        format: ExplainFormat,
    },
    /// Compare two definitions
    Diff {
        /// JSON or YAML definition to compare from
        base_definition_file: PathBuf,
        /// JSON or YAML definition to compare to
        target_definition_file: PathBuf,
        /// Show the changed values, which can be sensitive
        #[arg(long)]
        include_values: bool,
    },
    /// Check whether a recorded execution can continue on another definition
    CheckReplay {
        /// Replay file from execution export-replay
        #[arg(long)]
        replay: PathBuf,
        /// JSON or YAML definition to check against
        #[arg(long)]
        target: PathBuf,
        /// Version of the target definition
        #[arg(long)]
        target_version: String,
    },
    /// Point a tag at a workflow version
    Tag(WorkflowTagArgs),
    /// Stop new executions of a version
    Disable(WorkflowVersionMutationArgs),
    /// Allow new executions of a version again
    Enable(WorkflowVersionMutationArgs),
    /// List the registered versions of a workflow
    Versions(WorkflowVersionsArgs),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum DefinitionKind {
    Graph,
    Code,
}

#[derive(Clone, Debug, Args)]
pub struct RegisterArgs {
    /// JSON or YAML workflow definition
    pub definition_file: PathBuf,
    /// Kind of definition
    #[arg(long, value_enum, default_value_t = DefinitionKind::Graph)]
    pub kind: DefinitionKind,
    /// Workflow identifier [default: the one in the definition]
    #[arg(long)]
    pub workflow_id: Option<String>,
    /// Workflow version [default: the one in the definition, or 1.0.0]
    #[arg(long)]
    pub version: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct WorkflowTagArgs {
    /// Workflow identifier
    pub workflow_id: String,
    /// Tag to move
    pub tag: String,
    /// Version the tag points to
    #[arg(long, value_name = "VERSION")]
    pub to: String,
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
}

#[derive(Clone, Debug, Args)]
pub struct WorkflowVersionMutationArgs {
    /// Workflow identifier
    pub workflow_id: String,
    /// Version to change
    pub version: String,
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
}

#[derive(Clone, Debug, Args)]
pub struct WorkflowVersionsArgs {
    /// Workflow identifier
    pub workflow_id: String,
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Read every page
    #[arg(long, conflicts_with = "after")]
    pub all: bool,
    /// Continue after this version
    #[arg(long, value_name = "VERSION")]
    pub after: Option<String>,
    /// Maximum number of versions in one page
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
}

impl WorkflowCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Validate { .. } => "workflow validate",
            Self::ValidateDecisionTableAsset { .. } => "workflow validate-decision-table-asset",
            Self::Register(_) => "workflow register",
            Self::Digest { .. } => "workflow digest",
            Self::Explain { .. } => "workflow explain",
            Self::Diff { .. } => "workflow diff",
            Self::CheckReplay { .. } => "workflow check-replay",
            Self::Tag(_) => "workflow tag",
            Self::Disable(_) => "workflow disable",
            Self::Enable(_) => "workflow enable",
            Self::Versions(_) => "workflow versions",
        }
    }

    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Outcome, OperationError> {
        let value = match self {
            Self::Validate {
                definition_file,
                remote,
                level,
                allow,
            } => {
                let report = if remote {
                    validate_on_host(session, &definition_file, &allow).await?
                } else {
                    validate_file(&definition_file, level, &allow)?
                };
                let valid = report["valid"] == Value::Bool(true);
                return Ok(checked(report, valid));
            }
            Self::ValidateDecisionTableAsset { asset_file } => {
                let report = validate_decision_table_asset(&asset_file)?;
                let valid = report["valid"] == Value::Bool(true);
                return Ok(checked(report, valid));
            }
            Self::CheckReplay {
                replay,
                target,
                target_version,
            } => {
                let report = check_replay(&replay, &target, &target_version)?;
                let compatible = report["class"] == "compatible";
                return Ok(checked(report, compatible));
            }
            Self::Register(args) => {
                let context = session.context()?;
                require_running_host(&context)?;
                let scope = context.scope()?;
                let mut client = session.host(&context).await?;
                register(&mut client, scope, args).await?
            }
            Self::Digest { definition_file } => digest(&definition_file)?,
            Self::Explain {
                definition_file,
                format,
            } => explain(&definition_file, format)?,
            Self::Diff {
                base_definition_file,
                target_definition_file,
                include_values,
            } => diff(
                &base_definition_file,
                &target_definition_file,
                include_values,
            )?,
            Self::Tag(args) => {
                let scope = admin_scope(&session.context()?, args.workflow_id)?;
                let mut client = session.admin(&args.command.connection).await?;
                client
                    .move_workflow_tag(
                        scope,
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(args.command.expected_revision),
                        args.command.reason,
                        args.tag,
                        args.to,
                    )
                    .await?
            }
            Self::Disable(args) => {
                let scope = admin_scope(&session.context()?, args.workflow_id)?;
                let mut client = session.admin(&args.command.connection).await?;
                client
                    .disable_workflow_version(
                        scope,
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(args.command.expected_revision),
                        args.command.reason,
                        args.version,
                    )
                    .await?
            }
            Self::Enable(args) => {
                let scope = admin_scope(&session.context()?, args.workflow_id)?;
                let mut client = session.admin(&args.command.connection).await?;
                client
                    .enable_workflow_version(
                        scope,
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(args.command.expected_revision),
                        args.command.reason,
                        args.version,
                    )
                    .await?
            }
            Self::Versions(args) => {
                let scope = admin_scope(&session.context()?, args.workflow_id)?;
                let mut client = session.admin(&args.connection).await?;
                let page = Page {
                    rows: "items",
                    next: "nextAfter",
                    option: "--after",
                    first: args.after,
                    all: args.all,
                };
                session
                    .read_pages(page, async |after| {
                        let after = Some(after).filter(|after| !after.is_empty());
                        Ok(client
                            .workflow_versions(scope.clone(), after, args.limit)
                            .await?)
                    })
                    .await?
            }
        };
        Ok(Outcome::Show(value))
    }
}

/// Prints a report either way, and fails the command when the check did not pass.
fn checked(report: Value, passed: bool) -> Outcome {
    let code = if passed {
        CliExitCode::Success
    } else {
        CliExitCode::Usage
    };
    Outcome::ShowWith(report, code)
}

fn admin_scope(
    context: &ResolvedContext,
    workflow_id: String,
) -> Result<admin_pb::WorkflowScope, OperationError> {
    Ok(admin_pb::WorkflowScope {
        organization_id: context.organization()?.to_owned(),
        namespace: context.project.clone(),
        environment: context.environment.clone(),
        workflow_id,
    })
}

pub async fn register(
    client: &mut ControlClient,
    scope: Scope,
    args: RegisterArgs,
) -> Result<Value, OperationError> {
    let definition = match args.kind {
        DefinitionKind::Graph => read_definition(&args.definition_file)?,
        DefinitionKind::Code => read_json_file(&args.definition_file)?,
    };
    let field = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| definition.get(*name).and_then(Value::as_str))
            .map(str::to_owned)
    };
    let workflow_id = args
        .workflow_id
        .or_else(|| {
            definition
                .pointer("/workflow/id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .or_else(|| field(&["workflowId", "workflow_id"]))
        .ok_or(OperationError::Usage(
            "the definition has no workflow id; pass --workflow-id",
        ))?;
    let version = args
        .version
        .or_else(|| field(&["workflowVersion", "workflow_version", "version"]))
        .unwrap_or_else(|| "1.0.0".into());
    let request_id = new_id("register");
    let key = new_id("register-key");
    Ok(match args.kind {
        DefinitionKind::Graph => {
            client
                .register_graph(scope, request_id, key, workflow_id, version, definition)
                .await?
        }
        DefinitionKind::Code => {
            client
                .register_code(scope, request_id, key, workflow_id, version, definition)
                .await?
        }
    })
}

async fn validate_on_host(
    session: &Session<'_, '_>,
    definition_file: &Path,
    allow: &[String],
) -> Result<Value, OperationError> {
    let definition = read_definition(definition_file)?;
    let context = session.context()?;
    let scope = context.scope()?;
    let (mut client, process) = session.host_or_temporary(&context).await?;
    let result = client
        .validate_graph(scope, new_id("validate"), definition)
        .await;
    stop_temporary(process).await?;
    let mut report = result?;
    if let Some(fields) = report.as_object_mut() {
        fields.insert("levelsRun".into(), json!(["host"]));
    }
    apply_allowed_warnings(&mut report, allow);
    Ok(report)
}

pub fn validate_file(
    definition_file: &Path,
    level: WorkflowValidationLevel,
    allow: &[String],
) -> Result<Value, OperationError> {
    let bytes = read_workflow_bytes(definition_file)?;
    if level == WorkflowValidationLevel::Semantic {
        return Ok(semantic_validation_report_with_options(&bytes, None, allow));
    }
    Ok(match Workflow::parse(&bytes) {
        Ok(document) => {
            let report = match level {
                WorkflowValidationLevel::Structural => document.validate(),
                WorkflowValidationLevel::Catalog => document.validate_catalog(),
                WorkflowValidationLevel::Semantic => document.validate_semantic(),
            };
            json!({
                "valid": report.valid(),
                "digest": document.digest(),
                "structuralOnly": report.structural_only,
                "levelsRun": report.levels_run,
                "diagnostics": report.diagnostics,
            })
        }
        Err(report) => json!({
            "valid": false,
            "structuralOnly": report.structural_only,
            "levelsRun": report.levels_run,
            "diagnostics": report.diagnostics,
        }),
    })
}

pub fn validate_decision_table_asset(asset_file: &Path) -> Result<Value, OperationError> {
    let payload = read_json_file(asset_file)?;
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

fn digest(definition_file: &Path) -> Result<Value, OperationError> {
    let document = read_workflow(definition_file)?;
    Ok(json!({"digest": document.digest()}))
}

fn explain(definition_file: &Path, format: ExplainFormat) -> Result<Value, OperationError> {
    let document = read_workflow(definition_file)?;
    let explanation = explain_workflow(document.workflow(), None);
    match format {
        ExplainFormat::Name => Ok(Value::String(render_explain_name(
            &document.workflow().workflow.id,
            &explanation,
        ))),
        ExplainFormat::Json => {
            serde_json::to_value(explanation).map_err(|_| OperationError::Output)
        }
        ExplainFormat::Mermaid => Ok(Value::String(render_explain_mermaid(&explanation))),
    }
}

fn diff(
    base_definition_file: &Path,
    target_definition_file: &Path,
    include_values: bool,
) -> Result<Value, OperationError> {
    let read = |path: &Path| {
        String::from_utf8(read_workflow_bytes(path)?)
            .map_err(|_| OperationError::io(path, IoErrorKind::InvalidData.into()))
    };
    let base = read(base_definition_file)?;
    let target = read(target_definition_file)?;
    let mut options = ComparisonRequestOptions::default();
    options.include_values = include_values;
    let difference = compare_definitions(&base, &target, &options)
        .map_err(|error| OperationError::Usage(error.message()))?;
    serde_json::to_value(difference).map_err(|_| OperationError::Output)
}

fn check_replay(
    replay_file: &Path,
    target_file: &Path,
    target_version: &str,
) -> Result<Value, OperationError> {
    let replay = read_json_file(replay_file)?;
    let target = read_workflow(target_file)?;
    let target = ReplayCheckTarget::new(target, target_version);
    let result = analyze_replay(&replay, &target).map_err(|error| OperationError::Rejected {
        operation: "replay check",
        code: error.code().into(),
    })?;
    serde_json::to_value(result).map_err(|_| OperationError::Output)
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
