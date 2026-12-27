use crate::commands::workflow::WorkflowCommand;
use crate::operations::{
    Cli, CliCommand, HostCommand, HostOffboardCommand, HostOffboardingArchivePolicy,
    HostOffboardingRunningPolicy, HostOrganizationCommand, HostTokenCommand, HostTokenScope,
    OperationError, ResolvedContext, StorageBackendCommand, StorageCommand, StoragePostgresArgs,
    TargetKind, color_enabled, digest_json, parse_json_path, register_changed_workflow,
    require_operational_remote, require_remote_auth, scan_workflow_files,
};
use std::env::temp_dir as EnvTempDir;

use crate::output::{JsonPathToken, OutputFormat, OutputPayload, render};

use clap::Parser;
use serde_json::json;

use std::fs;
use std::path::Path;
use uuid::Uuid;

#[test]
fn tenant_governance_cli_commands_parse_with_scope_and_revision() {
    assert!(
        Cli::try_parse_from([
            "flektorctl",
            "host",
            "operators",
            "list",
            "--organization",
            "acme",
        ])
        .is_ok()
    );
    assert!(
        Cli::try_parse_from([
            "flektorctl",
            "host",
            "operators",
            "allow",
            "--organization",
            "acme",
            "--operators-file",
            "operators.json",
            "--expected-revision",
            "0",
            "--reason",
            "configure operators",
        ])
        .is_ok()
    );
    assert!(
        Cli::try_parse_from([
            "flektorctl",
            "host",
            "egress",
            "get",
            "--organization",
            "acme",
        ])
        .is_ok()
    );
    assert!(
        Cli::try_parse_from([
            "flektorctl",
            "host",
            "egress",
            "apply",
            "--organization",
            "acme",
            "--policy-file",
            "egress.json",
            "--expected-revision",
            "0",
            "--reason",
            "configure egress",
        ])
        .is_ok()
    );
}

#[test]
fn workflow_validate_parses_repeatable_allow_codes() {
    let parsed = Cli::try_parse_from([
        "flektorctl",
        "workflow",
        "validate",
        "workflow.json",
        "--level",
        "semantic",
        "--allow",
        "foldable_mapping_node",
        "--allow",
        "condition_only_node",
    ])
    .expect("workflow validation options parse");
    let CliCommand::Workflow { command } = parsed.command else {
        panic!("workflow command expected");
    };
    let WorkflowCommand::Validate { allow, .. } = command else {
        panic!("validate command expected");
    };
    assert_eq!(allow, ["foldable_mapping_node", "condition_only_node"]);
}

#[test]
fn workflow_decision_table_asset_validation_parses_offline() {
    let parsed = Cli::try_parse_from([
        "flektorctl",
        "workflow",
        "validate-decision-table-asset",
        "eligibility.json",
    ])
    .expect("decision table asset validation command parses");
    let CliCommand::Workflow { command } = parsed.command else {
        panic!("workflow command expected");
    };
    assert!(matches!(
        command,
        WorkflowCommand::ValidateDecisionTableAsset { asset_file }
            if asset_file == Path::new("eligibility.json")
    ));
}

#[test]
fn parses_supported_output_formats_and_rejects_unknown_modes() {
    assert_eq!("name".parse::<OutputFormat>(), Ok(OutputFormat::Name));
    assert_eq!("table".parse::<OutputFormat>(), Ok(OutputFormat::Table));
    assert_eq!("json".parse::<OutputFormat>(), Ok(OutputFormat::Json));
    assert_eq!(
        "jsonpath=$.executions[0].status".parse::<OutputFormat>(),
        Ok(OutputFormat::JsonPath(vec![
            JsonPathToken::Field("executions".into()),
            JsonPathToken::Index(0),
            JsonPathToken::Field("status".into()),
        ]))
    );
    assert!("yaml".parse::<OutputFormat>().is_err());
    assert!("jsonpath=executions".parse::<OutputFormat>().is_err());
    assert!(parse_json_path("$.execution.id").is_ok());
}

#[test]
fn parses_host_token_rotation_with_an_explicit_credential_scope() {
    // Arrange
    let arguments = [
        "flektorctl",
        "host",
        "token",
        "set-accepted",
        "--credential-scope",
        "engine",
        "--current-token-env",
        "ENGINE_CURRENT",
        "--next-token-env",
        "ENGINE_NEXT",
        "--next-token-not-after",
        "2026-10-18T12:15:00Z",
        "--reason",
        "rotate engine bearer",
        "--expected-revision",
        "4",
    ];

    // Act
    let cli = Cli::try_parse_from(arguments).expect("CLI arguments");

    // Assert
    assert!(matches!(
        cli.command,
        CliCommand::Host {
            command: HostCommand::Token {
                command: HostTokenCommand::SetAccepted(args)
            }
        } if args.credential_scope == HostTokenScope::Engine
            && args.current_token_env.as_deref() == Some("ENGINE_CURRENT")
            && args.next_token_env.as_deref() == Some("ENGINE_NEXT")
    ));
}

#[test]
fn parses_host_worker_session_revocation() {
    // Arrange
    let arguments = [
        "flektorctl",
        "host",
        "token",
        "revoke-session",
        "--worker-id",
        "worker-1",
        "--session-id",
        "session-1",
        "--reason",
        "contain compromised credentials",
        "--expected-revision",
        "9",
    ];

    // Act
    let cli = Cli::try_parse_from(arguments).expect("CLI arguments");

    // Assert
    assert!(matches!(
        cli.command,
        CliCommand::Host {
            command: HostCommand::Token {
                command: HostTokenCommand::RevokeSession(args)
            }
        } if args.worker_id == "worker-1" && args.session_id == "session-1"
    ));
}

#[test]
fn parses_tenant_offboarding_preview_apply_and_receipt_commands() {
    let preview = Cli::try_parse_from([
        "flektorctl",
        "host",
        "organization",
        "offboard",
        "preview",
        "--organization",
        "acme",
        "--running",
        "wait",
        "--archive",
        "export",
    ])
    .expect("offboarding preview arguments");
    assert!(matches!(
        preview.command,
        CliCommand::Host {
            command: HostCommand::Organization {
                command: HostOrganizationCommand::Offboard {
                    command: HostOffboardCommand::Preview(args)
                }
            }
        } if args.organization == "acme"
            && args.running == HostOffboardingRunningPolicy::Wait
            && args.archive == HostOffboardingArchivePolicy::Export
    ));

    let apply = Cli::try_parse_from([
        "flektorctl",
        "host",
        "organization",
        "offboard",
        "apply",
        "--organization",
        "acme",
        "--preview-id",
        "off-1",
        "--preview-digest",
        "sha256:digest",
        "--running",
        "wait",
        "--wait-timeout-ms",
        "30000",
        "--reason",
        "close organization",
    ])
    .expect("offboarding apply arguments");
    assert!(matches!(
        apply.command,
        CliCommand::Host {
            command: HostCommand::Organization {
                command: HostOrganizationCommand::Offboard {
                    command: HostOffboardCommand::Apply(args)
                }
            }
        } if args.organization == "acme"
            && args.preview_id == "off-1"
            && args.wait_timeout_ms == Some(30_000)
    ));

    assert!(
        Cli::try_parse_from([
            "flektorctl",
            "host",
            "organization",
            "offboard",
            "receipt",
            "--organization",
            "acme",
            "off-1",
        ])
        .is_ok()
    );
}

#[test]
fn extracts_jsonpath_values_deterministically() {
    let value = json!({"executions": [{"status": "running"}]});
    let format = OutputFormat::JsonPath(vec![
        JsonPathToken::Field("executions".into()),
        JsonPathToken::Index(0),
        JsonPathToken::Field("status".into()),
    ]);

    let rendered = render(OutputPayload::Value(value), &format, false).expect("jsonpath");

    assert_eq!(rendered, "\"running\"");
}

#[test]
fn name_output_obeys_color_policy() {
    let value = json!({"execution": {"executionId": "execution-1"}, "status": "completed"});

    let plain = render(
        OutputPayload::Value(value.clone()),
        &OutputFormat::Name,
        false,
    )
    .expect("plain name output");
    let colored = render(OutputPayload::Value(value), &OutputFormat::Name, true)
        .expect("colored name output");

    assert!(!plain.contains('\u{1b}'));
    assert!(colored.contains("\u{1b}[32mcompleted\u{1b}[0m"));
}

#[test]
fn no_color_and_non_tty_disable_terminal_decoration() {
    // Arrange
    let tty_without_no_color = (true, false);
    let tty_with_no_color = (true, true);
    let non_tty_without_no_color = (false, false);

    // Act
    let actual = [
        tty_without_no_color,
        tty_with_no_color,
        non_tty_without_no_color,
    ]
    .map(|(is_terminal, no_color)| color_enabled(is_terminal, no_color));

    // Assert
    assert_eq!(actual, [true, false, false]);
}

#[test]
fn parses_global_no_color_option() {
    let cli = Cli::try_parse_from(["flektorctl", "--no-color", "info"]).expect("parse");

    assert!(cli.no_color);
}

#[test]
fn rejects_removed_sqlite_storage_and_parses_postgres_admin_commands() {
    // Arrange
    let removed_backend = [
        "flektorctl",
        "storage",
        "migrate",
        "sqlite",
        "--path",
        "state.sqlite",
    ];
    let status = [
        "flektorctl",
        "storage",
        "status",
        "postgres",
        "--connection-ref",
        "env:FLEKTOR_DATABASE_URL",
        "--schema",
        "flektor",
    ];

    // Act
    let removed_backend = Cli::try_parse_from(removed_backend);
    let status = Cli::try_parse_from(status).expect("parse PostgreSQL status");

    // Assert
    assert!(removed_backend.is_err());
    assert!(matches!(
        status.command,
        CliCommand::Storage {
            command: StorageCommand::Status {
                backend: StorageBackendCommand::Postgres(StoragePostgresArgs {
                    connection_ref,
                    schema,
                    ..
                })
            }
        } if connection_ref == "env:FLEKTOR_DATABASE_URL" && schema.as_deref() == Some("flektor")
    ));
}

#[test]
fn ephemeral_run_result_renders_terminal_status() {
    let value = json!({
        "execution": {"execution": {"executionId": "execution-1"}},
        "status": "succeeded",
        "result": {"answer": 42},
        "errorMessage": null,
    });

    assert_eq!(
        render(OutputPayload::Value(value), &OutputFormat::Name, false).expect("name output"),
        "EXECUTION_ID\tSTATUS\nexecution-1\tsucceeded"
    );
}

#[test]
fn canonical_digest_is_independent_of_object_insertion_order() {
    let first = json!({"b": 2, "a": 1});
    let second = json!({"a": 1, "b": 2});

    assert_eq!(
        digest_json(&first).expect("canonical digest"),
        digest_json(&second).expect("canonical digest")
    );
}

#[test]
fn parses_every_supported_operations_command() {
    let commands: &[&[&str]] = &[
        &["flektorctl", "context", "current"],
        &[
            "flektorctl",
            "context",
            "set",
            "engine",
            "--type",
            "grpc",
            "--endpoint",
            "http://127.0.0.1:50051",
        ],
        &["flektorctl", "workflow", "validate", "definition.json"],
        &[
            "flektorctl",
            "workflow",
            "validate",
            "definition.json",
            "--remote",
        ],
        &["flektorctl", "workflow", "register", "definition.json"],
        &["flektorctl", "snapshot", "export", "execution-1"],
        &["flektorctl", "snapshot", "verify", "snapshot.json"],
        &["flektorctl", "snapshot", "import", "snapshot.json"],
        &["flektorctl", "execution", "start", "definition.json"],
        &["flektorctl", "execution", "list"],
        &[
            "flektorctl",
            "execution",
            "query",
            "--limit",
            "20",
            "--cursor",
            "cursor-1",
        ],
        &["flektorctl", "execution", "count"],
        &["flektorctl", "execution", "get", "execution-1"],
        &[
            "flektorctl",
            "execution",
            "timeline",
            "execution-1",
            "--follow",
        ],
        &[
            "flektorctl",
            "execution",
            "journal",
            "execution-1",
            "--limit",
            "20",
        ],
        &["flektorctl", "execution", "watch", "execution-1"],
        &[
            "flektorctl",
            "execution",
            "pause",
            "execution-1",
            "--expected-revision",
            "1",
        ],
        &[
            "flektorctl",
            "execution",
            "retry",
            "execution-1",
            "--node",
            "charge-card",
            "--expected-revision",
            "1",
        ],
        &[
            "flektorctl",
            "execution",
            "migrate",
            "plan",
            "--execution-id",
            "execution-1",
            "--target-version",
            "2.0.0",
        ],
        &[
            "flektorctl",
            "execution",
            "migrate",
            "apply",
            "--execution-id",
            "execution-1",
            "--plan-digest",
            "sha256:plan",
            "--plan-expires-at",
            "2030-01-01T00:00:00Z",
            "--target-version",
            "2.0.0",
            "--expected-revision",
            "3",
        ],
        &[
            "flektorctl",
            "execution",
            "migrate",
            "receipt",
            "--migration-id",
            "migration-1",
        ],
        &[
            "flektorctl",
            "execution",
            "breakpoint",
            "resume",
            "execution-1",
            "--node",
            "wait",
            "--mode",
            "node",
            "--expected-revision",
            "1",
        ],
        &[
            "flektorctl",
            "execution",
            "reset",
            "execution-1",
            "--up-to-sequence",
            "2",
            "--dry-run",
        ],
        &[
            "flektorctl",
            "execution",
            "restart-as-new",
            "execution-1",
            "--dry-run",
            "--up-to-sequence",
            "2",
        ],
        &[
            "flektorctl",
            "execution",
            "signal",
            "execution-1",
            "--node",
            "wait",
        ],
        &[
            "flektorctl",
            "execution",
            "publish-event",
            "--event-name",
            "demo",
            "--correlation-key",
            "key",
        ],
        &[
            "flektorctl",
            "execution",
            "pending",
            "status",
            "execution-1",
        ],
        &[
            "flektorctl",
            "execution",
            "node-test",
            "--draft-id",
            "draft",
            "--node-id",
            "node",
        ],
        &["flektorctl", "execution", "export-replay", "execution-1"],
        &["flektorctl", "plugin", "list"],
        &["flektorctl", "plugin", "inspect", "plugin-path"],
        &[
            "flektorctl",
            "plugin",
            "install",
            "plugin.tar.zst",
            "--root",
            ".flektor/plugins",
        ],
        &[
            "flektorctl",
            "plugin",
            "run",
            ".flektor/plugins/example/1.0.0/x86_64-unknown-linux-gnu",
            "--operator",
            "EXAMPLE:RUN",
            "--input",
            "{}",
        ],
        &["flektorctl", "x", "get", "execution-1"],
        &["flektorctl", "host", "status"],
        &["flektorctl", "host", "receipt", "command-1"],
        &["flektorctl", "queue", "status", "execution-1"],
        &["flektorctl", "schedule", "get", "schedule-1"],
        &["flektorctl", "schedule", "list", "--limit", "20"],
        &[
            "flektorctl",
            "schedule",
            "create",
            "--schedule-id",
            "schedule-1",
            "--workflow-id",
            "invoice",
            "--workflow-version",
            "1.0.0",
            "--spec-file",
            "schedule.json",
        ],
        &[
            "flektorctl",
            "schedule",
            "pause",
            "schedule-1",
            "--expected-revision",
            "4",
        ],
        &["flektorctl", "info"],
        &["flektorctl", "run", "definition.json"],
        &["flektorctl", "list", "executions"],
        &["flektorctl", "get", "info"],
        &["flektorctl", "get", "execution", "execution-1"],
        &["flektorctl", "get", "timeline", "execution-1"],
        &["flektorctl", "get", "receipt", "execution-1", "command-1"],
        &[
            "flektorctl",
            "control",
            "execution-1",
            "pause",
            "--expected-revision",
            "1",
        ],
        &["flektorctl", "register", "definition.json"],
        &[
            "flektorctl",
            "dev",
            "--watch",
            "workflows",
            "--data-dir",
            "data",
        ],
    ];

    for command in commands {
        assert!(
            Cli::try_parse_from(*command).is_ok(),
            "failed to parse {command:?}"
        );
    }
    assert!(Cli::try_parse_from(["flektorctl", "control", "execution-1", "restart"]).is_err());
}

#[test]
fn default_cli_rejects_internal_diagnostics_commands() {
    // Arrange
    let commands: &[&[&str]] = &[
        &["flektorctl", "doctor", "scan", "store"],
        &[
            "flektorctl",
            "inspect",
            "sql",
            "SELECT * FROM sys_executions",
            "--snapshot",
            "snapshot.json",
        ],
    ];

    // Act
    let parsed = commands.iter().map(|command| Cli::try_parse_from(*command));

    // Assert
    assert!(parsed.into_iter().all(|result| result.is_err()));
}

#[test]
fn remote_endpoints_require_tokens_outside_loopback() {
    assert!(require_remote_auth("http://127.0.0.1:50051", None).is_ok());
    assert!(require_remote_auth("https://[::1]:50051", None).is_ok());
    assert!(require_remote_auth("https://engine.example:50051", None).is_err());
    assert!(require_remote_auth("https://engine.example:50051", Some("secret")).is_ok());
}

#[test]
fn migration_apply_requires_revision_and_receipt_accepts_command_recovery() {
    // Arrange
    let apply_without_revision = [
        "flektorctl",
        "execution",
        "migrate",
        "apply",
        "--execution-id",
        "execution-1",
        "--plan-digest",
        "sha256:plan",
        "--plan-expires-at",
        "2026-10-24T12:00:00Z",
        "--target-version",
        "2.0.0",
    ];
    let receipt_by_command = [
        "flektorctl",
        "execution",
        "migrate",
        "receipt",
        "--execution-id",
        "execution-1",
        "--command-id",
        "migration-1",
    ];

    // Act
    let missing_revision = Cli::try_parse_from(apply_without_revision);
    let recovery = Cli::try_parse_from(receipt_by_command);

    // Assert
    assert!(missing_revision.is_err());
    assert!(recovery.is_ok());
}

#[test]
fn operational_commands_reject_local_context_before_connecting_to_a_store() {
    // Arrange
    let context = ResolvedContext {
        kind: TargetKind::Local,
        endpoint: "http://127.0.0.1:50051".into(),
        token: Some("local-token".into()),
        organization: "test-org".into(),
        project: "default".into(),
        environment: "default".into(),
        run_id: "run-0".into(),
        data_dir: None,
        endpoint_was_explicit: false,
    };

    // Act
    let result = require_operational_remote(&context);

    // Assert
    assert!(matches!(result, Err(OperationError::Usage(_))));
}

#[test]
fn operational_commands_require_a_token_even_for_explicit_loopback() {
    // Arrange
    let context = ResolvedContext {
        kind: TargetKind::Grpc,
        endpoint: "http://127.0.0.1:50051".into(),
        token: None,
        organization: "test-org".into(),
        project: "default".into(),
        environment: "default".into(),
        run_id: "run-0".into(),
        data_dir: None,
        endpoint_was_explicit: true,
    };

    // Act
    let result = require_operational_remote(&context);

    // Assert
    assert!(matches!(result, Err(OperationError::Unauthorized)));
}

#[tokio::test]
async fn dev_watcher_scans_nested_json_workflows_only() {
    // Arrange
    let root = EnvTempDir().join(format!("flektorctl-dev-test-{}", Uuid::new_v4()));
    let nested = root.join("nested");
    fs::create_dir_all(&nested).expect("watch root");
    fs::write(root.join("workflow.json"), b"{}").expect("json workflow");
    fs::write(nested.join("workflow.JSON"), b"{}").expect("uppercase extension");
    fs::write(nested.join("notes.txt"), b"ignored").expect("non-json file");

    // Act
    let files = scan_workflow_files(&root).await.expect("scan workflows");

    // Assert
    assert_eq!(files.len(), 1);
    assert!(files.contains_key(&root.join("workflow.json")));
    fs::remove_dir_all(root).expect("cleanup watch root");
}

#[tokio::test]
async fn dev_watcher_skips_invalid_workflows_before_registration() {
    // Arrange
    let root = EnvTempDir().join(format!("flektorctl-invalid-workflow-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).expect("watch root");
    let workflow = root.join("invalid.json");
    fs::write(&workflow, b"{}").expect("invalid workflow");
    let context = ResolvedContext {
        kind: TargetKind::Local,
        endpoint: "http://127.0.0.1:50051".into(),
        token: None,
        organization: "test-org".into(),
        project: "default".into(),
        environment: "default".into(),
        run_id: "run-0".into(),
        data_dir: None,
        endpoint_was_explicit: false,
    };

    // Act
    let registered = register_changed_workflow(None, &context, &workflow)
        .await
        .expect("invalid workflows are skipped");

    // Assert
    assert!(!registered);
    fs::remove_dir_all(root).expect("cleanup watch root");
}
