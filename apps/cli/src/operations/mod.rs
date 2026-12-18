use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::env::var_os as EnvVarOs;
use std::fs;
use std::io::Error as IoError;
use std::io::IsTerminal;
use std::io::stdout as IoStdout;
use std::net::IpAddr as NetIpAddr;
use std::path::Path as PathPath;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};
use thiserror::Error;
use tokio::fs::read_dir as FsReadDir;
use tokio::signal::ctrl_c as SignalCtrlC;
use tokio::time::interval as TimeInterval;
use uuid::Uuid;

use chrono::{DateTime, Utc};
use flektor_contracts::configuration::RuntimeConfigSnapshot;
use flektor_contracts::domain::utils::{CanonicalJsonError, Component};
use flektor_contracts::ports::{EgressPolicy, SecretProvider, SecretRef, SecretString};
use flektor_decision_table::DecisionTableCoverageError;
use flektor_host::protocol_impl::flektor_admin_v1 as admin_pb;
use flektor_host::protocol_impl::flektor_control_v1 as control_pb;
use flektor_host::protocol_impl::flektor_control_v1::{ScheduleStatus, Scope};
use flektor_host::secrets::file::FileSecretProvider;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_sdk::host::{HostDurabilityOptions, HostStorage};

use crate::admin_client::{
    HostAdminClient, HostAdminClientError, OffboardOrganizationOptions, SetAcceptedTokensOptions,
    SetBuildStateOptions, SetRolloutPolicyOptions, SetTenantQuotaOptions, new_command_id,
};
use crate::client::{
    ControlClient, ControlClientError, ScheduleStateAction, UpdateScheduleOptions,
};
use crate::commands::components::{ComponentCommand, execute as execute_components};
use crate::commands::context_cmd::{ContextCommand, execute as execute_context};
use crate::commands::execution::{
    BatchCommand, BreakpointCommand, ExecutionCommand, MigrationCommand, PendingCommand,
    execute_remote,
};
use crate::commands::plugin::{PluginCommand, execute as execute_plugin};
use crate::commands::snapshot::{
    SnapshotCommand, import as import_snapshot, verify as verify_snapshot,
};
use crate::commands::workflow;
use crate::commands::workflow::{
    WorkflowCommand, check_replay as check_replay_workflow, diff as diff_workflow,
    digest as digest_workflow, explain as explain_workflow,
};
use crate::context::{self, ContextOverrides, ResolvedContext, TargetKind};
use crate::host_error::{CliExitCode, HostRpcFailure};
use crate::local::LocalHostProcess;
use crate::output::{self, OutputPayload};
pub use crate::output::{JsonPathToken, OutputFormat};

#[derive(Clone, Debug, Parser)]
#[command(
    name = "flektorctl",
    version,
    about = "Operate Flektor executions over ControlService"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: CliCommand,
    #[arg(long, global = true)]
    pub endpoint: Option<String>,
    #[arg(long, global = true)]
    pub token: Option<String>,
    #[arg(long, global = true)]
    pub context: Option<String>,
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[arg(long, global = true)]
    pub project: Option<String>,
    #[arg(long, global = true)]
    pub environment: Option<String>,
    #[arg(long, global = true, help = "Organization scope")]
    pub organization: Option<String>,
    #[arg(long, global = true)]
    pub run_id: Option<String>,
    #[arg(long, global = true)]
    pub data_dir: Option<PathBuf>,
    #[arg(long, global = true, default_value = "name")]
    pub output: OutputFormat,
    #[arg(long, global = true)]
    pub no_color: bool,
}

#[derive(Clone, Debug, Subcommand)]
pub enum CliCommand {
    Context {
        #[command(subcommand)]
        command: ContextCommand,
    },
    Workflow {
        #[command(subcommand)]
        command: WorkflowCommand,
    },
    #[command(visible_alias = "x")]
    Execution {
        #[command(subcommand)]
        command: ExecutionCommand,
    },
    Host {
        #[command(subcommand)]
        command: HostCommand,
    },
    Storage {
        #[command(subcommand)]
        command: StorageCommand,
    },
    Worker {
        #[command(subcommand)]
        command: WorkerCommand,
    },
    Queue {
        #[command(subcommand)]
        command: QueueCommand,
    },
    Schedule {
        #[command(subcommand)]
        command: ScheduleCommand,
    },
    Info,
    Run(RunArgs),
    List {
        #[command(subcommand)]
        command: ListCommand,
    },
    Get {
        #[command(subcommand)]
        command: GetCommand,
    },
    Control(ControlArgs),
    Register(RegisterArgs),
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
    Plugin {
        #[command(subcommand)]
        command: PluginCommand,
    },
    Components {
        #[command(subcommand)]
        command: ComponentCommand,
    },
    Dev(DevArgs),
}

#[derive(Clone, Debug, Args)]
pub struct RunArgs {
    pub definition_file: PathBuf,
    #[arg(long)]
    pub input: Option<String>,
    #[arg(long)]
    pub id: Option<String>,
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum ListCommand {
    Executions {
        #[arg(long, default_value_t = 50)]
        limit: u32,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long)]
        workflow_id: Option<String>,
        #[arg(long = "status")]
        statuses: Vec<String>,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum GetCommand {
    Info,
    Execution {
        execution_id: String,
    },
    Timeline {
        execution_id: String,
        #[arg(long)]
        reverse: bool,
    },
    Receipt {
        execution_id: String,
        command_id: String,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostCommand {
    #[command(
        after_help = "Examples:\n  flektorctl host status --admin-endpoint https://host.example"
    )]
    Status(HostAdminConnectionArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host pause --admin-endpoint https://host.example --expected-revision 7 --reason maintenance"
    )]
    Pause(HostAdminMutationArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host resume --admin-endpoint https://host.example --expected-revision 8 --reason recovered"
    )]
    Resume(HostAdminMutationArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host drain --admin-endpoint https://host.example --expected-revision 8 --reason maintenance --deadline-ms 30000"
    )]
    Drain(HostAdminDrainArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host usage --organization acme --window 24h --admin-endpoint https://host.example"
    )]
    Usage(HostUsageArgs),
    Organization {
        #[command(subcommand)]
        command: HostOrganizationCommand,
    },
    Quota {
        #[command(subcommand)]
        command: HostQuotaCommand,
    },
    Token {
        #[command(subcommand)]
        command: HostTokenCommand,
    },
    Egress {
        #[command(subcommand)]
        command: HostEgressCommand,
    },
    Operators {
        #[command(subcommand)]
        command: HostOperatorCommand,
    },
    Config {
        #[command(subcommand)]
        command: HostConfigCommand,
    },
    Ingress {
        #[command(subcommand)]
        command: HostIngressCommand,
    },
    Deployment {
        #[command(subcommand)]
        command: HostDeploymentCommand,
    },
    #[command(
        after_help = "Examples:\n  flektorctl host receipt command-001 --admin-endpoint https://host.example"
    )]
    Receipt(HostAdminReceiptArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum StorageCommand {
    Migrate {
        #[command(subcommand)]
        backend: StorageBackendCommand,
    },
    Status {
        #[command(subcommand)]
        backend: StorageBackendCommand,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum StorageBackendCommand {
    Postgres(StoragePostgresArgs),
}

#[derive(Clone, Debug, Args)]
pub struct StoragePostgresArgs {
    #[arg(long = "connection-ref")]
    pub connection_ref: String,
    #[arg(long)]
    pub schema: Option<String>,
    #[arg(long)]
    pub secrets_dir: Option<PathBuf>,
}

impl StorageCommand {
    async fn execute(self) -> Result<Value, OperationError> {
        let (backend, migrate) = match self {
            Self::Migrate { backend } => (backend, true),
            Self::Status { backend } => (backend, false),
        };
        let resolved_secret = match &backend {
            StorageBackendCommand::Postgres(args) => args.resolve_file_secret().await?,
        };
        let resolver = resolved_secret
            .as_ref()
            .map(|secret| secret as &dyn SecretHandleResolver);
        let durability = backend.into_durability();
        let value = if migrate {
            serde_json::to_value(
                HostStorage::migrate(&durability, resolver)
                    .await
                    .map_err(|error| OperationError::Message(error.to_string()))?,
            )
        } else {
            serde_json::to_value(
                HostStorage::status(&durability, resolver)
                    .await
                    .map_err(|error| OperationError::Message(error.to_string()))?,
            )
        };
        value.map_err(|_| OperationError::Internal)
    }
}

impl StorageBackendCommand {
    fn into_durability(self) -> HostDurabilityOptions {
        match self {
            Self::Postgres(args) => HostDurabilityOptions::Postgres {
                connection: SecretRef::new(args.connection_ref),
                schema: args.schema,
            },
        }
    }
}

impl StoragePostgresArgs {
    async fn resolve_file_secret(&self) -> Result<Option<ResolvedStorageSecret>, OperationError> {
        let Some(name) = self.connection_ref.strip_prefix("file:") else {
            return Ok(None);
        };
        let Some(root) = self.secrets_dir.as_ref() else {
            return Err(OperationError::Usage(
                "PostgreSQL file references require --secrets-dir",
            ));
        };
        let secret = FileSecretProvider::new(root)
            .resolve(name)
            .await
            .map_err(|_| {
                OperationError::Message("PostgreSQL file secret could not be resolved".into())
            })?;
        Ok(Some(ResolvedStorageSecret {
            handle: self.connection_ref.clone(),
            secret,
        }))
    }
}

struct ResolvedStorageSecret {
    handle: String,
    secret: SecretString,
}

impl SecretHandleResolver for ResolvedStorageSecret {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != self.handle {
            return Err(OperatorError::new(
                "secret.not_found",
                "secret is unavailable",
            ));
        }
        Ok(self.secret.expose().as_bytes().to_vec())
    }
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminReceiptArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    pub command_id: String,
    #[arg(long)]
    pub organization: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostDeploymentCommand {
    #[command(
        after_help = "Examples:\n  flektorctl host deployment list --organization-id acme --project-id billing --environment production --output table\n  flektorctl host deployment list --organization-id acme --project-id billing --environment production --page-token eyJ..."
    )]
    List(HostDeploymentListArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host deployment get --organization-id acme --project-id billing --environment production --deployment invoices"
    )]
    Get(HostDeploymentGetArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host deployment set-state --organization-id acme --project-id billing --environment production --deployment invoices --build-id build-42 --state draining --expected-revision 9 --reason replace-build"
    )]
    SetState(HostDeploymentSetStateArgs),
    #[command(
        after_help = "Examples:\n  flektorctl host deployment set-rollout --organization-id acme --project-id billing --environment production --workflow-id invoices --policy-file rollout.json --expected-revision 9 --reason promote-canary"
    )]
    SetRollout(HostDeploymentSetRolloutArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentGetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization_id: String,
    #[arg(long)]
    pub project_id: String,
    #[arg(long)]
    pub environment: String,
    #[arg(long)]
    pub deployment: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization_id: String,
    #[arg(long)]
    pub project_id: String,
    #[arg(long)]
    pub environment: String,
    #[arg(long, default_value_t = 100)]
    pub limit: u32,
    #[arg(long)]
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentSetStateArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    #[arg(long)]
    pub organization_id: String,
    #[arg(long)]
    pub project_id: String,
    #[arg(long)]
    pub environment: String,
    #[arg(long)]
    pub deployment: String,
    #[arg(long)]
    pub build_id: String,
    #[arg(long, value_enum)]
    pub state: HostDeploymentBuildState,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentSetRolloutArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    #[arg(long)]
    pub organization_id: String,
    #[arg(long)]
    pub project_id: String,
    #[arg(long)]
    pub environment: String,
    #[arg(long)]
    pub workflow_id: String,
    #[arg(long)]
    pub policy_file: PathBuf,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HostDeploymentBuildState {
    Ready,
    Draining,
    Retired,
}

impl HostDeploymentBuildState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Retired => "retired",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum QuarantineExpectedState {
    Quarantined,
    Failed,
}

impl QuarantineExpectedState {
    fn to_proto(self) -> admin_pb::QuarantineState {
        match self {
            Self::Quarantined => admin_pb::QuarantineState::Quarantined,
            Self::Failed => admin_pb::QuarantineState::Failed,
        }
    }
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostIngressCommand {
    ReprocessQuarantined(HostIngressReprocessArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostIngressReprocessArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub tenant_id: String,
    #[arg(long = "quarantine-id", required = true, num_args = 1..=100)]
    pub quarantine_ids: Vec<String>,
    #[arg(long, value_enum, default_value_t = QuarantineExpectedState::Quarantined)]
    pub expected_state: QuarantineExpectedState,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum WorkerCommand {
    #[command(after_help = "Examples:\n  flektorctl worker list --page-size 50 --output table")]
    List(WorkerListArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum QueueCommand {
    #[command(after_help = "Examples:\n  flektorctl queue status exec-123 --output json")]
    Status { execution_id: String },
}

#[derive(Clone, Debug, Subcommand)]
pub enum ScheduleCommand {
    #[command(
        after_help = "Examples:\n  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version 1.0.0 --spec-file schedule.json --command-id schedule-create-1\n  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-create-2"
    )]
    Create(ScheduleCreateArgs),
    #[command(after_help = "Examples:\n  flektorctl schedule get nightly --output json")]
    Get { schedule_id: String },
    #[command(
        after_help = "Examples:\n  flektorctl schedule receipt nightly --command-id schedule-create-1 --kind write --output json"
    )]
    Receipt(ScheduleReceiptArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule list --status active --limit 50 --output table"
    )]
    List(ScheduleListArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version 1.0.1 --spec-file schedule.json --command-id schedule-update-1\n  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-update-2"
    )]
    Update(ScheduleUpdateArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule pause nightly --expected-revision 4 --command-id schedule-pause-1"
    )]
    Pause(ScheduleMutationArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule resume nightly --expected-revision 5 --command-id schedule-resume-1\n  flektorctl schedule resume nightly --expected-revision 5 --catch-up-count 10 --command-id schedule-resume-2"
    )]
    Resume(ScheduleResumeArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule delete nightly --expected-revision 5 --command-id schedule-delete-1"
    )]
    Delete(ScheduleMutationArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule trigger nightly --trigger-id manual-1 --expected-revision 5 --command-id schedule-trigger-1"
    )]
    Trigger(ScheduleTriggerArgs),
    #[command(
        after_help = "Examples:\n  flektorctl schedule backfill nightly --from 2026-10-01T00:00:00Z --to 2026-10-08T00:00:00Z --max-occurrences 100 --expected-revision 5 --command-id schedule-backfill-1"
    )]
    Backfill(ScheduleBackfillArgs),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ScheduleStatusFilter {
    Active,
    Paused,
    Deleted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ScheduleReceiptKind {
    Write,
    Occurrences,
}

impl ScheduleReceiptKind {
    fn as_proto(self) -> control_pb::ScheduleReceiptKind {
        match self {
            Self::Write => control_pb::ScheduleReceiptKind::Write,
            Self::Occurrences => control_pb::ScheduleReceiptKind::Occurrences,
        }
    }
}

impl ScheduleStatusFilter {
    fn as_proto(self) -> i32 {
        match self {
            Self::Active => ScheduleStatus::Active as i32,
            Self::Paused => ScheduleStatus::Paused as i32,
            Self::Deleted => ScheduleStatus::Deleted as i32,
        }
    }
}

fn schedule_target(
    version: Option<String>,
    version_tag: Option<String>,
) -> Result<control_pb::ScheduleTarget, OperationError> {
    let selector = match (version, version_tag) {
        (Some(version), None) => control_pb::schedule_target::Selector::Version(version),
        (None, Some(version_tag)) => control_pb::schedule_target::Selector::VersionTag(version_tag),
        _ => {
            return Err(OperationError::Usage(
                "specify exactly one of --workflow-version or --workflow-version-tag",
            ));
        }
    };
    Ok(control_pb::ScheduleTarget {
        selector: Some(selector),
    })
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleCreateArgs {
    #[arg(long)]
    pub schedule_id: String,
    #[arg(long)]
    pub workflow_id: String,
    #[arg(
        long,
        required_unless_present = "workflow_version_tag",
        conflicts_with = "workflow_version_tag"
    )]
    pub workflow_version: Option<String>,
    #[arg(
        long,
        required_unless_present = "workflow_version",
        conflicts_with = "workflow_version"
    )]
    pub workflow_version_tag: Option<String>,
    #[arg(long)]
    pub spec_file: PathBuf,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleReceiptArgs {
    pub schedule_id: String,
    #[arg(long, required = true)]
    pub command_id: String,
    #[arg(long, value_enum, required = true)]
    pub kind: ScheduleReceiptKind,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleListArgs {
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    #[arg(long)]
    pub cursor: Option<String>,
    #[arg(long, value_enum)]
    pub status: Option<ScheduleStatusFilter>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleUpdateArgs {
    pub schedule_id: String,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub workflow_id: String,
    #[arg(
        long,
        required_unless_present = "workflow_version_tag",
        conflicts_with = "workflow_version_tag"
    )]
    pub workflow_version: Option<String>,
    #[arg(
        long,
        required_unless_present = "workflow_version",
        conflicts_with = "workflow_version"
    )]
    pub workflow_version_tag: Option<String>,
    #[arg(long)]
    pub spec_file: PathBuf,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleMutationArgs {
    pub schedule_id: String,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleResumeArgs {
    pub schedule_id: String,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long)]
    pub catch_up_count: Option<u32>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleTriggerArgs {
    pub schedule_id: String,
    #[arg(long)]
    pub trigger_id: String,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleBackfillArgs {
    pub schedule_id: String,
    #[arg(long)]
    pub from: String,
    #[arg(long)]
    pub to: String,
    #[arg(long, default_value_t = 100)]
    pub max_occurrences: u32,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct WorkerListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long, default_value_t = 100)]
    pub page_size: u32,
    #[arg(long)]
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostEgressCommand {
    Apply(HostEgressApplyArgs),
    Get(HostEgressGetArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOperatorCommand {
    Allow(HostOperatorAllowArgs),
    List(HostOperatorListArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostOperatorAllowArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    #[arg(long)]
    pub operators_file: PathBuf,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostOperatorListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostEgressGetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostEgressApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: Option<String>,
    #[arg(long)]
    pub policy_file: PathBuf,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HostTokenScope {
    Admin,
    Engine,
}

impl HostTokenScope {
    fn to_proto(self) -> admin_pb::CredentialTokenScope {
        match self {
            Self::Admin => admin_pb::CredentialTokenScope::Admin,
            Self::Engine => admin_pb::CredentialTokenScope::Engine,
        }
    }

    fn current_token_env(self) -> &'static str {
        match self {
            Self::Admin => "FLEKTOR_ADMIN_AUTH_TOKEN",
            Self::Engine => "FLEKTOR_ENGINE_AUTH_TOKEN",
        }
    }

    fn status_revision_field(self) -> &'static str {
        match self {
            Self::Admin => "acceptedTokensRevision",
            Self::Engine => "engineAcceptedTokensRevision",
        }
    }
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostTokenCommand {
    SetAccepted(HostTokenSetAcceptedArgs),
    RevokeSession(HostTokenRevokeSessionArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostTokenRevokeSessionArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub worker_id: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Debug, Args)]
pub struct HostTokenSetAcceptedArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long, value_enum, default_value_t = HostTokenScope::Admin)]
    pub credential_scope: HostTokenScope,
    #[arg(long)]
    pub current_token_env: Option<String>,
    #[arg(long)]
    pub next_token_env: Option<String>,
    #[arg(long)]
    pub next_token_not_after: Option<DateTime<Utc>>,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostConfigCommand {
    Apply(HostConfigApplyArgs),
    Status,
    Rollback(HostConfigRollbackArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostConfigApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    pub snapshot_file: PathBuf,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostConfigRollbackArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    pub revision: String,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminConnectionArgs {
    #[arg(long)]
    pub admin_endpoint: Option<String>,
    #[arg(long)]
    pub admin_token: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum HostUsageWindow {
    #[value(name = "1h")]
    Hour,
    #[default]
    #[value(name = "24h")]
    Day,
    #[value(name = "7d")]
    Week,
    #[value(name = "30d")]
    Month,
}

impl HostUsageWindow {
    fn as_proto(self) -> &'static str {
        match self {
            Self::Hour => "PT1H",
            Self::Day => "PT24H",
            Self::Week => "P7D",
            Self::Month => "P30D",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct HostUsageArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    #[arg(long, value_enum, default_value_t = HostUsageWindow::Day)]
    pub window: HostUsageWindow,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOrganizationCommand {
    Offboard {
        #[command(subcommand)]
        command: HostOffboardCommand,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOffboardCommand {
    Preview(HostOffboardingPreviewArgs),
    Apply(HostOffboardingApplyArgs),
    Receipt(HostOffboardingReceiptArgs),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HostOffboardingRunningPolicy {
    Cancel,
    Wait,
}

impl HostOffboardingRunningPolicy {
    fn as_str(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Wait => "wait",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum HostOffboardingArchivePolicy {
    Export,
    Purge,
}

impl HostOffboardingArchivePolicy {
    fn as_str(self) -> &'static str {
        match self {
            Self::Export => "export",
            Self::Purge => "purge",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct HostOffboardingPreviewArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    #[arg(long, value_enum, default_value_t = HostOffboardingRunningPolicy::Cancel)]
    pub running: HostOffboardingRunningPolicy,
    #[arg(long, value_enum, default_value_t = HostOffboardingArchivePolicy::Export)]
    pub archive: HostOffboardingArchivePolicy,
}

#[derive(Clone, Debug, Args)]
pub struct HostOffboardingApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    #[arg(long)]
    pub preview_id: String,
    #[arg(long)]
    pub preview_digest: String,
    #[arg(long, value_enum, default_value_t = HostOffboardingRunningPolicy::Cancel)]
    pub running: HostOffboardingRunningPolicy,
    #[arg(long, value_enum, default_value_t = HostOffboardingArchivePolicy::Export)]
    pub archive: HostOffboardingArchivePolicy,
    #[arg(long)]
    pub wait_timeout_ms: Option<u64>,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Debug, Args)]
pub struct HostOffboardingReceiptArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    pub preview_id: String,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostQuotaCommand {
    Set(HostQuotaSetArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostQuotaSetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub organization: String,
    #[arg(long)]
    pub max_concurrent_executions: Option<u32>,
    #[arg(long)]
    pub max_starts_per_minute: Option<u32>,
    #[arg(long)]
    pub max_concurrent_activations: Option<u32>,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: u64,
}

impl HostAdminConnectionArgs {
    fn is_configured(&self) -> bool {
        self.admin_endpoint.is_some()
            || self.admin_token.is_some()
            || EnvVarOs("FLEKTOR_ADMIN_ENDPOINT").is_some()
            || EnvVarOs("FLEKTOR_ADMIN_AUTH_TOKEN").is_some()
    }
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminMutationArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    #[arg(long)]
    pub reason: String,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminDrainArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    #[arg(long, default_value_t = 30_000)]
    pub deadline_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ControlAction {
    Pause,
    Resume,
    Cancel,
    Terminate,
}

#[derive(Clone, Debug, Args)]
pub struct ControlArgs {
    pub execution_id: String,
    pub action: ControlAction,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum DefinitionKind {
    Graph,
    Code,
}

#[derive(Clone, Debug, Args)]
pub struct RegisterArgs {
    pub definition_file: PathBuf,
    #[arg(long, value_enum, default_value_t = DefinitionKind::Graph)]
    pub kind: DefinitionKind,
    #[arg(long)]
    pub workflow_id: Option<String>,
    #[arg(long)]
    pub version: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct DevArgs {
    #[arg(long, default_value = "127.0.0.1:50051")]
    pub grpc_bind: String,
    #[arg(long, default_value = "127.0.0.1:3000")]
    pub http_bind: String,
    #[arg(long)]
    pub watch: Option<PathBuf>,
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
}

impl DevArgs {
    async fn execute(self, scope: Scope) -> Result<Value, OperationError> {
        let process = LocalHostProcess::spawn_with_options(
            &self.grpc_bind,
            &self.http_bind,
            &scope.organization,
        )
        .await?;
        let endpoint = process.endpoint().to_owned();
        let http_endpoint = process.http_endpoint().to_owned();
        eprintln!("flektor dev listening on {endpoint} and {http_endpoint}; press Ctrl-C to stop");
        if let Some(watch) = self.watch {
            let context = ResolvedContext {
                kind: TargetKind::Local,
                endpoint: endpoint.clone(),
                token: Some(process.token().to_owned()),
                organization: scope.organization,
                project: scope.project,
                environment: scope.environment,
                run_id: "run-0".into(),
                data_dir: self.data_dir,
                endpoint_was_explicit: false,
            };
            let mut client = ControlClient::connect(process.endpoint(), Some(process.token()))
                .await
                .map_err(OperationError::from)?;
            let watch_result = watch_workflows(&watch, &mut client, &context).await;
            let shutdown_result = process.shutdown().await;
            return match (watch_result, shutdown_result) {
                (Ok(watch), Ok(())) => Ok(json!({
                    "status": "stopped",
                    "endpoint": endpoint,
                    "httpEndpoint": http_endpoint,
                    "watch": watch,
                })),
                (Err(error), Ok(())) => Err(error),
                (Ok(_), Err(error)) => Err(error),
                (Err(_error), Err(_shutdown_error)) => Err(OperationError::Message(format!(
                    "{error}; local host cleanup failed: {shutdown_error}",
                    error = "<redacted>",
                    shutdown_error = "<redacted>"
                ))),
            };
        }
        process.wait_until_interrupted().await?;
        Ok(json!({
            "status": "stopped",
            "endpoint": endpoint,
            "httpEndpoint": http_endpoint,
        }))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct WorkflowFileState {
    length: u64,
    modified: Option<SystemTime>,
}

async fn watch_workflows(
    root: &PathPath,
    client: &mut ControlClient,
    context: &ResolvedContext,
) -> Result<Value, OperationError> {
    let mut previous = BTreeMap::new();
    let mut pending = BTreeMap::new();
    let mut registered = 0u64;
    let mut invalid = 0u64;
    let mut poll = TimeInterval(Duration::from_millis(50));
    let ctrl_c = SignalCtrlC();
    tokio::pin!(ctrl_c);
    loop {
        tokio::select! {
            result = &mut ctrl_c => {
                result.map_err(|_error| OperationError::Message(format!("could not wait for shutdown signal: {error}", error = "<redacted>")))?;
                break;
            }
            _ = poll.tick() => {
                let current = scan_workflow_files(root).await?;
                let now = Instant::now();
                for (path, state) in &current {
                    if previous.get(path) != Some(state) {
                        pending.insert(path.clone(), now);
                    }
                }
                previous = current;
                let due = pending
                    .iter()
                    .filter(|(_, changed_at)| now.duration_since(**changed_at) >= Duration::from_millis(250))
                    .map(|(path, _)| path.clone())
                    .collect::<Vec<_>>();
                for path in due {
                    pending.remove(&path);
                    match register_changed_workflow(Some(&mut *client), context, &path).await {
                        Ok(true) => registered += 1,
                        Ok(false) => invalid += 1,
                        Err(error) => eprintln!("workflow {} was not registered: {error}", path.display()),
                    }
                }
            }
        }
    }
    Ok(json!({
        "registered": registered,
        "invalid": invalid,
    }))
}

async fn register_changed_workflow(
    client: Option<&mut ControlClient>,
    context: &ResolvedContext,
    path: &PathPath,
) -> Result<bool, OperationError> {
    let validation = workflow::validate(
        None,
        context,
        path,
        false,
        workflow::WorkflowValidationLevel::Structural,
    )
    .await?;
    if validation.get("valid") != Some(&Value::Bool(true)) {
        eprintln!(
            "workflow {} is invalid; skipping registration",
            path.display()
        );
        return Ok(false);
    }
    let client = client.ok_or_else(|| {
        OperationError::Message("workflow registration requires a control client".into())
    })?;
    register(
        client,
        scope(context),
        RegisterArgs {
            definition_file: path.to_path_buf(),
            kind: DefinitionKind::Graph,
            workflow_id: None,
            version: None,
        },
    )
    .await?;
    eprintln!("registered workflow {}", path.display());
    Ok(true)
}

async fn scan_workflow_files(
    root: &PathPath,
) -> Result<BTreeMap<PathBuf, WorkflowFileState>, OperationError> {
    let mut directories = vec![root.to_path_buf()];
    let mut files = BTreeMap::new();
    while let Some(directory) = directories.pop() {
        let mut entries = FsReadDir(&directory)
            .await
            .map_err(|source| OperationError::Io {
                path: directory.clone(),
                source,
            })?;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|source| OperationError::Io {
                path: directory.clone(),
                source,
            })?
        {
            let path = entry.path();
            let file_type = entry
                .file_type()
                .await
                .map_err(|source| OperationError::Io {
                    path: path.clone(),
                    source,
                })?;
            if file_type.is_dir() {
                directories.push(path);
            } else if file_type.is_file()
                && path
                    .extension()
                    .is_some_and(|extension| extension == "json")
            {
                let metadata = entry
                    .metadata()
                    .await
                    .map_err(|source| OperationError::Io {
                        path: path.clone(),
                        source,
                    })?;
                files.insert(
                    path,
                    WorkflowFileState {
                        length: metadata.len(),
                        modified: metadata.modified().ok(),
                    },
                );
            }
        }
    }
    Ok(files)
}

#[derive(Debug, Error)]
pub enum OperationError {
    #[error("{0}")]
    Usage(&'static str),
    #[error("<redacted>")]
    Message(String),
    #[error("I/O failed for {path}: <redacted>")]
    Io {
        path: PathBuf,
        #[source]
        source: IoError,
    },
    #[error("invalid JSON in {path}: <redacted>")]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("{}", failure.safe_message())]
    HostRpc { failure: Box<HostRpcFailure> },
    #[error("Host connection is unavailable; verify the endpoint and retry")]
    HostUnavailable,
    #[error("the Host did not accept the configured credentials")]
    Unauthorized,
    #[error("the CLI could not process the Host response")]
    Internal,
    #[error("workflow definition is outside the canonical JSON profile")]
    InvalidWorkflowDigest,
    #[error(transparent)]
    DecisionTableCoverage { source: DecisionTableCoverageError },
    #[error("component bytes are unavailable from the selected sources")]
    ComponentUnavailable,
    #[error("component registry trust verification failed")]
    ComponentTrust,
    #[error("component metadata is incompatible with the project or target")]
    ComponentIncompatible,
    #[error("component project, lock, or cache validation failed")]
    ComponentInvalid,
    #[error("JSONPath did not match a value")]
    JsonPathNotFound,
}

impl OperationError {
    pub fn exit_code(&self) -> CliExitCode {
        match self {
            Self::Usage(_)
            | Self::Message(_)
            | Self::Io { .. }
            | Self::Json { .. }
            | Self::ComponentIncompatible
            | Self::ComponentInvalid
            | Self::InvalidWorkflowDigest
            | Self::DecisionTableCoverage { .. }
            | Self::JsonPathNotFound => CliExitCode::Usage,
            Self::ComponentUnavailable => CliExitCode::Unavailable,
            Self::ComponentTrust => CliExitCode::Conflict,
            Self::HostRpc { failure } => failure.exit_code(failure.is_mutation()),
            Self::HostUnavailable => CliExitCode::Unavailable,
            Self::Unauthorized => CliExitCode::Unauthorized,
            Self::Internal => CliExitCode::Internal,
        }
    }
}

pub async fn execute(cli: Cli) -> Result<String, OperationError> {
    let color = terminal_color_enabled(cli.no_color);
    execute_with_color(cli, color).await
}

pub fn terminal_color_enabled(no_color_flag: bool) -> bool {
    color_enabled(
        IoStdout().is_terminal(),
        no_color_flag || EnvVarOs("NO_COLOR").is_some(),
    )
}

fn color_enabled(is_terminal: bool, no_color: bool) -> bool {
    is_terminal && !no_color
}

pub async fn execute_with_color(cli: Cli, color: bool) -> Result<String, OperationError> {
    if let CliCommand::Storage { command } = cli.command.clone() {
        let output = command.execute().await?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }
    if let CliCommand::Context { command } = cli.command.clone() {
        let output = execute_context(command, cli.config.as_ref())?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }
    if let CliCommand::Workflow {
        command: WorkflowCommand::ValidateDecisionTableAsset { asset_file },
    } = cli.command.clone()
    {
        let output = workflow::validate_decision_table_asset(&asset_file)?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }
    if let CliCommand::Dev(args) = cli.command.clone() {
        let resolved = context::resolve(&ContextOverrides {
            config: cli.config.clone(),
            context: cli.context.clone(),
            endpoint: cli.endpoint.clone(),
            token: cli.token.clone(),
            organization: cli.organization.clone(),
            project: cli.project.clone(),
            environment: cli.environment.clone(),
            run_id: cli.run_id.clone(),
            data_dir: cli.data_dir.clone(),
        })?;
        let output = args.execute(scope(&resolved)).await?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }
    if let CliCommand::Components { command } = cli.command.clone() {
        let output = execute_components(command).await?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }
    if let CliCommand::Snapshot {
        command: SnapshotCommand::Verify { path },
    } = cli.command.clone()
    {
        let output = verify_snapshot(&path).await?;
        return output::render(
            OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
            &cli.output,
            color,
        );
    }

    let resolved = context::resolve(&ContextOverrides {
        config: cli.config.clone(),
        context: cli.context.clone(),
        endpoint: cli.endpoint.clone(),
        token: cli.token.clone(),
        organization: cli.organization.clone(),
        project: cli.project.clone(),
        environment: cli.environment.clone(),
        run_id: cli.run_id.clone(),
        data_dir: cli.data_dir.clone(),
    })?;
    let scope = scope(&resolved);
    let output = match cli.command.clone() {
        CliCommand::Context { .. } | CliCommand::Dev(_) => unreachable!(),
        CliCommand::Workflow { command } => match command {
            WorkflowCommand::Validate {
                definition_file,
                remote,
                level,
                allow,
            } => {
                if remote {
                    let (mut client, mut local) = connect_context(&resolved, false).await?;
                    let result = workflow::validate_with_options(
                        Some(&mut client),
                        &resolved,
                        &definition_file,
                        true,
                        level,
                        &allow,
                    )
                    .await;
                    if let Some(process) = local.take() {
                        process.shutdown().await?;
                    }
                    result?
                } else {
                    workflow::validate_with_options(
                        None,
                        &resolved,
                        &definition_file,
                        false,
                        level,
                        &allow,
                    )
                    .await?
                }
            }
            WorkflowCommand::ValidateDecisionTableAsset { asset_file } => {
                workflow::validate_decision_table_asset(&asset_file)?
            }
            WorkflowCommand::Register(args) => {
                let (mut client, local) = connect_context(&resolved, false).await?;
                let result = register(&mut client, scope, args).await;
                if let Some(process) = local {
                    process.shutdown().await?;
                }
                result?
            }
            WorkflowCommand::Digest { definition_file } => digest_workflow(&definition_file)?,
            WorkflowCommand::Explain {
                definition_file,
                format,
            } => explain_workflow(&definition_file, format)?,
            WorkflowCommand::Diff {
                base_definition_file,
                target_definition_file,
                include_values,
            } => diff_workflow(
                &base_definition_file,
                &target_definition_file,
                include_values,
            )?,
            WorkflowCommand::CheckReplay {
                replay,
                target,
                target_version,
            } => check_replay_workflow(&replay, &target, &target_version)?,
            WorkflowCommand::Tag(args) => {
                let expected_revision = args.command.expected_revision.ok_or_else(|| {
                    OperationError::Message("workflow tag requires --expected-revision".into())
                })?;
                let mut client = connect_admin(&args.command.connection).await?;
                client
                    .move_workflow_tag(
                        workflow_admin_scope(&resolved.organization, &resolved, args.workflow_id),
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(expected_revision),
                        args.command.reason,
                        args.tag,
                        args.to,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            WorkflowCommand::Disable(args) => {
                let expected_revision = args.command.expected_revision.ok_or_else(|| {
                    OperationError::Message("workflow disable requires --expected-revision".into())
                })?;
                let mut client = connect_admin(&args.command.connection).await?;
                client
                    .disable_workflow_version(
                        workflow_admin_scope(&resolved.organization, &resolved, args.workflow_id),
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(expected_revision),
                        args.command.reason,
                        args.version,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            WorkflowCommand::Enable(args) => {
                let expected_revision = args.command.expected_revision.ok_or_else(|| {
                    OperationError::Message("workflow enable requires --expected-revision".into())
                })?;
                let mut client = connect_admin(&args.command.connection).await?;
                client
                    .enable_workflow_version(
                        workflow_admin_scope(&resolved.organization, &resolved, args.workflow_id),
                        args.command.command_id.unwrap_or_else(new_command_id),
                        Some(expected_revision),
                        args.command.reason,
                        args.version,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            WorkflowCommand::Versions(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .workflow_versions(
                        workflow_admin_scope(&resolved.organization, &resolved, args.workflow_id),
                        args.after,
                        args.limit,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
        },
        CliCommand::Execution { command } => match command {
            ExecutionCommand::Start(args) => execute_run(&resolved, args).await?,
            command => {
                let mut client = connect_operational_context(&resolved).await?;
                let payload = execute_remote(&mut client, scope, &resolved.run_id, command)
                    .await?
                    .with_command(output_command_name(&cli.command));
                return output::render(payload, &cli.output, color);
            }
        },
        CliCommand::Host { command } => match command {
            HostCommand::Status(args) => {
                if args.is_configured() {
                    let mut client = connect_admin(&args).await?;
                    client.status().await.map_err(OperationError::from)?
                } else {
                    let mut client = connect_operational_context(&resolved).await?;
                    client.host_status(scope).await?
                }
            }
            HostCommand::Pause(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .pause(
                        args.command_id.unwrap_or_else(new_command_id),
                        args.expected_revision,
                        args.reason,
                        None,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            HostCommand::Resume(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .resume(
                        args.command_id.unwrap_or_else(new_command_id),
                        args.expected_revision,
                        args.reason,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            HostCommand::Drain(args) => {
                let mut client = connect_admin(&args.command.connection).await?;
                client
                    .drain(
                        args.command.command_id.unwrap_or_else(new_command_id),
                        args.command.expected_revision,
                        args.command.reason,
                        args.deadline_ms,
                    )
                    .await
                    .map_err(OperationError::from)?
            }
            HostCommand::Usage(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .usage(args.organization, args.window.as_proto())
                    .await
                    .map_err(OperationError::from)?
            }
            HostCommand::Organization { command } => match command {
                HostOrganizationCommand::Offboard { command } => match command {
                    HostOffboardCommand::Preview(args) => {
                        let mut client = connect_admin(&args.connection).await?;
                        client
                            .preview_organization_offboarding(
                                args.organization,
                                args.running.as_str().into(),
                                args.archive.as_str().into(),
                            )
                            .await
                            .map_err(OperationError::from)?
                    }
                    HostOffboardCommand::Apply(args) => {
                        if args.wait_timeout_ms.is_some()
                            && args.running != HostOffboardingRunningPolicy::Wait
                        {
                            return Err(OperationError::Usage(
                                "offboarding --wait-timeout-ms requires --running wait",
                            ));
                        }
                        let mut client = connect_admin(&args.connection).await?;
                        client
                            .offboard_organization(OffboardOrganizationOptions {
                                organization: args.organization,
                                command_id: args.command_id.unwrap_or_else(new_command_id),
                                expected_revision: args.expected_revision,
                                reason: args.reason,
                                preview_id: args.preview_id,
                                preview_digest: args.preview_digest,
                                running_policy: args.running.as_str().into(),
                                archive_policy: args.archive.as_str().into(),
                                wait_timeout_ms: args.wait_timeout_ms,
                            })
                            .await
                            .map_err(OperationError::from)?
                    }
                    HostOffboardCommand::Receipt(args) => {
                        let mut client = connect_admin(&args.connection).await?;
                        client
                            .organization_offboarding_receipt(args.organization, args.preview_id)
                            .await
                            .map_err(OperationError::from)?
                    }
                },
            },
            HostCommand::Quota { command } => match command {
                HostQuotaCommand::Set(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .set_tenant_quota(SetTenantQuotaOptions {
                            organization: args.organization,
                            command_id: args.command_id.unwrap_or_else(new_command_id),
                            expected_revision: args.expected_revision,
                            reason: args.reason,
                            max_concurrent_executions: args.max_concurrent_executions,
                            max_starts_per_minute: args.max_starts_per_minute,
                            max_concurrent_activations: args.max_concurrent_activations,
                        })
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Token { command } => match command {
                HostTokenCommand::SetAccepted(args) => set_accepted_tokens(args).await?,
                HostTokenCommand::RevokeSession(args) => revoke_worker_session(args).await?,
            },
            HostCommand::Egress { command } => match command {
                HostEgressCommand::Apply(args) => apply_egress_policy(args).await?,
                HostEgressCommand::Get(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .tenant_egress_policy(args.organization)
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Operators { command } => match command {
                HostOperatorCommand::Allow(args) => set_tenant_operator_allow_set(args).await?,
                HostOperatorCommand::List(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .tenant_operator_allow_set(args.organization)
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Config { command } => match command {
                HostConfigCommand::Apply(args) => {
                    let file = fs::read(&args.snapshot_file).map_err(|_| {
                        OperationError::Message("runtime config snapshot could not be read".into())
                    })?;
                    if file.len() > 48 * 1024 {
                        return Err(OperationError::Message(
                            "runtime config snapshot exceeds the supported request limit".into(),
                        ));
                    }
                    let snapshot: RuntimeConfigSnapshot =
                        serde_json::from_slice(&file).map_err(|_| {
                            OperationError::Message("runtime config snapshot is invalid".into())
                        })?;
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .apply_config(
                            args.command_id.unwrap_or_else(new_command_id),
                            args.expected_revision,
                            args.reason,
                            snapshot,
                        )
                        .await
                        .map_err(OperationError::from)?
                }
                HostConfigCommand::Status => {
                    let (mut client, local) = connect_context(&resolved, false).await?;
                    let result = client.effective_config(scope).await;
                    if let Some(process) = local {
                        process.shutdown().await?;
                    }
                    result?
                }
                HostConfigCommand::Rollback(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .rollback_config(
                            args.command_id.unwrap_or_else(new_command_id),
                            args.expected_revision,
                            args.reason,
                            args.revision,
                        )
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Ingress { command } => match command {
                HostIngressCommand::ReprocessQuarantined(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .reprocess_quarantined(
                            args.command_id.unwrap_or_else(new_command_id),
                            args.expected_revision,
                            args.reason,
                            args.tenant_id,
                            args.quarantine_ids,
                            args.expected_state.to_proto(),
                        )
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Deployment { command } => match command {
                HostDeploymentCommand::List(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .list_deployments(
                            args.organization_id,
                            args.project_id,
                            args.environment,
                            args.limit,
                            args.page_token,
                        )
                        .await
                        .map_err(OperationError::from)?
                }
                HostDeploymentCommand::Get(args) => {
                    let mut client = connect_admin(&args.connection).await?;
                    client
                        .get_deployment(
                            args.organization_id,
                            args.project_id,
                            args.environment,
                            args.deployment,
                        )
                        .await
                        .map_err(OperationError::from)?
                }
                HostDeploymentCommand::SetState(args) => {
                    let expected_revision = args.command.expected_revision.ok_or_else(|| {
                        OperationError::Message(
                            "deployment build state requires --expected-revision".into(),
                        )
                    })?;
                    let mut client = connect_admin(&args.command.connection).await?;
                    client
                        .set_build_state(SetBuildStateOptions {
                            product_scope: admin_pb::DeploymentProductScope {
                                organization_id: args.organization_id,
                                project_id: args.project_id,
                                environment: args.environment,
                            },
                            deployment: args.deployment,
                            build_id: args.build_id,
                            state: args.state.as_str().into(),
                            command_id: args.command.command_id.unwrap_or_else(new_command_id),
                            expected_revision,
                            reason: args.command.reason,
                        })
                        .await
                        .map_err(OperationError::from)?
                }
                HostDeploymentCommand::SetRollout(args) => {
                    let expected_revision = args.command.expected_revision.ok_or({
                        OperationError::Usage("deployment rollout requires --expected-revision")
                    })?;
                    let policy = read_json_file(&args.policy_file)?;
                    let mut client = connect_admin(&args.command.connection).await?;
                    client
                        .set_rollout_policy(SetRolloutPolicyOptions {
                            product_scope: admin_pb::DeploymentProductScope {
                                organization_id: args.organization_id,
                                project_id: args.project_id,
                                environment: args.environment,
                            },
                            workflow_id: args.workflow_id,
                            policy,
                            command_id: args.command.command_id.unwrap_or_else(new_command_id),
                            expected_revision,
                            reason: args.command.reason,
                        })
                        .await
                        .map_err(OperationError::from)?
                }
            },
            HostCommand::Receipt(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .receipt(args.command_id, args.organization)
                    .await
                    .map_err(OperationError::from)?
            }
        },
        CliCommand::Storage { .. } => unreachable!(),
        CliCommand::Worker { command } => match command {
            WorkerCommand::List(args) => {
                let mut client = connect_admin(&args.connection).await?;
                client
                    .list_workers(args.page_size, args.page_token)
                    .await
                    .map_err(OperationError::from)?
            }
        },
        CliCommand::Queue { command } => match command {
            QueueCommand::Status { execution_id } => {
                let mut client = connect_operational_context(&resolved).await?;
                client
                    .pending_status(
                        scope,
                        control_pb::ExecutionRef {
                            execution_id,
                            run_id: resolved.run_id.clone(),
                        },
                    )
                    .await?
            }
        },
        CliCommand::Schedule { command } => {
            let mut client = connect_operational_context(&resolved).await?;
            match command {
                ScheduleCommand::Create(args) => {
                    let spec = read_json_file(&args.spec_file)?;
                    client
                        .create_schedule(
                            scope,
                            args.schedule_id,
                            args.workflow_id,
                            schedule_target(args.workflow_version, args.workflow_version_tag)?,
                            &spec,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                        )
                        .await?
                }
                ScheduleCommand::Get { schedule_id } => {
                    client.get_schedule(scope, schedule_id).await?
                }
                ScheduleCommand::Receipt(args) => {
                    client
                        .schedule_receipt(
                            scope,
                            args.schedule_id,
                            args.command_id,
                            args.kind.as_proto(),
                        )
                        .await?
                }
                ScheduleCommand::List(args) => {
                    client
                        .list_schedules(
                            scope,
                            args.limit,
                            args.cursor.unwrap_or_default(),
                            args.status.map_or(0, ScheduleStatusFilter::as_proto),
                        )
                        .await?
                }
                ScheduleCommand::Update(args) => {
                    let spec = read_json_file(&args.spec_file)?;
                    client
                        .update_schedule(UpdateScheduleOptions {
                            scope,
                            schedule_id: args.schedule_id,
                            expected_revision: args.expected_revision,
                            workflow_id: args.workflow_id,
                            target: schedule_target(
                                args.workflow_version,
                                args.workflow_version_tag,
                            )?,
                            spec,
                            command_id: args
                                .command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                        })
                        .await?
                }
                ScheduleCommand::Pause(args) => {
                    client
                        .change_schedule_state(
                            scope,
                            args.schedule_id,
                            args.expected_revision,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                            ScheduleStateAction::Pause,
                            None,
                        )
                        .await?
                }
                ScheduleCommand::Resume(args) => {
                    client
                        .change_schedule_state(
                            scope,
                            args.schedule_id,
                            args.expected_revision,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                            ScheduleStateAction::Resume,
                            args.catch_up_count,
                        )
                        .await?
                }
                ScheduleCommand::Delete(args) => {
                    client
                        .change_schedule_state(
                            scope,
                            args.schedule_id,
                            args.expected_revision,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                            ScheduleStateAction::Delete,
                            None,
                        )
                        .await?
                }
                ScheduleCommand::Trigger(args) => {
                    client
                        .trigger_schedule(
                            scope,
                            args.schedule_id,
                            args.trigger_id,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                            args.expected_revision,
                        )
                        .await?
                }
                ScheduleCommand::Backfill(args) => {
                    client
                        .backfill_schedule(
                            scope,
                            args.schedule_id,
                            args.from,
                            args.to,
                            args.max_occurrences,
                            args.expected_revision,
                            args.command_id
                                .unwrap_or_else(|| format!("schedule-{}", Uuid::new_v4())),
                        )
                        .await?
                }
            }
        }
        CliCommand::Info => {
            let (mut client, local) = connect_context(&resolved, false).await?;
            let result = client.info(scope).await;
            if let Some(process) = local {
                process.shutdown().await?;
            }
            result?
        }
        CliCommand::Run(args) => execute_run(&resolved, args).await?,
        CliCommand::List { command } => {
            let execution_command = match command {
                ListCommand::Executions {
                    limit,
                    cursor,
                    workflow_id,
                    statuses,
                } => ExecutionCommand::List {
                    limit,
                    cursor,
                    workflow_id,
                    statuses,
                },
            };
            let mut client = connect_operational_context(&resolved).await?;
            execute_remote(&mut client, scope, &resolved.run_id, execution_command)
                .await?
                .into_value()
                .ok_or_else(|| OperationError::Message("unexpected stream result".into()))?
        }
        CliCommand::Get { command } => {
            if matches!(&command, GetCommand::Info) {
                let (mut client, local) = connect_context(&resolved, false).await?;
                let result = client.info(scope).await;
                if let Some(process) = local {
                    process.shutdown().await?;
                }
                result?
            } else {
                let execution_command = match command {
                    GetCommand::Execution { execution_id } => {
                        ExecutionCommand::Get { execution_id }
                    }
                    GetCommand::Timeline {
                        execution_id,
                        reverse,
                    } => ExecutionCommand::Timeline {
                        execution_id,
                        reverse,
                        follow: false,
                    },
                    GetCommand::Receipt {
                        execution_id,
                        command_id,
                    } => ExecutionCommand::Receipt {
                        execution_id,
                        command_id,
                    },
                    GetCommand::Info => unreachable!(),
                };
                let mut client = connect_operational_context(&resolved).await?;
                execute_remote(&mut client, scope, &resolved.run_id, execution_command)
                    .await?
                    .into_value()
                    .ok_or_else(|| OperationError::Message("unexpected stream result".into()))?
            }
        }
        CliCommand::Control(args) => {
            let (mut client, local) = connect_context(&resolved, false).await?;
            let result = execute_remote(
                &mut client,
                scope,
                &resolved.run_id,
                ExecutionCommand::Control(args),
            )
            .await;
            if let Some(process) = local {
                process.shutdown().await?;
            }
            result?
                .into_value()
                .ok_or_else(|| OperationError::Message("unexpected stream result".into()))?
        }
        CliCommand::Register(args) => {
            let (mut client, local) = connect_context(&resolved, false).await?;
            let result = register(&mut client, scope, args).await;
            if let Some(process) = local {
                process.shutdown().await?;
            }
            result?
        }
        CliCommand::Snapshot { command } => match command {
            SnapshotCommand::Export { execution_id, out } => {
                let (mut client, local) = connect_context(&resolved, false).await?;
                let result = execute_remote(
                    &mut client,
                    scope,
                    &resolved.run_id,
                    ExecutionCommand::ExportReplay { execution_id, out },
                )
                .await;
                if let Some(process) = local {
                    process.shutdown().await?;
                }
                result?
                    .into_value()
                    .ok_or_else(|| OperationError::Message("unexpected stream result".into()))?
            }
            SnapshotCommand::Import(args) => import_snapshot(&resolved, args).await?,
            SnapshotCommand::Verify { .. } => unreachable!(),
        },
        CliCommand::Plugin { command } => execute_plugin(&resolved, command).await?,
        CliCommand::Components { .. } => unreachable!(),
    };
    output::render(
        OutputPayload::Value(output).with_command(output_command_name(&cli.command)),
        &cli.output,
        color,
    )
}

pub fn render_command_output(
    data: Value,
    command: &str,
    format: &OutputFormat,
    color: bool,
) -> Result<String, OperationError> {
    output::render(
        OutputPayload::Value(data).with_command(command),
        format,
        color,
    )
}

fn output_command_name(command: &CliCommand) -> &'static str {
    match command {
        CliCommand::Context { command } => match command {
            ContextCommand::Current => "context current",
            ContextCommand::List => "context list",
            ContextCommand::Use { .. } => "context use",
            ContextCommand::Set(_) => "context set",
        },
        CliCommand::Workflow { command } => match command {
            WorkflowCommand::Validate { .. } => "workflow validate",
            WorkflowCommand::ValidateDecisionTableAsset { .. } => {
                "workflow validate-decision-table-asset"
            }
            WorkflowCommand::Register(_) => "workflow register",
            WorkflowCommand::Digest { .. } => "workflow digest",
            WorkflowCommand::Explain { .. } => "workflow explain",
            WorkflowCommand::Diff { .. } => "workflow diff",
            WorkflowCommand::CheckReplay { .. } => "workflow check-replay",
            WorkflowCommand::Tag(_) => "workflow tag",
            WorkflowCommand::Disable(_) => "workflow disable",
            WorkflowCommand::Enable(_) => "workflow enable",
            WorkflowCommand::Versions(_) => "workflow versions",
        },
        CliCommand::Execution { command } => match command {
            ExecutionCommand::Start(_) => "execution start",
            ExecutionCommand::List { .. } => "execution list",
            ExecutionCommand::Query { .. } => "execution query",
            ExecutionCommand::Count { .. } => "execution count",
            ExecutionCommand::Get { .. } => "execution get",
            ExecutionCommand::Trace { .. } => "execution trace",
            ExecutionCommand::Explain { .. } => "execution explain",
            ExecutionCommand::Capture(_) => "execution capture",
            ExecutionCommand::Timeline { .. } => "execution timeline",
            ExecutionCommand::Journal { .. } => "execution journal",
            ExecutionCommand::Watch { .. } => "execution watch",
            ExecutionCommand::Pause(_) => "execution pause",
            ExecutionCommand::Resume(_) => "execution resume",
            ExecutionCommand::Cancel(_) => "execution cancel",
            ExecutionCommand::Terminate(_) => "execution terminate",
            ExecutionCommand::Retry(_) => "execution retry",
            ExecutionCommand::Migrate { command } => match command {
                MigrationCommand::Plan(_) => "execution migrate plan",
                MigrationCommand::Apply(_) => "execution migrate apply",
                MigrationCommand::Receipt(_) => "execution migrate receipt",
            },
            ExecutionCommand::Repin(_) => "execution repin",
            ExecutionCommand::Batch { command } => match command {
                BatchCommand::Preview(_) => "execution batch preview",
                BatchCommand::Apply(_) => "execution batch apply",
                BatchCommand::Status(_) => "execution batch status",
                BatchCommand::Pause(_) => "execution batch pause",
                BatchCommand::Resume(_) => "execution batch resume",
                BatchCommand::Cancel(_) => "execution batch cancel",
            },
            ExecutionCommand::Control(_) => "execution control",
            ExecutionCommand::Breakpoint { command } => match command {
                BreakpointCommand::Resume { .. } => "execution breakpoint resume",
            },
            ExecutionCommand::Reset(_) => "execution reset",
            ExecutionCommand::RestartAsNew(_) => "execution restart-as-new",
            ExecutionCommand::Signal(_) => "execution signal",
            ExecutionCommand::PublishEvent(_) => "execution publish-event",
            ExecutionCommand::Receipt { .. } => "execution receipt",
            ExecutionCommand::Pending { command } => match command {
                PendingCommand::Status { .. } => "execution pending status",
                PendingCommand::Hold(_) => "execution pending hold",
                PendingCommand::Release(_) => "execution pending release",
            },
            ExecutionCommand::NodeTest(_) => "execution node-test",
            ExecutionCommand::ExportReplay { .. } => "execution export-replay",
        },
        CliCommand::Host { command } => match command {
            HostCommand::Status(_) => "host status",
            HostCommand::Pause(_) => "host pause",
            HostCommand::Resume(_) => "host resume",
            HostCommand::Drain(_) => "host drain",
            HostCommand::Usage(_) => "host usage",
            HostCommand::Organization { command } => match command {
                HostOrganizationCommand::Offboard { command } => match command {
                    HostOffboardCommand::Preview(_) => "host organization offboard preview",
                    HostOffboardCommand::Apply(_) => "host organization offboard apply",
                    HostOffboardCommand::Receipt(_) => "host organization offboard receipt",
                },
            },
            HostCommand::Quota { command } => match command {
                HostQuotaCommand::Set(_) => "host quota set",
            },
            HostCommand::Token { command } => match command {
                HostTokenCommand::SetAccepted(_) => "host token set-accepted",
                HostTokenCommand::RevokeSession(_) => "host token revoke-session",
            },
            HostCommand::Egress { command } => match command {
                HostEgressCommand::Apply(_) => "host egress apply",
                HostEgressCommand::Get(_) => "host egress get",
            },
            HostCommand::Operators { command } => match command {
                HostOperatorCommand::Allow(_) => "host operators allow",
                HostOperatorCommand::List(_) => "host operators list",
            },
            HostCommand::Config { command } => match command {
                HostConfigCommand::Apply(_) => "host config apply",
                HostConfigCommand::Status => "host config status",
                HostConfigCommand::Rollback(_) => "host config rollback",
            },
            HostCommand::Ingress { command } => match command {
                HostIngressCommand::ReprocessQuarantined(_) => "host ingress reprocess-quarantined",
            },
            HostCommand::Deployment { command } => match command {
                HostDeploymentCommand::List(_) => "host deployment list",
                HostDeploymentCommand::Get(_) => "host deployment get",
                HostDeploymentCommand::SetState(_) => "host deployment set-state",
                HostDeploymentCommand::SetRollout(_) => "host deployment set-rollout",
            },
            HostCommand::Receipt(_) => "host receipt",
        },
        CliCommand::Storage { command } => match command {
            StorageCommand::Migrate { .. } => "storage migrate",
            StorageCommand::Status { .. } => "storage status",
        },
        CliCommand::Worker { .. } => "worker list",
        CliCommand::Queue { .. } => "queue status",
        CliCommand::Schedule { command } => match command {
            ScheduleCommand::Create(_) => "schedule create",
            ScheduleCommand::Get { .. } => "schedule get",
            ScheduleCommand::Receipt(_) => "schedule receipt",
            ScheduleCommand::List(_) => "schedule list",
            ScheduleCommand::Update(_) => "schedule update",
            ScheduleCommand::Pause(_) => "schedule pause",
            ScheduleCommand::Resume(_) => "schedule resume",
            ScheduleCommand::Delete(_) => "schedule delete",
            ScheduleCommand::Trigger(_) => "schedule trigger",
            ScheduleCommand::Backfill(_) => "schedule backfill",
        },
        CliCommand::List { command } => match command {
            ListCommand::Executions { .. } => "list executions",
        },
        CliCommand::Get { command } => match command {
            GetCommand::Info => "get info",
            GetCommand::Execution { .. } => "get execution",
            GetCommand::Timeline { .. } => "get timeline",
            GetCommand::Receipt { .. } => "get receipt",
        },
        CliCommand::Info => "info",
        CliCommand::Run(_) => "run",
        CliCommand::Control(_) => "control",
        CliCommand::Register(_) => "register",
        CliCommand::Snapshot { command } => match command {
            SnapshotCommand::Export { .. } => "snapshot export",
            SnapshotCommand::Verify { .. } => "snapshot verify",
            SnapshotCommand::Import(_) => "snapshot import",
        },
        CliCommand::Plugin { command } => match command {
            PluginCommand::List(_) => "plugin list",
            PluginCommand::Inspect(_) => "plugin inspect",
            PluginCommand::Install(_) => "plugin install",
            PluginCommand::Run(_) => "plugin run",
        },
        CliCommand::Components { command } => match command {
            ComponentCommand::Prepare(_) => "components prepare",
            ComponentCommand::Verify(_) => "components verify",
        },
        CliCommand::Dev(_) => "dev",
    }
}

async fn execute_run(context: &ResolvedContext, args: RunArgs) -> Result<Value, OperationError> {
    let definition = read_json_file(&args.definition_file)?;
    let input = args
        .input
        .as_deref()
        .map(|value| {
            serde_json::from_str(value)
                .map_err(|source| OperationError::Message(source.to_string()))
        })
        .transpose()?
        .unwrap_or_else(|| json!({}));
    let mut local = None;
    let endpoint = if context.starts_locally() {
        let process = LocalHostProcess::spawn(&context.organization).await?;
        let endpoint = process.endpoint().to_owned();
        local = Some(process);
        endpoint
    } else {
        context.endpoint.clone()
    };
    let token = local
        .as_ref()
        .map(|process| process.token().to_owned())
        .or_else(|| context.token.clone());
    if local.is_none() {
        require_remote_auth(&endpoint, token.as_deref())?;
    }
    let result = async {
        let mut client = ControlClient::connect(&endpoint, token.as_deref()).await?;
        client
            .run(
                scope(context),
                definition,
                input,
                args.id,
                context.run_id.clone(),
            )
            .await
    }
    .await;
    if let Some(process) = local {
        process.shutdown().await?;
    }
    result.map_err(OperationError::from)
}

fn scope(context: &ResolvedContext) -> Scope {
    Scope {
        organization: context.organization.clone(),
        project: context.project.clone(),
        environment: context.environment.clone(),
    }
}

async fn connect_context(
    context: &ResolvedContext,
    use_local_for_implicit: bool,
) -> Result<(ControlClient, Option<LocalHostProcess>), OperationError> {
    if context.kind == TargetKind::Local || (use_local_for_implicit && context.starts_locally()) {
        let process = LocalHostProcess::spawn(&context.organization).await?;
        match ControlClient::connect(process.endpoint(), Some(process.token())).await {
            Ok(client) => Ok((client, Some(process))),
            Err(error) => {
                let _ = process.shutdown().await;
                Err(error.into())
            }
        }
    } else {
        require_remote_auth(&context.endpoint, context.token.as_deref())?;
        let client = ControlClient::connect(&context.endpoint, context.token.as_deref()).await?;
        Ok((client, None))
    }
}

async fn connect_operational_context(
    context: &ResolvedContext,
) -> Result<ControlClient, OperationError> {
    require_operational_remote(context)?;
    ControlClient::connect(&context.endpoint, context.token.as_deref())
        .await
        .map_err(OperationError::from)
}

fn require_operational_remote(context: &ResolvedContext) -> Result<(), OperationError> {
    if context.kind != TargetKind::Grpc {
        return Err(OperationError::Usage(
            "operational commands require a remote gRPC context or an explicit --endpoint",
        ));
    }
    if context.token.as_deref().is_none_or(str::is_empty) {
        return Err(OperationError::Unauthorized);
    }
    Ok(())
}

async fn connect_admin(args: &HostAdminConnectionArgs) -> Result<HostAdminClient, OperationError> {
    let endpoint = args
        .admin_endpoint
        .clone()
        .or_else(|| EnvVar("FLEKTOR_ADMIN_ENDPOINT").ok())
        .ok_or(OperationError::Usage(
            "host admin commands require --admin-endpoint or FLEKTOR_ADMIN_ENDPOINT",
        ))?;
    let token = args
        .admin_token
        .clone()
        .or_else(|| EnvVar("FLEKTOR_ADMIN_AUTH_TOKEN").ok())
        .filter(|token| !token.is_empty())
        .ok_or(OperationError::Unauthorized)?;
    HostAdminClient::connect(&endpoint, &token)
        .await
        .map_err(OperationError::from)
}

async fn set_accepted_tokens(args: HostTokenSetAcceptedArgs) -> Result<Value, OperationError> {
    if args.next_token_env.is_some() != args.next_token_not_after.is_some() {
        return Err(OperationError::Message(
            "--next-token-env and --next-token-not-after must be provided together".into(),
        ));
    }
    let current_token = match args.current_token_env.as_deref() {
        Some(variable) => token_from_env(variable)?,
        None => EnvVar(args.credential_scope.current_token_env())
            .ok()
            .filter(|token| !token.trim().is_empty())
            .ok_or_else(|| {
                let variable = args.credential_scope.current_token_env();
                OperationError::Message(format!(
                    "set-accepted requires --current-token-env or {variable}"
                ))
            })?,
    };
    let next_token = args
        .next_token_env
        .as_deref()
        .map(token_from_env)
        .transpose()?;
    let mut client = connect_admin(&args.connection).await?;
    let expected_revision = match args.expected_revision {
        Some(revision) => revision,
        None => client
            .status()
            .await
            .map_err(OperationError::from)?
            .get(args.credential_scope.status_revision_field())
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                OperationError::Message("host admin status has no token-window revision".into())
            })?,
    };
    client
        .set_accepted_tokens(SetAcceptedTokensOptions {
            credential_scope: args.credential_scope.to_proto(),
            command_id: args.command_id.unwrap_or_else(new_command_id),
            expected_revision,
            reason: args.reason,
            current_token,
            next_token,
            next_token_not_after_unix_ms: args
                .next_token_not_after
                .map(|deadline| deadline.timestamp_millis()),
        })
        .await
        .map_err(OperationError::from)
}

async fn revoke_worker_session(args: HostTokenRevokeSessionArgs) -> Result<Value, OperationError> {
    if args.worker_id.trim().is_empty() || args.session_id.trim().is_empty() {
        return Err(OperationError::Message(
            "worker id and session id are required".into(),
        ));
    }
    let mut client = connect_admin(&args.connection).await?;
    let expected_revision = match args.expected_revision {
        Some(revision) => revision,
        None => client
            .status()
            .await
            .map_err(OperationError::from)?
            .get("sessionRevocationsRevision")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                OperationError::Message(
                    "host admin status has no session revocation revision".into(),
                )
            })?,
    };
    client
        .revoke_session(
            args.command_id.unwrap_or_else(new_command_id),
            expected_revision,
            args.reason,
            args.worker_id,
            args.session_id,
        )
        .await
        .map_err(OperationError::from)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TenantOperatorGrantFile {
    kind: String,
    #[serde(default)]
    package_id: Option<String>,
}

async fn set_tenant_operator_allow_set(
    args: HostOperatorAllowArgs,
) -> Result<Value, OperationError> {
    let file = fs::read(&args.operators_file).map_err(|_| {
        OperationError::Message("tenant operator allow-set file could not be read".into())
    })?;
    if file.len() > 48 * 1024 {
        return Err(OperationError::Message(
            "tenant operator allow-set exceeds the supported request limit".into(),
        ));
    }
    let grants = serde_json::from_slice::<Vec<TenantOperatorGrantFile>>(&file)
        .map_err(|_| OperationError::Message("tenant operator allow-set is invalid".into()))?;
    if grants.len() > 512 {
        return Err(OperationError::Message(
            "tenant operator allow-set exceeds the supported entry limit".into(),
        ));
    }
    let operators = grants
        .into_iter()
        .map(|grant| admin_pb::TenantOperatorGrant {
            kind: grant.kind,
            package_id: grant.package_id,
        })
        .collect();
    let mut client = connect_admin(&args.connection).await?;
    client
        .set_tenant_operator_allow_set(
            args.organization,
            args.command_id.unwrap_or_else(new_command_id),
            args.expected_revision,
            args.reason,
            operators,
        )
        .await
        .map_err(OperationError::from)
}

async fn apply_egress_policy(args: HostEgressApplyArgs) -> Result<Value, OperationError> {
    let file = fs::read(&args.policy_file)
        .map_err(|_| OperationError::Message("egress policy file could not be read".into()))?;
    if file.len() > 48 * 1024 {
        return Err(OperationError::Message(
            "egress policy exceeds the supported request limit".into(),
        ));
    }
    let policy: EgressPolicy = serde_json::from_slice(&file)
        .map_err(|_| OperationError::Message("egress policy is invalid".into()))?;
    let mut client = connect_admin(&args.connection).await?;
    let expected_revision = match args.expected_revision {
        Some(revision) => revision,
        None => match args.organization.as_deref() {
            Some(organization) => client
                .tenant_egress_policy(organization.into())
                .await
                .map_err(OperationError::from)?
                .get("revision")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    OperationError::Message("tenant egress policy has no revision".into())
                })?,
            None => client
                .status()
                .await
                .map_err(OperationError::from)?
                .get("egressPolicyRevision")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    OperationError::Message(
                        "host admin status has no egress policy revision".into(),
                    )
                })?,
        },
    };
    client
        .apply_egress_policy(
            args.organization,
            args.command_id.unwrap_or_else(new_command_id),
            expected_revision,
            args.reason,
            policy,
        )
        .await
        .map_err(OperationError::from)
}

fn token_from_env(variable: &str) -> Result<String, OperationError> {
    let token = EnvVar(variable).map_err(|_| {
        OperationError::Message(format!(
            "credential environment variable {variable} is unavailable"
        ))
    })?;
    if token.trim().is_empty() || token.trim() != token {
        return Err(OperationError::Message(format!(
            "credential environment variable {variable} is invalid"
        )));
    }
    Ok(token)
}

fn workflow_admin_scope(
    organization: &str,
    context: &ResolvedContext,
    workflow_id: String,
) -> admin_pb::WorkflowScope {
    admin_pb::WorkflowScope {
        organization_id: organization.to_owned(),
        namespace: context.project.clone(),
        environment: context.environment.clone(),
        workflow_id,
    }
}

fn require_remote_auth(endpoint: &str, token: Option<&str>) -> Result<(), OperationError> {
    let authority = endpoint
        .split_once("://")
        .map(|(_, remainder)| remainder)
        .unwrap_or(endpoint)
        .split('/')
        .next()
        .unwrap_or_default();
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or_default()
    } else {
        authority.split(':').next().unwrap_or_default()
    };
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<NetIpAddr>()
            .is_ok_and(|address| address.is_loopback());
    if !loopback && token.is_none_or(str::is_empty) {
        return Err(OperationError::Message(
            "a bearer token is required for non-loopback gRPC endpoints".into(),
        ));
    }
    Ok(())
}

async fn register(
    client: &mut ControlClient,
    scope: Scope,
    args: RegisterArgs,
) -> Result<Value, OperationError> {
    let definition = read_json_file(&args.definition_file)?;
    let workflow_id = args
        .workflow_id
        .or_else(|| string_field(&definition, &["workflow", "id"]))
        .or_else(|| first_string_field(&definition, &["workflowId", "workflow_id"]))
        .ok_or_else(|| OperationError::Message("workflow id is required".into()))?;
    let version = args
        .version
        .or_else(|| {
            first_string_field(
                &definition,
                &["workflowVersion", "workflow_version", "version"],
            )
        })
        .unwrap_or_else(|| "1.0.0".into());
    let request_id = new_id("register");
    let idempotency_key = new_id("register-key");
    match args.kind {
        DefinitionKind::Graph => client
            .register_graph(
                scope,
                request_id,
                idempotency_key,
                workflow_id,
                version,
                definition,
            )
            .await
            .map_err(OperationError::from),
        DefinitionKind::Code => client
            .register_code(
                scope,
                request_id,
                idempotency_key,
                workflow_id,
                version,
                definition,
            )
            .await
            .map_err(OperationError::from),
    }
}

pub(crate) fn read_json_file(path: &PathPath) -> Result<Value, OperationError> {
    let bytes = fs::read(path).map_err(|source| OperationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
        path: path.to_path_buf(),
        source,
    })
}

fn string_field(value: &Value, path: &[&str]) -> Option<String> {
    let mut current = value;
    for key in path {
        current = current.get(*key)?;
    }
    current.as_str().map(ToOwned::to_owned)
}

fn first_string_field(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .map(ToOwned::to_owned)
}

fn new_id(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

pub fn digest_json(value: &Value) -> Result<String, CanonicalJsonError> {
    Component::fingerprint(value)
}

#[cfg(test)]
fn parse_json_path(value: &str) -> Result<Vec<JsonPathToken>, String> {
    if !value.starts_with('$') {
        return Err("JSONPath must start with $".into());
    }
    let bytes = value.as_bytes();
    let mut index = 1;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                index += 1;
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                if start == index {
                    return Err("JSONPath field names must follow a dot".into());
                }
                tokens.push(JsonPathToken::Field(value[start..index].into()));
            }
            b'[' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index].is_ascii_digit() {
                    index += 1;
                }
                if start == index || index >= bytes.len() || bytes[index] != b']' {
                    return Err("JSONPath indexes must use [number]".into());
                }
                let item = value[start..index]
                    .parse::<usize>()
                    .map_err(|_| "JSONPath index is too large".to_owned())?;
                tokens.push(JsonPathToken::Index(item));
                index += 1;
            }
            _ => return Err("JSONPath supports only .field and [index]".into()),
        }
    }
    Ok(tokens)
}

#[cfg(test)]
fn render_output(
    value: &Value,
    format: &OutputFormat,
    color: bool,
) -> Result<String, OperationError> {
    output::render(OutputPayload::Value(value.clone()), format, color)
}

#[cfg(test)]
fn render_name(value: &Value, color: bool) -> String {
    if let Some(executions) = value.get("executions").and_then(Value::as_array) {
        let mut lines = vec!["EXECUTION_ID\tSTATUS\tWORKFLOW\tREVISION".to_owned()];
        for execution in executions {
            lines.push(format!(
                "{}\t{}\t{}\t{}",
                field(execution, "execution", "executionId"),
                status(field_text(execution, "status"), color),
                field_text(execution, "workflowId"),
                field_text(execution, "revision"),
            ));
        }
        return lines.join("\n");
    }
    if let Some(events) = value.get("events").and_then(Value::as_array) {
        let execution = value
            .get("execution")
            .and_then(|item| item.get("execution"))
            .map(|item| field_text(item, "executionId"))
            .unwrap_or_default();
        let terminal = events
            .iter()
            .filter_map(|event| event.get("terminal"))
            .filter_map(|terminal| terminal.get("status"))
            .filter_map(Value::as_str)
            .next_back()
            .unwrap_or("watching");
        return format!(
            "EXECUTION_ID\tSTATUS\n{execution}\t{}",
            status(terminal.to_owned(), color)
        );
    }
    if value.get("commandId").is_some() {
        return format!(
            "COMMAND_ID\tSTATUS\tEXECUTION_ID\tREVISION\n{}\t{}\t{}\t{}",
            field_text(value, "commandId"),
            field_text(value, "status"),
            value
                .get("execution")
                .map(|execution| field_text(execution, "executionId"))
                .unwrap_or_default(),
            field_text(value, "appliedRevision")
        );
    }
    if let Some(execution) = value.get("execution") {
        let execution_id = execution
            .get("executionId")
            .or_else(|| {
                execution
                    .get("execution")
                    .and_then(|reference| reference.get("executionId"))
            })
            .and_then(Value::as_str);
        if let Some(execution_id) = execution_id {
            return format!(
                "EXECUTION_ID\tSTATUS\n{execution_id}\t{}",
                status(field_text(value, "status"), color)
            );
        }
    }
    serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".into())
}

#[cfg(test)]
fn field(value: &Value, parent: &str, child: &str) -> String {
    value
        .get(parent)
        .map(|item| field_text(item, child))
        .unwrap_or_default()
}

#[cfg(test)]
fn field_text(value: &Value, key: &str) -> String {
    value
        .get(key)
        .map(|item| match item {
            Value::String(value) => value.clone(),
            other => other.to_string(),
        })
        .unwrap_or_default()
}

#[cfg(test)]
fn status(value: String, color: bool) -> String {
    if !color {
        return value;
    }
    let code = match value.to_ascii_uppercase().as_str() {
        "COMPLETED" | "SUCCEEDED" => "32",
        "FAILED" | "CANCELLED" | "TERMINATED" => "31",
        "PAUSED" => "33",
        _ => "36",
    };
    format!("\u{1b}[{code}m{value}\u{1b}[0m")
}

impl From<ControlClientError> for OperationError {
    fn from(error: ControlClientError) -> Self {
        match error {
            ControlClientError::Rpc { failure } => Self::HostRpc { failure },
            ControlClientError::Transport { .. } => Self::HostUnavailable,
            ControlClientError::Metadata(_) => Self::Unauthorized,
            ControlClientError::MissingExecution
            | ControlClientError::ResultTask(_)
            | ControlClientError::Serialization(_) => Self::Internal,
            ControlClientError::InvalidWorkflowDigest => Self::InvalidWorkflowDigest,
        }
    }
}

impl From<HostAdminClientError> for OperationError {
    fn from(error: HostAdminClientError) -> Self {
        match error {
            HostAdminClientError::Rpc(failure) => Self::HostRpc { failure },
            HostAdminClientError::Endpoint => {
                Self::Usage("the administrative endpoint is invalid; check --admin-endpoint")
            }
            HostAdminClientError::Transport => Self::HostUnavailable,
            HostAdminClientError::Metadata => Self::Unauthorized,
            HostAdminClientError::Snapshot
            | HostAdminClientError::EgressPolicy
            | HostAdminClientError::RolloutPolicy => {
                Self::Usage("the administrative request contains an invalid configuration document")
            }
        }
    }
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
