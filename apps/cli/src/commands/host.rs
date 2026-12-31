use std::env::var as EnvVar;
use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use clap::{Args, Subcommand, ValueEnum};
use flektor_contracts::configuration::RuntimeConfigSnapshot;
use flektor_contracts::ports::EgressPolicy;
use flektor_host::protocol_impl::flektor_admin_v1 as admin_pb;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::admin_client::{
    OffboardOrganizationOptions, SetAcceptedTokensOptions, SetBuildStateOptions,
    SetRolloutPolicyOptions, SetTenantQuotaOptions, new_command_id,
};
use crate::commands::documents::read_json_file;
use crate::operation_error::OperationError;
use crate::session::{HostAdminConnectionArgs, Page, Session, stop_temporary};

/// The largest document that fits an administrative request.
const MAX_DOCUMENT_BYTES: usize = 48 * 1024;

#[derive(Clone, Debug, Subcommand)]
pub enum HostCommand {
    /// Show the Host state and its revisions
    #[command(
        after_help = "Examples:\n  flektorctl host status --admin-endpoint https://host.example"
    )]
    Status(HostAdminConnectionArgs),
    /// Stop admitting new work
    #[command(
        after_help = "Examples:\n  flektorctl host pause --admin-endpoint https://host.example --expected-revision 7 --reason maintenance"
    )]
    Pause(HostAdminMutationArgs),
    /// Admit new work again
    #[command(
        after_help = "Examples:\n  flektorctl host resume --admin-endpoint https://host.example --expected-revision 8 --reason recovered"
    )]
    Resume(HostAdminMutationArgs),
    /// Finish active work before a shutdown
    #[command(
        after_help = "Examples:\n  flektorctl host drain --admin-endpoint https://host.example --expected-revision 8 --reason maintenance --deadline-ms 30000"
    )]
    Drain(HostAdminDrainArgs),
    /// Show the usage of one organization
    #[command(
        after_help = "Examples:\n  flektorctl host usage --organization acme --window 24h --admin-endpoint https://host.example"
    )]
    Usage(HostUsageArgs),
    /// Manage organizations
    Organization {
        #[command(subcommand)]
        command: HostOrganizationCommand,
    },
    /// Manage organization quotas
    Quota {
        #[command(subcommand)]
        command: HostQuotaCommand,
    },
    /// Manage accepted tokens and worker sessions
    Token {
        #[command(subcommand)]
        command: HostTokenCommand,
    },
    /// Manage outbound network policies
    Egress {
        #[command(subcommand)]
        command: HostEgressCommand,
    },
    /// Manage the operators an organization can use
    Operators {
        #[command(subcommand)]
        command: HostOperatorCommand,
    },
    /// Manage the runtime configuration
    Config {
        #[command(subcommand)]
        command: HostConfigCommand,
    },
    /// Manage inbound events
    Ingress {
        #[command(subcommand)]
        command: HostIngressCommand,
    },
    /// Manage worker deployments and rollouts
    Deployment {
        #[command(subcommand)]
        command: HostDeploymentCommand,
    },
    /// Show the recorded result of an administrative command
    #[command(
        after_help = "Examples:\n  flektorctl host receipt command-001 --admin-endpoint https://host.example"
    )]
    Receipt(HostAdminReceiptArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminReceiptArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Identifier of the command to look up
    pub command_id: String,
    /// Organization the command applied to, if any
    #[arg(long)]
    pub organization: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostDeploymentCommand {
    /// List the builds of an environment
    #[command(
        after_help = "Examples:\n  flektorctl host deployment list --organization-id acme --project-id billing --environment production --output table\n  flektorctl host deployment list --organization-id acme --project-id billing --environment production --page-token eyJ..."
    )]
    List(HostDeploymentListArgs),
    /// Show one deployment
    #[command(
        after_help = "Examples:\n  flektorctl host deployment get --organization-id acme --project-id billing --environment production --deployment invoices"
    )]
    Get(HostDeploymentGetArgs),
    /// Change the state of one build
    #[command(
        after_help = "Examples:\n  flektorctl host deployment set-state --organization-id acme --project-id billing --environment production --deployment invoices --build-id build-42 --state draining --expected-revision 9 --reason replace-build"
    )]
    SetState(HostDeploymentSetStateArgs),
    /// Set how executions are split between versions
    #[command(
        after_help = "Examples:\n  flektorctl host deployment set-rollout --organization-id acme --project-id billing --environment production --workflow-id invoices --policy-file rollout.json --expected-revision 9 --reason promote-canary"
    )]
    SetRollout(HostDeploymentSetRolloutArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentGetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization of the deployment
    #[arg(long)]
    pub organization_id: String,
    /// Project of the deployment
    #[arg(long)]
    pub project_id: String,
    /// Environment of the deployment
    #[arg(long)]
    pub environment: String,
    /// Deployment name
    #[arg(long)]
    pub deployment: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization of the deployment
    #[arg(long)]
    pub organization_id: String,
    /// Project of the deployment
    #[arg(long)]
    pub project_id: String,
    /// Environment of the deployment
    #[arg(long)]
    pub environment: String,
    /// Read every page
    #[arg(long, conflicts_with = "page_token")]
    pub all: bool,
    /// Maximum number of builds in one page
    #[arg(long, default_value_t = 100)]
    pub limit: u32,
    /// Continue from a page token returned earlier
    #[arg(long)]
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentSetStateArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    /// Organization of the deployment
    #[arg(long)]
    pub organization_id: String,
    /// Project of the deployment
    #[arg(long)]
    pub project_id: String,
    /// Environment of the deployment
    #[arg(long)]
    pub environment: String,
    /// Deployment name
    #[arg(long)]
    pub deployment: String,
    /// Build to change
    #[arg(long)]
    pub build_id: String,
    /// New state of the build
    #[arg(long, value_enum)]
    pub state: HostDeploymentBuildState,
}

#[derive(Clone, Debug, Args)]
pub struct HostDeploymentSetRolloutArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    /// Organization of the deployment
    #[arg(long)]
    pub organization_id: String,
    /// Project of the deployment
    #[arg(long)]
    pub project_id: String,
    /// Environment of the deployment
    #[arg(long)]
    pub environment: String,
    /// Workflow identifier
    #[arg(long)]
    pub workflow_id: String,
    /// JSON file with the rollout policy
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
    /// List quarantined events, without their payloads
    ListQuarantined(HostIngressListArgs),
    /// Process quarantined events again
    ReprocessQuarantined(HostIngressReprocessArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostIngressListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization that owns the events
    #[arg(long)]
    pub tenant_id: String,
    /// List only the events in this state
    #[arg(long, value_enum)]
    pub state: Option<QuarantineExpectedState>,
    /// Largest number of events to return
    #[arg(long, default_value_t = 100)]
    pub limit: u32,
    /// Token of the next page, from a previous result
    #[arg(long)]
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct HostIngressReprocessArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization that owns the events
    #[arg(long)]
    pub tenant_id: String,
    /// Quarantined event to process; repeat it for more events
    #[arg(long = "quarantine-id", required = true, num_args = 1..=100)]
    pub quarantine_ids: Vec<String>,
    /// State the events must have
    #[arg(long, value_enum, default_value_t = QuarantineExpectedState::Quarantined)]
    pub expected_state: QuarantineExpectedState,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum WorkerCommand {
    /// List the connected workers
    #[command(after_help = "Examples:\n  flektorctl worker list --page-size 50 --output table")]
    List(WorkerListArgs),
}

#[derive(Clone, Debug, Args)]
pub struct WorkerListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Read every page
    #[arg(long, conflicts_with = "page_token")]
    pub all: bool,
    /// Maximum number of workers in one page
    #[arg(long, default_value_t = 100)]
    pub page_size: u32,
    /// Continue from a page token returned earlier
    #[arg(long)]
    pub page_token: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostEgressCommand {
    /// Replace an outbound network policy
    Apply(HostEgressApplyArgs),
    /// Show the policy of one organization
    Get(HostEgressGetArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOperatorCommand {
    /// Replace the operators an organization can use
    Allow(HostOperatorAllowArgs),
    /// List the operators an organization can use
    List(HostOperatorListArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostOperatorAllowArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// JSON file with the allowed operators
    #[arg(long)]
    pub operators_file: PathBuf,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostOperatorListArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostEgressGetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
}

#[derive(Clone, Debug, Args)]
pub struct HostEgressApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization to change [default: the whole Host]
    #[arg(long)]
    pub organization: Option<String>,
    /// JSON file with the policy
    #[arg(long)]
    pub policy_file: PathBuf,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the policy is still at this revision [default: the current one]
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
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostTokenCommand {
    /// Rotate the tokens a Host accepts
    SetAccepted(HostTokenSetAcceptedArgs),
    /// Revoke one worker session
    RevokeSession(HostTokenRevokeSessionArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostTokenRevokeSessionArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Worker that owns the session
    #[arg(long)]
    pub worker_id: String,
    /// Session to revoke
    #[arg(long)]
    pub session_id: String,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostTokenSetAcceptedArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Which credential to rotate
    #[arg(long, value_enum, default_value_t = HostTokenScope::Admin)]
    pub credential_scope: HostTokenScope,
    /// Environment variable that holds the current token
    #[arg(long)]
    pub current_token_env: Option<String>,
    /// Environment variable that holds the next token
    #[arg(long)]
    pub next_token_env: Option<String>,
    /// When the next token stops being accepted, in RFC 3339
    #[arg(long)]
    pub next_token_not_after: Option<DateTime<Utc>>,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostConfigCommand {
    /// Apply a configuration snapshot
    Apply(HostConfigApplyArgs),
    /// Show the effective configuration
    Status,
    /// Return to an earlier configuration
    Rollback(HostConfigRollbackArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostConfigApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// JSON file with the configuration snapshot
    pub snapshot_file: PathBuf,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostConfigRollbackArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Configuration revision to return to
    pub revision: String,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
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
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// Period to report
    #[arg(long, value_enum, default_value_t = HostUsageWindow::Day)]
    pub window: HostUsageWindow,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOrganizationCommand {
    /// Remove an organization from the Host
    Offboard {
        #[command(subcommand)]
        command: HostOffboardCommand,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostOffboardCommand {
    /// Show what offboarding would change
    Preview(HostOffboardingPreviewArgs),
    /// Offboard the organization as previewed
    Apply(HostOffboardingApplyArgs),
    /// Show the recorded result of an offboarding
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
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// What to do with executions that are still running
    #[arg(long, value_enum, default_value_t = HostOffboardingRunningPolicy::Cancel)]
    pub running: HostOffboardingRunningPolicy,
    /// What to do with the stored data
    #[arg(long, value_enum, default_value_t = HostOffboardingArchivePolicy::Export)]
    pub archive: HostOffboardingArchivePolicy,
}

#[derive(Clone, Debug, Args)]
pub struct HostOffboardingApplyArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Confirm by repeating the organization, for scripts
    #[arg(long, value_name = "ORGANIZATION")]
    pub confirm: Option<String>,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// Identifier from the preview
    #[arg(long)]
    pub preview_id: String,
    /// Digest from the preview
    #[arg(long)]
    pub preview_digest: String,
    /// What to do with executions that are still running
    #[arg(long, value_enum, default_value_t = HostOffboardingRunningPolicy::Cancel)]
    pub running: HostOffboardingRunningPolicy,
    /// What to do with the stored data
    #[arg(long, value_enum, default_value_t = HostOffboardingArchivePolicy::Export)]
    pub archive: HostOffboardingArchivePolicy,
    /// How long to wait for running executions, with --running wait
    #[arg(long)]
    pub wait_timeout_ms: Option<u64>,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: Option<u64>,
}

#[derive(Clone, Debug, Args)]
pub struct HostOffboardingReceiptArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// Identifier from the preview
    pub preview_id: String,
}

#[derive(Clone, Debug, Subcommand)]
pub enum HostQuotaCommand {
    /// Set the limits of one organization
    Set(HostQuotaSetArgs),
}

#[derive(Clone, Debug, Args)]
pub struct HostQuotaSetArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Organization the command applies to
    #[arg(long)]
    pub organization: String,
    /// Executions that can run at the same time
    #[arg(long)]
    pub max_concurrent_executions: Option<u32>,
    /// Executions that can start in one minute
    #[arg(long)]
    pub max_starts_per_minute: Option<u32>,
    /// Nodes that can run at the same time
    #[arg(long)]
    pub max_concurrent_activations: Option<u32>,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminMutationArgs {
    #[command(flatten)]
    pub connection: HostAdminConnectionArgs,
    /// Why the change is made; recorded in the audit trail
    #[arg(long)]
    pub reason: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Apply the change only if the Host is still at this revision
    #[arg(long)]
    pub expected_revision: u64,
}

#[derive(Clone, Debug, Args)]
pub struct HostAdminDrainArgs {
    #[command(flatten)]
    pub command: HostAdminMutationArgs,
    /// How long the Host waits for active work, in milliseconds
    #[arg(long, default_value_t = 30_000)]
    pub deadline_ms: u64,
}

impl HostCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Status(_) => "host status",
            Self::Pause(_) => "host pause",
            Self::Resume(_) => "host resume",
            Self::Drain(_) => "host drain",
            Self::Usage(_) => "host usage",
            Self::Organization {
                command: HostOrganizationCommand::Offboard { command },
            } => match command {
                HostOffboardCommand::Preview(_) => "host organization offboard preview",
                HostOffboardCommand::Apply(_) => "host organization offboard apply",
                HostOffboardCommand::Receipt(_) => "host organization offboard receipt",
            },
            Self::Quota {
                command: HostQuotaCommand::Set(_),
            } => "host quota set",
            Self::Token { command } => match command {
                HostTokenCommand::SetAccepted(_) => "host token set-accepted",
                HostTokenCommand::RevokeSession(_) => "host token revoke-session",
            },
            Self::Egress { command } => match command {
                HostEgressCommand::Apply(_) => "host egress apply",
                HostEgressCommand::Get(_) => "host egress get",
            },
            Self::Operators { command } => match command {
                HostOperatorCommand::Allow(_) => "host operators allow",
                HostOperatorCommand::List(_) => "host operators list",
            },
            Self::Config { command } => match command {
                HostConfigCommand::Apply(_) => "host config apply",
                HostConfigCommand::Status => "host config status",
                HostConfigCommand::Rollback(_) => "host config rollback",
            },
            Self::Ingress {
                command: HostIngressCommand::ListQuarantined(_),
            } => "host ingress list-quarantined",
            Self::Ingress {
                command: HostIngressCommand::ReprocessQuarantined(_),
            } => "host ingress reprocess-quarantined",
            Self::Deployment { command } => match command {
                HostDeploymentCommand::List(_) => "host deployment list",
                HostDeploymentCommand::Get(_) => "host deployment get",
                HostDeploymentCommand::SetState(_) => "host deployment set-state",
                HostDeploymentCommand::SetRollout(_) => "host deployment set-rollout",
            },
            Self::Receipt(_) => "host receipt",
        }
    }

    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Status(connection) => {
                if session.admin_is_configured(&connection)? {
                    return Ok(session.admin(&connection).await?.status().await?);
                }
                let context = session.context()?;
                let mut client = session.host(&context).await?;
                Ok(client.host_status(context.scope()?).await?)
            }
            Self::Pause(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .pause(
                        args.command_id.unwrap_or_else(new_command_id),
                        Some(args.expected_revision),
                        args.reason,
                        None,
                    )
                    .await?)
            }
            Self::Resume(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .resume(
                        args.command_id.unwrap_or_else(new_command_id),
                        Some(args.expected_revision),
                        args.reason,
                    )
                    .await?)
            }
            Self::Drain(args) => {
                let command = args.command;
                let details = [
                    ("Host", session.admin_endpoint(&command.connection)?),
                    ("Reason", command.reason.clone()),
                    ("Deadline", [&args.deadline_ms.to_string(), "ms"].concat()),
                    ("Revision", command.expected_revision.to_string()),
                ];
                session.approve("Drain Host", &details)?;
                let mut client = session.admin(&command.connection).await?;
                Ok(client
                    .drain(
                        command.command_id.unwrap_or_else(new_command_id),
                        Some(command.expected_revision),
                        command.reason,
                        args.deadline_ms,
                    )
                    .await?)
            }
            Self::Usage(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .usage(args.organization, args.window.as_proto())
                    .await?)
            }
            Self::Organization {
                command: HostOrganizationCommand::Offboard { command },
            } => command.execute(session).await,
            Self::Quota {
                command: HostQuotaCommand::Set(args),
            } => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .set_tenant_quota(SetTenantQuotaOptions {
                        organization: args.organization,
                        command_id: args.command_id.unwrap_or_else(new_command_id),
                        expected_revision: args.expected_revision,
                        reason: args.reason,
                        max_concurrent_executions: args.max_concurrent_executions,
                        max_starts_per_minute: args.max_starts_per_minute,
                        max_concurrent_activations: args.max_concurrent_activations,
                    })
                    .await?)
            }
            Self::Token { command } => match command {
                HostTokenCommand::SetAccepted(args) => args.execute(session).await,
                HostTokenCommand::RevokeSession(args) => args.execute(session).await,
            },
            Self::Egress { command } => match command {
                HostEgressCommand::Apply(args) => args.execute(session).await,
                HostEgressCommand::Get(args) => {
                    let mut client = session.admin(&args.connection).await?;
                    Ok(client.tenant_egress_policy(args.organization).await?)
                }
            },
            Self::Operators { command } => match command {
                HostOperatorCommand::Allow(args) => args.execute(session).await,
                HostOperatorCommand::List(args) => {
                    let mut client = session.admin(&args.connection).await?;
                    Ok(client.tenant_operator_allow_set(args.organization).await?)
                }
            },
            Self::Config { command } => command.execute(session).await,
            Self::Ingress {
                command: HostIngressCommand::ListQuarantined(args),
            } => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .list_quarantined(
                        args.tenant_id,
                        args.state.map(QuarantineExpectedState::to_proto),
                        args.limit,
                        args.page_token,
                    )
                    .await?)
            }
            Self::Ingress {
                command: HostIngressCommand::ReprocessQuarantined(args),
            } => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .reprocess_quarantined(
                        args.command_id.unwrap_or_else(new_command_id),
                        args.expected_revision,
                        args.reason,
                        args.tenant_id,
                        args.quarantine_ids,
                        args.expected_state.to_proto(),
                    )
                    .await?)
            }
            Self::Deployment { command } => command.execute(session).await,
            Self::Receipt(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client.receipt(args.command_id, args.organization).await?)
            }
        }
    }
}

impl HostOffboardCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Preview(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .preview_organization_offboarding(
                        args.organization,
                        args.running.as_str().into(),
                        args.archive.as_str().into(),
                    )
                    .await?)
            }
            Self::Apply(args) => {
                if args.wait_timeout_ms.is_some()
                    && args.running != HostOffboardingRunningPolicy::Wait
                {
                    return Err(OperationError::Usage(
                        "offboarding --wait-timeout-ms requires --running wait",
                    ));
                }
                let details = [
                    ("Host", session.admin_endpoint(&args.connection)?),
                    ("Organization", args.organization.clone()),
                    ("Running", args.running.as_str().to_owned()),
                    ("Archive", args.archive.as_str().to_owned()),
                    ("Preview", args.preview_id.clone()),
                ];
                session.approve_by_name(
                    "Offboard organization",
                    &details,
                    &args.organization,
                    args.confirm.as_deref(),
                )?;
                let mut client = session.admin(&args.connection).await?;
                Ok(client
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
                    .await?)
            }
            Self::Receipt(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .organization_offboarding_receipt(args.organization, args.preview_id)
                    .await?)
            }
        }
    }
}

impl HostConfigCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Apply(args) => {
                let snapshot: RuntimeConfigSnapshot = read_bounded(
                    &args.snapshot_file,
                    "runtime config snapshot exceeds the supported request limit",
                )?;
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .apply_config(
                        args.command_id.unwrap_or_else(new_command_id),
                        args.expected_revision,
                        args.reason,
                        snapshot,
                    )
                    .await?)
            }
            Self::Status => {
                let context = session.context()?;
                let scope = context.scope()?;
                let (mut client, process) = session.host_or_temporary(&context).await?;
                let result = client.effective_config(scope).await;
                stop_temporary(process).await?;
                Ok(result?)
            }
            Self::Rollback(args) => {
                let details = [
                    ("Host", session.admin_endpoint(&args.connection)?),
                    ("Return to", args.revision.clone()),
                    ("Reason", args.reason.clone()),
                    ("Revision", args.expected_revision.to_string()),
                ];
                session.approve("Roll back configuration", &details)?;
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .rollback_config(
                        args.command_id.unwrap_or_else(new_command_id),
                        args.expected_revision,
                        args.reason,
                        args.revision,
                    )
                    .await?)
            }
        }
    }
}

impl HostDeploymentCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::List(args) => {
                let mut client = session.admin(&args.connection).await?;
                let page = Page {
                    rows: "builds",
                    next: "nextPageToken",
                    option: "--page-token",
                    first: args.page_token,
                    all: args.all,
                };
                session
                    .read_pages(page, async |token| {
                        Ok(client
                            .list_deployments(
                                args.organization_id.clone(),
                                args.project_id.clone(),
                                args.environment.clone(),
                                args.limit,
                                Some(token),
                            )
                            .await?)
                    })
                    .await
            }
            Self::Get(args) => {
                let mut client = session.admin(&args.connection).await?;
                Ok(client
                    .get_deployment(
                        args.organization_id,
                        args.project_id,
                        args.environment,
                        args.deployment,
                    )
                    .await?)
            }
            Self::SetState(args) => {
                let mut client = session.admin(&args.command.connection).await?;
                Ok(client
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
                        expected_revision: args.command.expected_revision,
                        reason: args.command.reason,
                    })
                    .await?)
            }
            Self::SetRollout(args) => {
                let policy = read_json_file(&args.policy_file)?;
                let mut client = session.admin(&args.command.connection).await?;
                Ok(client
                    .set_rollout_policy(SetRolloutPolicyOptions {
                        product_scope: admin_pb::DeploymentProductScope {
                            organization_id: args.organization_id,
                            project_id: args.project_id,
                            environment: args.environment,
                        },
                        workflow_id: args.workflow_id,
                        policy,
                        command_id: args.command.command_id.unwrap_or_else(new_command_id),
                        expected_revision: args.command.expected_revision,
                        reason: args.command.reason,
                    })
                    .await?)
            }
        }
    }
}

impl WorkerCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::List(_) => "worker list",
        }
    }

    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let Self::List(args) = self;
        let mut client = session.admin(&args.connection).await?;
        let page = Page {
            rows: "items",
            next: "nextPageToken",
            option: "--page-token",
            first: args.page_token,
            all: args.all,
        };
        session
            .read_pages(page, async |token| {
                Ok(client.list_workers(args.page_size, Some(token)).await?)
            })
            .await
    }
}

impl HostTokenSetAcceptedArgs {
    async fn execute(self, session: &Session<'_, '_>) -> Result<Value, OperationError> {
        if self.next_token_env.is_some() != self.next_token_not_after.is_some() {
            return Err(OperationError::Usage(
                "--next-token-env and --next-token-not-after must be provided together",
            ));
        }
        let current_token = match self.current_token_env.as_deref() {
            Some(variable) => token_from_env(variable)?,
            None => {
                let variable = self.credential_scope.current_token_env();
                EnvVar(variable)
                    .ok()
                    .filter(|token| !token.trim().is_empty())
                    .ok_or_else(|| OperationError::CredentialVariable {
                        variable: variable.to_owned(),
                    })?
            }
        };
        let next_token = self
            .next_token_env
            .as_deref()
            .map(token_from_env)
            .transpose()?;
        let mut client = session.admin(&self.connection).await?;
        Ok(client
            .set_accepted_tokens(SetAcceptedTokensOptions {
                credential_scope: self.credential_scope.to_proto(),
                command_id: self.command_id.unwrap_or_else(new_command_id),
                expected_revision: self.expected_revision,
                reason: self.reason,
                current_token,
                next_token,
                next_token_not_after_unix_ms: self
                    .next_token_not_after
                    .map(|deadline| deadline.timestamp_millis()),
            })
            .await?)
    }
}

impl HostTokenRevokeSessionArgs {
    async fn execute(self, session: &Session<'_, '_>) -> Result<Value, OperationError> {
        if self.worker_id.trim().is_empty() || self.session_id.trim().is_empty() {
            return Err(OperationError::Usage(
                "worker id and session id are required",
            ));
        }
        let mut client = session.admin(&self.connection).await?;
        Ok(client
            .revoke_session(
                self.command_id.unwrap_or_else(new_command_id),
                self.expected_revision,
                self.reason,
                self.worker_id,
                self.session_id,
            )
            .await?)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TenantOperatorGrantFile {
    kind: String,
    #[serde(default)]
    package_id: Option<String>,
}

impl HostOperatorAllowArgs {
    async fn execute(self, session: &Session<'_, '_>) -> Result<Value, OperationError> {
        let grants: Vec<TenantOperatorGrantFile> = read_bounded(
            &self.operators_file,
            "tenant operator allow-set exceeds the supported request limit",
        )?;
        if grants.len() > 512 {
            return Err(OperationError::Usage(
                "tenant operator allow-set exceeds the supported entry limit",
            ));
        }
        let operators = grants
            .into_iter()
            .map(|grant| admin_pb::TenantOperatorGrant {
                kind: grant.kind,
                package_id: grant.package_id,
            })
            .collect();
        let mut client = session.admin(&self.connection).await?;
        Ok(client
            .set_tenant_operator_allow_set(
                self.organization,
                self.command_id.unwrap_or_else(new_command_id),
                self.expected_revision,
                self.reason,
                operators,
            )
            .await?)
    }
}

impl HostEgressApplyArgs {
    async fn execute(self, session: &Session<'_, '_>) -> Result<Value, OperationError> {
        let policy: EgressPolicy = read_bounded(
            &self.policy_file,
            "egress policy exceeds the supported request limit",
        )?;
        let mut client = session.admin(&self.connection).await?;
        let expected_revision = match (self.expected_revision, self.organization.as_deref()) {
            (Some(revision), _) => revision,
            (None, Some(organization)) => client
                .tenant_egress_policy(organization.into())
                .await?
                .get("revision")
                .and_then(Value::as_u64)
                .ok_or(OperationError::Usage(
                    "tenant egress policy has no revision",
                ))?,
            (None, None) => client
                .status()
                .await?
                .get("egressPolicyRevision")
                .and_then(Value::as_u64)
                .ok_or(OperationError::Usage(
                    "host admin status has no egress policy revision",
                ))?,
        };
        Ok(client
            .apply_egress_policy(
                self.organization,
                self.command_id.unwrap_or_else(new_command_id),
                expected_revision,
                self.reason,
                policy,
            )
            .await?)
    }
}

fn read_bounded<T: DeserializeOwned>(
    path: &Path,
    too_large: &'static str,
) -> Result<T, OperationError> {
    let file = fs::read(path).map_err(|source| OperationError::io(path, source))?;
    if file.len() > MAX_DOCUMENT_BYTES {
        return Err(OperationError::Usage(too_large));
    }
    serde_json::from_slice(&file).map_err(|source| OperationError::json(path, source))
}

fn token_from_env(variable: &str) -> Result<String, OperationError> {
    EnvVar(variable)
        .ok()
        .filter(|token| !token.trim().is_empty() && token.trim() == token)
        .ok_or_else(|| OperationError::CredentialVariable {
            variable: variable.to_owned(),
        })
}
