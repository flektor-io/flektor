use clap::{Args, Subcommand};
use serde_json::{Value, json};
use std::fs::write as FsWrite;
use std::iter::once as IterOnce;
use std::path::PathBuf;

use crate::client::{BatchControlAction, ControlClient};
use crate::operations;
use crate::operations::{ControlAction, ControlArgs, OperationError, RunArgs};
use crate::output::OutputPayload;
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::protocol_impl::flektor_control_v1::Scope;
use pb::control_action::Action;

#[derive(Clone, Debug, Subcommand)]
pub enum ExecutionCommand {
    Start(RunArgs),
    List {
        #[arg(long, default_value_t = 50)]
        limit: u32,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long)]
        workflow_id: Option<String>,
        #[arg(long = "status")]
        statuses: Vec<String>,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution query --workflow-id invoices --status RUNNING --limit 50 --output json"
    )]
    Query {
        #[arg(long, default_value_t = 50)]
        limit: u32,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long = "workflow-id")]
        workflow_ids: Vec<String>,
        #[arg(long = "status")]
        statuses: Vec<String>,
        #[arg(long)]
        trace_id: Option<String>,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution count --workflow-id invoices --status FAILED --output json"
    )]
    Count {
        #[arg(long = "workflow-id")]
        workflow_ids: Vec<String>,
        #[arg(long = "pinned-version")]
        pinned_workflow_versions: Vec<String>,
        #[arg(long = "pinned-build-id")]
        pinned_build_ids: Vec<String>,
        #[arg(long = "status")]
        statuses: Vec<String>,
    },
    Get {
        execution_id: String,
    },
    #[command(after_help = "Examples:\n  flektorctl execution trace exec-123 --output json")]
    Trace {
        execution_id: String,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution explain exec-123\n  flektorctl execution explain exec-123 --node confirm"
    )]
    Explain {
        execution_id: String,
        #[arg(long)]
        node: Option<String>,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution capture exec-123 --outputs on --expected-revision 17"
    )]
    Capture(CaptureExecutionArgs),
    Timeline {
        execution_id: String,
        #[arg(long)]
        reverse: bool,
        #[arg(long)]
        follow: bool,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution journal exec-123 --limit 100 --output json"
    )]
    Journal {
        execution_id: String,
        #[arg(long, default_value_t = 256)]
        limit: u32,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long)]
        reverse: bool,
    },
    Watch {
        execution_id: String,
        #[arg(long, default_value_t = 0)]
        after_cursor: u64,
    },
    Pause(ActionExecutionArgs),
    Resume(ActionExecutionArgs),
    Cancel(ActionExecutionArgs),
    Terminate(ActionExecutionArgs),
    #[command(
        after_help = "Examples:\n  flektorctl execution retry exec-123 --node charge --expected-revision 12 --command-id retry-001"
    )]
    Retry(RetryExecutionArgs),
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0\n  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001"
    )]
    Migrate {
        #[command(subcommand)]
        command: MigrationCommand,
    },
    #[command(
        after_help = "Examples:\n  flektorctl execution repin exec-123 --expected-revision 41 --command-id repin-001"
    )]
    Repin(ActionExecutionArgs),
    #[command(
        after_help = "Examples:\n  flektorctl execution batch preview --action rerun-from-failed-node --failed-node charge\n  flektorctl execution batch preview --action migrate --target-version 2.0.0 --workflow-id invoices --pinned-version 1.0.0\n  flektorctl execution batch apply --preview-id preview-123 --preview-digest sha256:... --command-id batch-001\n  flektorctl execution batch status --command-id batch-001"
    )]
    Batch {
        #[command(subcommand)]
        command: BatchCommand,
    },
    Control(ControlArgs),
    Breakpoint {
        #[command(subcommand)]
        command: BreakpointCommand,
    },
    Reset(ResetArgs),
    RestartAsNew(RestartAsNewArgs),
    Signal(SignalArgs),
    PublishEvent(PublishEventArgs),
    Receipt {
        execution_id: String,
        command_id: String,
    },
    Pending {
        #[command(subcommand)]
        command: PendingCommand,
    },
    NodeTest(NodeTestArgs),
    ExportReplay {
        execution_id: String,
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, Args)]
pub struct ActionExecutionArgs {
    pub execution_id: String,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct RetryExecutionArgs {
    pub execution_id: String,
    #[arg(long)]
    pub node: String,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long, required = true)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum CaptureToggle {
    On,
    Off,
}

#[derive(Clone, Debug, Args)]
pub struct CaptureExecutionArgs {
    pub execution_id: String,
    #[arg(long, value_enum, required = true)]
    pub outputs: CaptureToggle,
    #[arg(long, required = true)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum MigrationCommand {
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0"
    )]
    Plan(MigrationPlanArgs),
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001"
    )]
    Apply(MigrationApplyArgs),
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate receipt --migration-id migration-001\n  flektorctl execution migrate receipt --execution-id exec-123 --command-id migration-001"
    )]
    Receipt(MigrationReceiptArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum BatchCommand {
    Preview(Box<BatchPreviewArgs>),
    Apply(BatchApplyArgs),
    Status(BatchStatusArgs),
    Pause(BatchControlArgs),
    Resume(BatchControlArgs),
    Cancel(BatchControlArgs),
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum BatchActionArg {
    RerunFromFailedNode,
    RestartAsNew,
    Migrate,
    Cancel,
    Terminate,
}

impl BatchActionArg {
    fn to_proto(
        self,
        target_version: Option<String>,
        reason: Option<String>,
    ) -> Result<pb::BatchAction, OperationError> {
        let (kind, target_version, reason) = match self {
            Self::RerunFromFailedNode if target_version.is_none() && reason.is_none() => {
                ("rerun_from_failed_node", String::new(), String::new())
            }
            Self::RestartAsNew if target_version.is_none() && reason.is_none() => {
                ("restart_as_new", String::new(), String::new())
            }
            Self::Migrate => (
                "migrate",
                match (target_version, reason) {
                    (Some(target_version), None) if !target_version.trim().is_empty() => {
                        target_version
                    }
                    _ => {
                        return Err(OperationError::Usage(
                            "--target-version is required and --reason is unsupported for --action migrate",
                        ));
                    }
                },
                String::new(),
            ),
            Self::Cancel | Self::Terminate if target_version.is_none() => {
                let reason = reason.filter(|reason| !reason.trim().is_empty()).ok_or(
                    OperationError::Usage("--reason is required for --action cancel or terminate"),
                )?;
                let kind = match self {
                    Self::Cancel => "cancel",
                    Self::Terminate => "terminate",
                    _ => {
                        return Err(OperationError::Usage(
                            "--reason is only supported for --action cancel or terminate",
                        ));
                    }
                };
                (kind, String::new(), reason)
            }
            _ => {
                return Err(OperationError::Usage(
                    "--target-version and --reason must match the selected batch action",
                ));
            }
        };
        Ok(pb::BatchAction {
            r#type: kind.to_owned(),
            target_version,
            reason,
        })
    }
}

#[derive(Clone, Debug, Args)]
pub struct BatchPreviewArgs {
    #[arg(long, value_enum)]
    pub action: BatchActionArg,
    #[arg(long)]
    pub target_version: Option<String>,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub workflow_id: Option<String>,
    #[arg(long)]
    pub pinned_version: Option<String>,
    #[arg(long)]
    pub pinned_build_id: Option<String>,
    #[arg(long = "status")]
    pub statuses: Vec<String>,
    #[arg(long = "error-code")]
    pub error_codes: Vec<String>,
    #[arg(long = "error-class")]
    pub error_classes: Vec<String>,
    #[arg(long)]
    pub failed_node: Option<String>,
    #[arg(long)]
    pub finished_after: Option<String>,
    #[arg(long)]
    pub finished_before: Option<String>,
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct BatchApplyArgs {
    #[arg(long)]
    pub preview_id: String,
    #[arg(long)]
    pub preview_digest: String,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct BatchStatusArgs {
    #[arg(long, conflicts_with = "command_id")]
    pub batch_id: Option<String>,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long)]
    pub cursor: Option<String>,
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
}

#[derive(Clone, Debug, Args)]
pub struct BatchControlArgs {
    pub batch_id: String,
    #[arg(long, required = true)]
    pub expected_revision: u64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationPlanArgs {
    #[arg(long)]
    pub execution_id: String,
    #[arg(long)]
    pub target_version: String,
    #[arg(long, default_value = "")]
    pub transform_digest: String,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationApplyArgs {
    #[arg(long)]
    pub execution_id: String,
    #[arg(long)]
    pub plan_digest: String,
    #[arg(long)]
    pub plan_expires_at: String,
    #[arg(long)]
    pub target_version: String,
    #[arg(long, default_value = "")]
    pub transform_digest: String,
    #[arg(long, required = true)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationReceiptArgs {
    #[arg(long, conflicts_with_all = ["execution_id", "command_id"])]
    pub migration_id: Option<String>,
    #[arg(long, requires = "command_id", conflicts_with = "migration_id")]
    pub execution_id: Option<String>,
    #[arg(long, requires = "execution_id", conflicts_with = "migration_id")]
    pub command_id: Option<String>,
}

struct ExecutionMutationMetadata {
    expected_revision: Option<i64>,
    command_id: Option<String>,
}

impl ExecutionMutationMetadata {
    fn wrap(self, scope: &Value, receipt: &Value) -> Value {
        let principal = Self::principal(receipt);
        let principal_available = !principal.is_null();
        let observed_revision = if receipt.get("status").and_then(Value::as_i64) == Some(1) {
            Value::Null
        } else {
            receipt
                .get("observedRevision")
                .or_else(|| receipt.get("appliedRevision"))
                .or_else(|| receipt.get("revision"))
                .cloned()
                .unwrap_or(Value::Null)
        };
        let command_id = receipt
            .get("commandId")
            .or_else(|| receipt.get("dedupeKey"))
            .cloned()
            .or_else(|| self.command_id.map(Value::String))
            .unwrap_or(Value::Null);
        json!({
            "scope": scope,
            "principal": principal,
            "principalAvailable": principal_available,
            "expectedRevision": self.expected_revision,
            "observedRevision": observed_revision,
            "commandId": command_id,
            "receipt": receipt,
        })
    }

    fn principal(receipt: &Value) -> Value {
        let receipt_principal = receipt.get("principal").filter(|value| !value.is_null());
        let receipt_actor = receipt
            .get("actor")
            .filter(|value| !matches!(value.as_str(), Some("embedded-sdk" | "node-test")));
        receipt_principal
            .or(receipt_actor)
            .or_else(|| {
                receipt
                    .get("batch")
                    .and_then(|batch| batch.get("principal"))
            })
            .filter(|value| !value.is_null())
            .cloned()
            .unwrap_or(Value::Null)
    }
}

impl ExecutionCommand {
    fn mutation_metadata(&self) -> Option<ExecutionMutationMetadata> {
        let (expected_revision, command_id) = match self {
            Self::Pause(args) | Self::Resume(args) | Self::Cancel(args) | Self::Terminate(args) => {
                (Some(args.expected_revision), args.command_id.clone())
            }
            Self::Retry(args) => (Some(args.expected_revision), args.command_id.clone()),
            Self::Capture(args) => (Some(args.expected_revision), args.command_id.clone()),
            Self::Control(args) => (Some(args.expected_revision), args.command_id.clone()),
            Self::Reset(args) if !args.dry_run => {
                (Some(args.expected_revision), args.command_id.clone())
            }
            Self::RestartAsNew(args) if !args.dry_run => {
                (Some(args.expected_revision), args.command_id.clone())
            }
            Self::Signal(args) => (Some(args.expected_revision), args.command_id.clone()),
            Self::Migrate {
                command: MigrationCommand::Apply(args),
            } => (Some(args.expected_revision), args.command_id.clone()),
            Self::Batch {
                command: BatchCommand::Apply(args),
            } => (None, args.command_id.clone()),
            Self::Batch {
                command:
                    BatchCommand::Pause(args) | BatchCommand::Resume(args) | BatchCommand::Cancel(args),
            } => (
                i64::try_from(args.expected_revision).ok(),
                args.command_id.clone(),
            ),
            _ => return None,
        };
        Some(ExecutionMutationMetadata {
            expected_revision,
            command_id,
        })
    }
}

#[derive(Clone, Debug, Subcommand)]
pub enum BreakpointCommand {
    Resume {
        execution_id: String,
        #[arg(long)]
        node: String,
        #[arg(long, value_parser = ["node", "prefix"])]
        mode: String,
        #[arg(long)]
        reason: Option<String>,
        #[arg(long, required = true)]
        expected_revision: i64,
        #[arg(long)]
        command_id: Option<String>,
    },
}

#[derive(Clone, Debug, Args)]
pub struct ResetArgs {
    pub execution_id: String,
    #[arg(long)]
    pub up_to_sequence: u64,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long)]
    pub preview_digest: Option<String>,
    #[arg(long)]
    pub preview_expires_at: Option<String>,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: i64,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct RestartAsNewArgs {
    pub execution_id: String,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long)]
    pub up_to_sequence: Option<u64>,
    #[arg(long)]
    pub target_definition: Option<PathBuf>,
    #[arg(long)]
    pub target_version: Option<String>,
    #[arg(long)]
    pub state_key: Vec<String>,
    #[arg(long)]
    pub invocation_output: Vec<String>,
    #[arg(long)]
    pub promise_view: Vec<String>,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: i64,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub command_id: Option<String>,
    #[arg(long)]
    pub preview_digest: Option<String>,
    #[arg(long)]
    pub preview_expires_at: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct SignalArgs {
    pub execution_id: String,
    #[arg(long)]
    pub node: String,
    #[arg(long, default_value = "{}")]
    pub payload: String,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: i64,
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct PublishEventArgs {
    #[arg(long)]
    pub event_id: Option<String>,
    #[arg(long)]
    pub event_name: String,
    #[arg(long)]
    pub correlation_key: String,
    #[arg(long, default_value = "{}")]
    pub payload: String,
    #[arg(long)]
    pub occurred_at: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum PendingCommand {
    Status { execution_id: String },
    Hold(PendingHoldArgs),
    Release(PendingReleaseArgs),
}

#[derive(Clone, Debug, Args)]
pub struct PendingHoldArgs {
    pub execution_id: String,
    #[arg(long)]
    pub gate_id: String,
    #[arg(long)]
    pub reason: String,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: u64,
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct PendingReleaseArgs {
    pub execution_id: String,
    #[arg(long)]
    pub gate_id: String,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: u64,
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct NodeTestArgs {
    #[arg(long)]
    pub draft_id: String,
    #[arg(long)]
    pub node_id: String,
    #[arg(long, default_value = "{}")]
    pub event: String,
    #[arg(id = "node_context", long = "node-context", default_value = "{}")]
    pub context: String,
    #[arg(long, default_value = "{}")]
    pub config_override: String,
    #[arg(long, default_value = "{}")]
    pub variables: String,
    #[arg(long, default_value = "{}")]
    pub upstream_outputs: String,
    #[arg(long, default_value_t = 30_000)]
    pub timeout_ms: u64,
    #[arg(long)]
    pub use_node_policy: bool,
    #[arg(long, default_value_t = 0)]
    pub expected_revision: i64,
}

pub async fn execute_remote(
    client: &mut ControlClient,
    scope: Scope,
    run_id: &str,
    command: ExecutionCommand,
) -> Result<OutputPayload, OperationError> {
    RemoteExecution {
        client,
        scope,
        run_id,
    }
    .run(command)
    .await
}

struct RemoteExecution<'a> {
    client: &'a mut ControlClient,
    scope: Scope,
    run_id: &'a str,
}

impl RemoteExecution<'_> {
    async fn run(self, command: ExecutionCommand) -> Result<OutputPayload, OperationError> {
        let run_id = self.run_id;
        let mutation_metadata = command.mutation_metadata();
        let scope_metadata = json!({
            "organization": self.scope.organization.clone(),
            "project": self.scope.project.clone(),
            "environment": self.scope.environment.clone(),
        });
        let execution_ref = |execution_id: String| pb::ExecutionRef {
            execution_id,
            run_id: run_id.to_owned(),
        };
        let value = match command {
            ExecutionCommand::Start(_) => {
                return Err(OperationError::Message(
                    "execution start is dispatched through the local/remote start handler".into(),
                ));
            }
            ExecutionCommand::List {
                limit,
                cursor,
                workflow_id,
                statuses,
            } => self.list(limit, cursor, workflow_id, statuses).await?,
            ExecutionCommand::Query {
                limit,
                cursor,
                workflow_ids,
                statuses,
                trace_id,
            } => {
                self.query(limit, cursor, workflow_ids, statuses, trace_id)
                    .await?
            }
            ExecutionCommand::Count {
                workflow_ids,
                pinned_workflow_versions,
                pinned_build_ids,
                statuses,
            } => {
                self.count(
                    workflow_ids,
                    pinned_workflow_versions,
                    pinned_build_ids,
                    statuses,
                )
                .await?
            }
            ExecutionCommand::Get { execution_id } => {
                self.client
                    .get_execution(self.scope, execution_id, run_id.to_owned())
                    .await?
            }
            ExecutionCommand::Trace { execution_id } => {
                self.client
                    .execution_trace(self.scope, execution_ref(execution_id))
                    .await?
            }
            ExecutionCommand::Explain { execution_id, node } => {
                self.client
                    .explain_execution(self.scope, execution_ref(execution_id), node)
                    .await?
            }
            ExecutionCommand::Capture(args) => self.capture(args).await?,
            ExecutionCommand::Timeline {
                execution_id,
                reverse,
                follow,
            } => {
                return self.timeline(execution_id, reverse, follow).await;
            }
            ExecutionCommand::Journal {
                execution_id,
                limit,
                cursor,
                reverse,
            } => {
                self.client
                    .list_timeline_page(
                        self.scope,
                        execution_id,
                        run_id.to_owned(),
                        limit,
                        cursor.unwrap_or_default(),
                        reverse,
                    )
                    .await?
            }
            ExecutionCommand::Watch {
                execution_id,
                after_cursor,
            } => {
                return self.watch(execution_id, after_cursor).await;
            }
            ExecutionCommand::Pause(args) => self.action(args, Action::Pause(pb::Pause {})).await?,
            ExecutionCommand::Resume(args) => {
                self.action(args, Action::Resume(pb::Resume {})).await?
            }
            ExecutionCommand::Cancel(args) => {
                self.action(args, Action::Cancel(pb::Cancel {})).await?
            }
            ExecutionCommand::Terminate(args) => {
                self.action(args, Action::Terminate(pb::Terminate {}))
                    .await?
            }
            ExecutionCommand::Retry(args) => {
                let command_id = args
                    .command_id
                    .unwrap_or_else(|| format!("retry-{}", uuid::Uuid::new_v4()));
                self.client
                    .submit_control_action(
                        self.scope,
                        execution_ref(args.execution_id),
                        pb::ControlAction {
                            action: Some(Action::RerunFrom(pb::RerunFrom { node: args.node })),
                        },
                        args.reason,
                        args.expected_revision,
                        Some(command_id),
                    )
                    .await?
            }
            ExecutionCommand::Migrate { command } => self.migration(command).await?,
            ExecutionCommand::Repin(args) => {
                let command_id = args
                    .command_id
                    .unwrap_or_else(|| format!("repin-{}", uuid::Uuid::new_v4()));
                self.client
                    .repin_execution(
                        self.scope,
                        execution_ref(args.execution_id),
                        args.expected_revision,
                        command_id,
                        args.reason
                            .unwrap_or_else(|| "operator requested execution re-pin".into()),
                    )
                    .await?
            }
            ExecutionCommand::Batch { command } => self.batch(command).await?,
            ExecutionCommand::Control(args) => {
                let action = match args.action {
                    ControlAction::Pause => Action::Pause(pb::Pause {}),
                    ControlAction::Resume => Action::Resume(pb::Resume {}),
                    ControlAction::Cancel => Action::Cancel(pb::Cancel {}),
                    ControlAction::Terminate => Action::Terminate(pb::Terminate {}),
                };
                self.control(args, action).await?
            }
            ExecutionCommand::Breakpoint { command } => match command {
                BreakpointCommand::Resume {
                    execution_id,
                    node,
                    mode,
                    reason,
                    expected_revision,
                    command_id,
                } => {
                    self.client
                        .submit_control_action(
                            self.scope,
                            execution_ref(execution_id.clone()),
                            pb::ControlAction {
                                action: Some(Action::ResumeFromBreakpoint(
                                    pb::ResumeFromBreakpoint {
                                        execution_id,
                                        node_id: node,
                                        mode,
                                    },
                                )),
                            },
                            reason,
                            expected_revision,
                            command_id,
                        )
                        .await?
                }
            },
            ExecutionCommand::Reset(args) => self.reset(args).await?,
            ExecutionCommand::RestartAsNew(args) => self.restart_as_new(args).await?,
            ExecutionCommand::Signal(args) => {
                let payload = parse_json(&args.payload, "signal payload")?;
                let payload_json = serde_json::to_vec(&payload)
                    .map_err(|error| OperationError::Message(error.to_string()))?;
                self.control_action(ControlActionInput {
                    execution_id: args.execution_id,
                    action: Action::WakeWait(pb::WakeWait {
                        node: args.node,
                        payload_json,
                    }),
                    reason: args.reason,
                    expected_revision: args.expected_revision,
                    command_id: args.command_id,
                })
                .await?
            }
            ExecutionCommand::PublishEvent(args) => {
                let payload = parse_json(&args.payload, "event payload")?;
                self.client
                    .publish_event(
                        self.scope,
                        args.event_id
                            .unwrap_or_else(|| format!("event-{}", uuid::Uuid::new_v4())),
                        args.event_name,
                        args.correlation_key,
                        payload,
                        args.occurred_at,
                    )
                    .await?
            }
            ExecutionCommand::Receipt {
                execution_id,
                command_id,
            } => {
                self.client
                    .get_receipt(self.scope, execution_id, run_id.to_owned(), command_id)
                    .await?
            }
            ExecutionCommand::Pending { command } => self.pending(command).await?,
            ExecutionCommand::NodeTest(args) => self.node_test(args).await?,
            ExecutionCommand::ExportReplay { execution_id, out } => {
                let replay = self
                    .client
                    .export_replay(self.scope, execution_ref(execution_id))
                    .await?;
                if let Some(path) = out {
                    let bytes = serde_json::to_vec_pretty(&replay)
                        .map_err(|error| OperationError::Message(error.to_string()))?;
                    FsWrite(&path, bytes).map_err(|source| OperationError::Io {
                        path: path.clone(),
                        source,
                    })?;
                    json!({"written": path, "historyComplete": replay["historyComplete"], "exportedAt": replay["exportedAt"]})
                } else {
                    replay
                }
            }
        };
        let value = match mutation_metadata {
            Some(metadata) => metadata.wrap(&scope_metadata, &value),
            None => value,
        };
        Ok(OutputPayload::Value(value))
    }

    async fn list(
        self,
        limit: u32,
        cursor: Option<String>,
        workflow_id: Option<String>,
        statuses: Vec<String>,
    ) -> Result<Value, OperationError> {
        let Self { client, scope, .. } = self;
        Ok(client
            .query_executions(
                scope,
                limit,
                cursor.unwrap_or_default(),
                workflow_id.into_iter().collect(),
                statuses,
            )
            .await?)
    }

    async fn query(
        self,
        limit: u32,
        cursor: Option<String>,
        workflow_ids: Vec<String>,
        statuses: Vec<String>,
        trace_id: Option<String>,
    ) -> Result<Value, OperationError> {
        let Self { client, scope, .. } = self;
        if let Some(trace_id) = trace_id {
            Ok(client
                .query_executions_by_trace_id(
                    scope,
                    limit,
                    cursor.unwrap_or_default(),
                    workflow_ids,
                    statuses,
                    trace_id,
                )
                .await?)
        } else {
            Ok(client
                .query_executions(
                    scope,
                    limit,
                    cursor.unwrap_or_default(),
                    workflow_ids,
                    statuses,
                )
                .await?)
        }
    }

    async fn count(
        self,
        workflow_ids: Vec<String>,
        pinned_workflow_versions: Vec<String>,
        pinned_build_ids: Vec<String>,
        statuses: Vec<String>,
    ) -> Result<Value, OperationError> {
        let Self { client, scope, .. } = self;
        Ok(client
            .count_executions(
                scope,
                workflow_ids,
                pinned_workflow_versions,
                pinned_build_ids,
                statuses,
            )
            .await?)
    }

    async fn action(
        self,
        args: ActionExecutionArgs,
        action: Action,
    ) -> Result<Value, OperationError> {
        self.control_action(ControlActionInput {
            execution_id: args.execution_id,
            action,
            reason: args.reason,
            expected_revision: args.expected_revision,
            command_id: args.command_id,
        })
        .await
    }

    async fn capture(self, args: CaptureExecutionArgs) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        let execution_ref = pb::ExecutionRef {
            execution_id: args.execution_id,
            run_id: run_id.to_owned(),
        };
        let command_id = args
            .command_id
            .unwrap_or_else(|| format!("capture-{}", uuid::Uuid::new_v4()));
        Ok(client
            .set_execution_capture(
                scope,
                execution_ref,
                matches!(args.outputs, CaptureToggle::On),
                args.expected_revision,
                command_id,
            )
            .await?)
    }

    async fn control(self, args: ControlArgs, action: Action) -> Result<Value, OperationError> {
        self.control_action(ControlActionInput {
            execution_id: args.execution_id,
            action,
            reason: args.reason,
            expected_revision: args.expected_revision,
            command_id: args.command_id,
        })
        .await
    }

    async fn control_action(self, input: ControlActionInput) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        Ok(client
            .submit_control_action(
                scope,
                pb::ExecutionRef {
                    execution_id: input.execution_id,
                    run_id: run_id.to_owned(),
                },
                pb::ControlAction {
                    action: Some(input.action),
                },
                input.reason,
                input.expected_revision,
                input.command_id,
            )
            .await?)
    }

    async fn timeline(
        self,
        execution_id: String,
        reverse: bool,
        follow: bool,
    ) -> Result<OutputPayload, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        if follow {
            let timeline = client
                .list_timeline(
                    scope.clone(),
                    execution_id.clone(),
                    run_id.to_owned(),
                    reverse,
                )
                .await?;
            let after_cursor = timeline
                .get("entries")
                .and_then(Value::as_array)
                .and_then(|entries| entries.last())
                .and_then(|entry| entry.get("sequence"))
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let events = client
                .watch_events(scope, execution_id, run_id.to_owned(), after_cursor)
                .await?;
            return Ok(OutputPayload::Stream(
                IterOnce(timeline).chain(events).collect(),
            ));
        }
        Ok(OutputPayload::Value(
            client
                .list_timeline(scope, execution_id, run_id.to_owned(), reverse)
                .await?,
        ))
    }

    async fn watch(
        self,
        execution_id: String,
        after_cursor: u64,
    ) -> Result<OutputPayload, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        Ok(OutputPayload::Stream(
            client
                .watch_events(scope, execution_id, run_id.to_owned(), after_cursor)
                .await?,
        ))
    }

    async fn migration(self, command: MigrationCommand) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        let execution_ref = |execution_id: String| pb::ExecutionRef {
            execution_id,
            run_id: run_id.to_owned(),
        };
        Ok(match command {
            MigrationCommand::Plan(args) => {
                client
                    .plan_migration(
                        scope,
                        execution_ref(args.execution_id),
                        args.target_version,
                        args.transform_digest,
                    )
                    .await?
            }
            MigrationCommand::Apply(args) => {
                let command_id = args
                    .command_id
                    .unwrap_or_else(|| format!("migration-{}", uuid::Uuid::new_v4()));
                client
                    .apply_migration(pb::ApplyMigrationRequest {
                        scope: Some(scope),
                        execution: Some(execution_ref(args.execution_id)),
                        plan_digest: args.plan_digest,
                        expected_revision: args.expected_revision,
                        command_id,
                        plan_expires_at: args.plan_expires_at,
                        target_version: args.target_version,
                        transform_digest: args.transform_digest,
                    })
                    .await?
            }
            MigrationCommand::Receipt(args) => {
                match (args.migration_id, args.execution_id, args.command_id) {
                    (Some(migration_id), None, None) => {
                        client.migration_receipt(scope, migration_id).await?
                    }
                    (None, Some(execution_id), Some(command_id)) => {
                        client
                            .migration_receipt_by_command(
                                scope,
                                execution_ref(execution_id),
                                command_id,
                            )
                            .await?
                    }
                    _ => {
                        return Err(OperationError::Usage(
                            "provide --migration-id or both --execution-id and --command-id",
                        ));
                    }
                }
            }
        })
    }

    async fn batch(self, command: BatchCommand) -> Result<Value, OperationError> {
        let Self { client, scope, .. } = self;
        Ok(match command {
            BatchCommand::Preview(args) => {
                let args = *args;
                client
                    .preview_batch(
                        scope,
                        pb::BatchSelector {
                            workflow_id: args.workflow_id.unwrap_or_default(),
                            pinned_workflow_version: args.pinned_version.unwrap_or_default(),
                            pinned_build_id: args.pinned_build_id.unwrap_or_default(),
                            statuses: args.statuses,
                            error_codes: args.error_codes,
                            error_classes: args.error_classes,
                            failed_node: args.failed_node.unwrap_or_default(),
                            window: (args.finished_after.is_some()
                                || args.finished_before.is_some())
                            .then_some(pb::TimeRange {
                                from: args.finished_after.unwrap_or_default(),
                                to: args.finished_before.unwrap_or_default(),
                            }),
                        },
                        args.action.to_proto(args.target_version, args.reason)?,
                        args.command_id
                            .unwrap_or_else(|| format!("batch-preview-{}", uuid::Uuid::new_v4())),
                        args.limit,
                    )
                    .await?
            }
            BatchCommand::Apply(args) => {
                let command_id = args
                    .command_id
                    .unwrap_or_else(|| format!("batch-{}", uuid::Uuid::new_v4()));
                client
                    .apply_batch(scope, args.preview_id, args.preview_digest, command_id)
                    .await?
            }
            BatchCommand::Status(args) => {
                if args.batch_id.is_some() == args.command_id.is_some() {
                    return Err(OperationError::Usage(
                        "provide exactly one of --batch-id or --command-id",
                    ));
                }
                client
                    .get_batch(
                        scope,
                        args.batch_id,
                        args.command_id,
                        args.cursor.unwrap_or_default(),
                        args.limit,
                    )
                    .await?
            }
            BatchCommand::Pause(args) => {
                client
                    .control_batch(
                        scope,
                        args.batch_id,
                        args.expected_revision,
                        args.command_id
                            .unwrap_or_else(|| format!("batch-{}", uuid::Uuid::new_v4())),
                        BatchControlAction::Pause,
                    )
                    .await?
            }
            BatchCommand::Resume(args) => {
                client
                    .control_batch(
                        scope,
                        args.batch_id,
                        args.expected_revision,
                        args.command_id
                            .unwrap_or_else(|| format!("batch-{}", uuid::Uuid::new_v4())),
                        BatchControlAction::Resume,
                    )
                    .await?
            }
            BatchCommand::Cancel(args) => {
                client
                    .control_batch(
                        scope,
                        args.batch_id,
                        args.expected_revision,
                        args.command_id
                            .unwrap_or_else(|| format!("batch-{}", uuid::Uuid::new_v4())),
                        BatchControlAction::Cancel,
                    )
                    .await?
            }
        })
    }

    async fn reset(self, args: ResetArgs) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        let execution_ref = |execution_id: String| pb::ExecutionRef {
            execution_id,
            run_id: run_id.to_owned(),
        };
        Ok({
            if args.dry_run {
                client
                    .preview_reset(
                        scope,
                        args.execution_id,
                        run_id.to_owned(),
                        args.up_to_sequence,
                    )
                    .await?
            } else {
                let digest = args.preview_digest.ok_or_else(|| {
                    OperationError::Message(
                        "--preview-digest from a reset preview is required to commit".into(),
                    )
                })?;
                let expires_at = args.preview_expires_at.ok_or_else(|| {
                    OperationError::Message(
                        "--preview-expires-at from a reset preview is required to commit".into(),
                    )
                })?;
                client
                    .reset_to_point(pb::ResetToPointRequest {
                        scope: Some(scope),
                        execution: Some(execution_ref(args.execution_id)),
                        command_id: args.command_id.unwrap_or_default(),
                        expected_revision: args.expected_revision,
                        reason: args.reason.unwrap_or_default(),
                        up_to_sequence: args.up_to_sequence,
                        preview_digest: digest,
                        preview_expires_at: expires_at,
                    })
                    .await?
            }
        })
    }

    async fn restart_as_new(self, args: RestartAsNewArgs) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        let execution_ref = |execution_id: String| pb::ExecutionRef {
            execution_id,
            run_id: run_id.to_owned(),
        };
        Ok({
            let target = args
                .target_definition
                .as_ref()
                .map(|path| operations::read_json_file(path))
                .transpose()?;
            if args.dry_run {
                let up_to_sequence = args.up_to_sequence.ok_or_else(|| {
                    OperationError::Message("--up-to-sequence is required with --dry-run".into())
                })?;
                client
                    .preview_restart(
                        scope,
                        execution_ref(args.execution_id),
                        up_to_sequence,
                        target,
                        args.target_version,
                    )
                    .await?
            } else {
                let target_definition_json = target
                    .as_ref()
                    .map(serde_json::to_vec)
                    .transpose()
                    .map_err(|error| OperationError::Message(error.to_string()))?
                    .unwrap_or_default();
                client
                    .restart_as_new(pb::RestartAsNewRequest {
                        scope: Some(scope),
                        execution: Some(execution_ref(args.execution_id)),
                        command_id: args.command_id.unwrap_or_default(),
                        expected_revision: args.expected_revision,
                        reason: args.reason.unwrap_or_default(),
                        derive: Some(pb::RestartDeriveSelector {
                            state_keys: args.state_key,
                            invocation_outputs: args.invocation_output,
                            promise_views: args.promise_view,
                        }),
                        target_definition_json,
                        target_version: args.target_version.unwrap_or_default(),
                    })
                    .await?
            }
        })
    }

    async fn pending(self, command: PendingCommand) -> Result<Value, OperationError> {
        let Self {
            client,
            scope,
            run_id,
        } = self;
        let execution_ref = |execution_id: String| pb::ExecutionRef {
            execution_id,
            run_id: run_id.to_owned(),
        };
        Ok(match command {
            PendingCommand::Status { execution_id } => {
                client
                    .pending_status(scope, execution_ref(execution_id))
                    .await?
            }
            PendingCommand::Hold(args) => {
                client
                    .hold_pending_gate(
                        scope,
                        execution_ref(args.execution_id),
                        args.gate_id,
                        args.reason,
                        args.expected_revision,
                        args.idempotency_key,
                    )
                    .await?
            }
            PendingCommand::Release(args) => {
                client
                    .release_pending_gate(
                        scope,
                        execution_ref(args.execution_id),
                        args.gate_id,
                        args.expected_revision,
                        args.idempotency_key,
                    )
                    .await?
            }
        })
    }

    async fn node_test(self, args: NodeTestArgs) -> Result<Value, OperationError> {
        let Self { client, scope, .. } = self;
        Ok({
            let json_bytes = |value: &str, label: &str| -> Result<Vec<u8>, OperationError> {
                let value = parse_json(value, label)?;
                serde_json::to_vec(&value)
                    .map_err(|error| OperationError::Message(error.to_string()))
            };
            client
                .start_node_test(pb::StartNodeTestRequest {
                    scope: Some(scope),
                    request_id: format!("node-test-{}", uuid::Uuid::new_v4()),
                    draft_id: args.draft_id,
                    expected_revision: args.expected_revision,
                    node_id: args.node_id,
                    event_json: json_bytes(&args.event, "node-test event")?,
                    context_json: json_bytes(&args.context, "node-test context")?,
                    config_override_json: json_bytes(
                        &args.config_override,
                        "node-test config override",
                    )?,
                    variables_json: json_bytes(&args.variables, "node-test variables")?,
                    upstream_outputs_json: json_bytes(
                        &args.upstream_outputs,
                        "node-test upstream outputs",
                    )?,
                    timeout_ms: args.timeout_ms,
                    use_node_policy: args.use_node_policy,
                })
                .await?
        })
    }
}

struct ControlActionInput {
    execution_id: String,
    action: Action,
    reason: Option<String>,
    expected_revision: i64,
    command_id: Option<String>,
}

fn parse_json(value: &str, label: &str) -> Result<Value, OperationError> {
    serde_json::from_str(value).map_err(|_error| {
        OperationError::Message(format!("invalid {label}: {error}", error = "<redacted>"))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::commands::execution::ExecutionMutationMetadata;

    #[test]
    fn mutation_metadata_exposes_scope_receipt_revision_and_missing_principal() {
        // Arrange
        let metadata = ExecutionMutationMetadata {
            expected_revision: Some(12),
            command_id: Some("migration-command-1".into()),
        };

        // Act
        let output = metadata.wrap(
            &json!({"organization": "test-org", "project": "default", "environment": "production"}),
            &json!({
                "migrationId": "migration-1",
                "commandId": "migration-command-1",
                "appliedRevision": 13
            }),
        );

        // Assert
        assert_eq!(output["scope"]["organization"], "test-org");
        assert_eq!(output["scope"]["project"], "default");
        assert_eq!(output["receipt"]["migrationId"], "migration-1");
        assert_eq!(output["receipt"]["appliedRevision"], 13);
        assert_eq!(output["principal"], serde_json::Value::Null);
        assert_eq!(output["principalAvailable"], false);
        assert_eq!(output["expectedRevision"], 12);
        assert_eq!(output["observedRevision"], 13);
        assert_eq!(output["commandId"], "migration-command-1");
    }

    #[test]
    fn mutation_metadata_projects_receipt_principal_and_applied_revision() {
        // Arrange
        let metadata = ExecutionMutationMetadata {
            expected_revision: Some(12),
            command_id: Some("migration-command-1".into()),
        };

        // Act
        let output = metadata.wrap(
            &json!({"organization": "test-org", "project": "default", "environment": "production"}),
            &json!({
                "principal": "operator@example.test",
                "commandId": "migration-command-1",
                "appliedRevision": 13
            }),
        );

        // Assert
        assert_eq!(output["principal"], "operator@example.test");
        assert_eq!(output["principalAvailable"], true);
        assert_eq!(output["expectedRevision"], 12);
        assert_eq!(output["observedRevision"], 13);
    }

    #[test]
    fn mutation_metadata_does_not_treat_legacy_actor_placeholders_as_principals() {
        // Arrange
        let metadata = ExecutionMutationMetadata {
            expected_revision: Some(12),
            command_id: Some("legacy-command-1".into()),
        };

        // Act
        let output = metadata.wrap(
            &json!({"organization": "test-org", "project": "default", "environment": "production"}),
            &json!({
                "actor": "embedded-sdk",
                "status": 1,
                "appliedRevision": 0,
                "commandId": "legacy-command-1"
            }),
        );

        // Assert
        assert_eq!(output["principal"], serde_json::Value::Null);
        assert_eq!(output["principalAvailable"], false);
        assert_eq!(output["observedRevision"], serde_json::Value::Null);
    }
}
