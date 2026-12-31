use std::fs;
use std::path::PathBuf;

use clap::{Args, Command, Subcommand, ValueEnum};
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::protocol_impl::flektor_control_v1::Scope;
use pb::control_action::Action;
use serde_json::{Value, json};
use tokio::signal::ctrl_c as SignalCtrlC;
use tokio::time::timeout as TimeTimeout;

use crate::client::{BatchControlAction, ControlClient, StartSource, StartedExecution};
use crate::commands::documents::{new_id, parse_json, read_definition, read_json_file};
use crate::commands::follow::{Followed, Follower, Progress, print_event};
use crate::host_error::CliExitCode;
use crate::operation_error::OperationError;
use crate::output::OutputFormat;
use crate::session::{
    Approval, Outcome, Page, RevisionArgs, Session, Subject, scope_details, stop_temporary,
};
use crate::ui::live::LiveView;
use crate::ui::status::Tone;
use crate::ui::view::JsonText;

/// Stands for the execution that started last in the current scope.
const LATEST: &str = "@latest";
const NOT_CANCELLED: &str = "Stopped watching. The execution continues.";

/// How the help of `execution` groups its commands. A test keeps it complete.
const HELP_GROUPS: &[(&str, &[&str])] = &[
    ("Run", &["start", "wait", "watch"]),
    (
        "Inspect",
        &[
            "list", "count", "get", "explain", "trace", "timeline", "journal", "tasks",
        ],
    ),
    (
        "Control",
        &[
            "pause",
            "resume",
            "cancel",
            "terminate",
            "signal",
            "publish-event",
            "pending",
        ],
    ),
    (
        "Recover",
        &[
            "retry",
            "reset",
            "restart-as-new",
            "migrate",
            "repin",
            "batch",
            "receipt",
        ],
    ),
    (
        "Debug",
        &["breakpoint", "capture", "node-test", "export-replay"],
    ),
];

/// Lists the subcommands of `execution` by purpose instead of in one long block.
pub fn grouped_help() -> String {
    let command = ExecutionCommand::augment_subcommands(Command::new("execution"));
    let mut text = String::from("{about-with-newline}\n{usage-heading} {usage}\n");
    for (group, names) in HELP_GROUPS {
        text.push_str(&["\n", group, ":\n"].concat());
        for name in *names {
            let about = command
                .find_subcommand(name)
                .and_then(Command::get_about)
                .map(ToString::to_string)
                .unwrap_or_default();
            text.push_str(&format!("  {name:<16}{about}\n"));
        }
    }
    text.push_str("\nGlobal options:\n{options}{after-help}");
    text
}

#[derive(Clone, Debug, Subcommand)]
pub enum ExecutionCommand {
    /// Start an execution and wait for its result
    #[command(
        after_help = "Examples:\n  flektorctl execution start order.yaml --input '{\"id\": 7}'\n  flektorctl --context dev execution start --workflow orders --tag stable --detach\n  cat input.json | flektorctl execution start order.yaml --input-file -"
    )]
    Start(StartArgs),
    /// Wait for the end of an execution and print its result
    #[command(
        after_help = "Examples:\n  flektorctl execution wait exec-123\n  flektorctl --timeout 5m execution wait @latest"
    )]
    Wait {
        /// Execution identifier, or @latest
        execution_id: String,
    },
    /// List executions, newest first
    #[command(
        after_help = "Examples:\n  flektorctl execution list --workflow-id invoices --status FAILED\n  flektorctl execution list --trace-id 4bf92f3577b34da6a3ce929d0e0e4736\n  flektorctl execution list --all --output json"
    )]
    List(ListArgs),
    /// Count executions
    #[command(
        after_help = "Examples:\n  flektorctl execution count --workflow-id invoices --status FAILED --output json"
    )]
    Count {
        /// Count only this workflow; repeat it for more
        #[arg(long = "workflow-id")]
        workflow_ids: Vec<String>,
        /// Count only executions of this version; repeat it for more
        #[arg(long = "pinned-version")]
        pinned_workflow_versions: Vec<String>,
        /// Count only executions on this worker build; repeat it for more
        #[arg(long = "pinned-build-id")]
        pinned_build_ids: Vec<String>,
        /// Count only this status; repeat it for more
        #[arg(long = "status")]
        statuses: Vec<String>,
    },
    /// Show one execution
    Get {
        /// Execution identifier, or @latest
        execution_id: String,
    },
    /// Show the nodes of an execution, with attempts and durations
    #[command(after_help = "Examples:\n  flektorctl execution trace exec-123 --output json")]
    Trace {
        /// Execution identifier, or @latest
        execution_id: String,
    },
    /// Explain why an execution failed or is waiting
    #[command(
        after_help = "Examples:\n  flektorctl execution explain exec-123\n  flektorctl execution explain @latest --node confirm"
    )]
    Explain {
        /// Execution identifier, or @latest
        execution_id: String,
        /// Explain only this node
        #[arg(long)]
        node: Option<String>,
    },
    /// Show the human tasks of an execution
    Tasks {
        /// Execution identifier, or @latest
        execution_id: String,
    },
    /// Turn the recording of node outputs on or off
    #[command(
        after_help = "Examples:\n  flektorctl execution capture exec-123 --outputs on --expected-revision 17"
    )]
    Capture(CaptureExecutionArgs),
    /// Show what happened in an execution, in order
    Timeline {
        /// Execution identifier, or @latest
        execution_id: String,
        /// Show the newest entries first
        #[arg(long, conflicts_with = "follow")]
        reverse: bool,
        /// Keep printing new entries until the execution ends
        #[arg(long)]
        follow: bool,
    },
    /// Read the timeline page by page
    #[command(
        after_help = "Examples:\n  flektorctl execution journal exec-123 --limit 100 --output json"
    )]
    Journal {
        /// Execution identifier, or @latest
        execution_id: String,
        /// Maximum number of entries in one page
        #[arg(long, default_value_t = 256)]
        limit: u32,
        /// Continue from a cursor returned earlier
        #[arg(long)]
        cursor: Option<String>,
        /// Read the newest entries first
        #[arg(long)]
        reverse: bool,
    },
    /// Watch an execution until it ends
    #[command(
        after_help = "Examples:\n  flektorctl execution watch exec-123\n  flektorctl execution watch @latest --compact\n  flektorctl execution watch exec-123 --output json"
    )]
    Watch {
        /// Execution identifier, or @latest
        execution_id: String,
        /// Print only the events after this cursor
        #[arg(long, default_value_t = 0)]
        after_cursor: u64,
        /// Show only the active and failed nodes
        #[arg(long)]
        compact: bool,
    },
    /// Stop starting new nodes
    Pause(ActionExecutionArgs),
    /// Continue a paused execution
    Resume(ActionExecutionArgs),
    /// Ask the execution to stop and to compensate its work
    Cancel(ActionExecutionArgs),
    /// Stop the execution at once, without compensation
    Terminate(ActionExecutionArgs),
    /// Run a failed node again, and the nodes after it
    #[command(
        after_help = "Examples:\n  flektorctl execution retry exec-123 --node charge --expected-revision 12 --command-id retry-001"
    )]
    Retry(RetryExecutionArgs),
    /// Move an execution to another workflow version
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0\n  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001 --yes"
    )]
    Migrate {
        #[command(subcommand)]
        command: MigrationCommand,
    },
    /// Move an execution to the current worker build
    #[command(
        after_help = "Examples:\n  flektorctl execution repin exec-123 --expected-revision 41 --command-id repin-001"
    )]
    Repin(ActionExecutionArgs),
    /// Apply one action to many executions
    #[command(
        after_help = "Examples:\n  flektorctl execution batch preview --action rerun-from-failed-node --failed-node charge\n  flektorctl execution batch preview --action migrate --target-version 2.0.0 --workflow-id invoices --pinned-version 1.0.0\n  flektorctl execution batch apply --preview-id preview-123 --preview-digest sha256:... --command-id batch-001 --yes\n  flektorctl execution batch status --command-id batch-001"
    )]
    Batch {
        #[command(subcommand)]
        command: BatchCommand,
    },
    /// Continue from a breakpoint
    Breakpoint {
        #[command(subcommand)]
        command: BreakpointCommand,
    },
    /// Return an execution to an earlier point of its history
    #[command(
        after_help = "Examples:\n  flektorctl execution reset exec-123 --up-to-sequence 40 --dry-run\n  flektorctl execution reset exec-123 --up-to-sequence 40 --preview-digest sha256:... --preview-expires-at 2026-10-24T12:00:00Z --expected-revision 12 --yes"
    )]
    Reset(ResetArgs),
    /// Start a new execution from the state of another one
    RestartAsNew(RestartAsNewArgs),
    /// Wake a node that waits for a signal
    Signal(SignalArgs),
    /// Publish an event for the executions that wait for it
    #[command(
        after_help = "Examples:\n  flektorctl execution publish-event --event-name payment.confirmed --correlation-key order-7 --payload '{\"ok\": true}'"
    )]
    PublishEvent(PublishEventArgs),
    /// Show the recorded result of a command
    Receipt {
        /// Execution identifier, or @latest
        execution_id: String,
        /// Identifier of the command to look up
        command_id: String,
    },
    /// Hold or release the gates of an execution that has not started
    Pending {
        #[command(subcommand)]
        command: PendingCommand,
    },
    /// Run one node of a draft on its own
    NodeTest(NodeTestArgs),
    /// Export the history of an execution to check or replay it
    ExportReplay {
        /// Execution identifier, or @latest
        execution_id: String,
        /// File to write [default: standard output]
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, Args)]
pub struct StartArgs {
    /// JSON or YAML workflow definition
    #[arg(required_unless_present = "workflow", conflicts_with = "workflow")]
    pub definition_file: Option<PathBuf>,
    /// Registered workflow to start instead of a file
    #[arg(long, value_name = "WORKFLOW_ID")]
    pub workflow: Option<String>,
    /// Version of the registered workflow
    #[arg(long, requires = "workflow", conflicts_with = "tag")]
    pub version: Option<String>,
    /// Tag of the registered workflow
    #[arg(long, requires = "workflow")]
    pub tag: Option<String>,
    /// Input as JSON
    #[arg(long, value_name = "JSON", conflicts_with = "input_file")]
    pub input: Option<String>,
    /// File with the input as JSON; - reads standard input
    #[arg(long, value_name = "FILE")]
    pub input_file: Option<PathBuf>,
    /// Identifier of the new execution [default: generated]
    #[arg(long)]
    pub id: Option<String>,
    /// Print the identifier and do not wait for the result
    #[arg(long)]
    pub detach: bool,
}

#[derive(Clone, Debug, Args)]
pub struct ListArgs {
    /// Read every page
    #[arg(long, conflicts_with = "cursor")]
    pub all: bool,
    /// Maximum number of executions in one page
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    /// Continue from a cursor returned earlier
    #[arg(long)]
    pub cursor: Option<String>,
    /// Show only this workflow; repeat it for more
    #[arg(long = "workflow-id")]
    pub workflow_ids: Vec<String>,
    /// Show only this status; repeat it for more
    #[arg(long = "status")]
    pub statuses: Vec<String>,
    /// Show only the executions of this trace
    #[arg(long)]
    pub trace_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ActionExecutionArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

/// How a change is recorded.
#[derive(Clone, Debug, Args)]
pub struct CommandArgs {
    /// Why the change is made; recorded with the command
    #[arg(long)]
    pub reason: Option<String>,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct RetryExecutionArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Node to run again
    #[arg(long)]
    pub node: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CaptureToggle {
    On,
    Off,
}

#[derive(Clone, Debug, Args)]
pub struct CaptureExecutionArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Whether the Host records node outputs
    #[arg(long, value_enum)]
    pub outputs: CaptureToggle,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum MigrationCommand {
    /// Check a migration and get its digest
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate plan --execution-id exec-123 --target-version 2.0.0"
    )]
    Plan(MigrationPlanArgs),
    /// Apply a migration that was planned
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate apply --execution-id exec-123 --plan-digest sha256:... --plan-expires-at 2026-10-24T12:00:00Z --target-version 2.0.0 --expected-revision 12 --command-id migration-001 --yes"
    )]
    Apply(MigrationApplyArgs),
    /// Show the recorded result of a migration
    #[command(
        after_help = "Examples:\n  flektorctl execution migrate receipt --migration-id migration-001\n  flektorctl execution migrate receipt --execution-id exec-123 --command-id migration-001"
    )]
    Receipt(MigrationReceiptArgs),
}

#[derive(Clone, Debug, Subcommand)]
pub enum BatchCommand {
    /// Select executions and show what the action would change
    Preview(Box<BatchPreviewArgs>),
    /// Apply the action to the executions of a preview
    Apply(BatchApplyArgs),
    /// Show the progress of a batch
    Status(BatchStatusArgs),
    /// Pause a batch
    Pause(BatchControlArgs),
    /// Continue a paused batch
    Resume(BatchControlArgs),
    /// Stop a batch; finished items stay as they are
    Cancel(BatchControlArgs),
}

#[derive(Clone, Copy, Debug, ValueEnum)]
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
    /// Action to apply
    #[arg(long, value_enum)]
    pub action: BatchActionArg,
    /// Workflow version to migrate to, with --action migrate
    #[arg(long)]
    pub target_version: Option<String>,
    /// Why, with --action cancel or terminate
    #[arg(long)]
    pub reason: Option<String>,
    /// Select only this workflow
    #[arg(long)]
    pub workflow_id: Option<String>,
    /// Select only executions of this version
    #[arg(long)]
    pub pinned_version: Option<String>,
    /// Select only executions on this worker build
    #[arg(long)]
    pub pinned_build_id: Option<String>,
    /// Select only this status; repeat it for more
    #[arg(long = "status")]
    pub statuses: Vec<String>,
    /// Select only this error code; repeat it for more
    #[arg(long = "error-code")]
    pub error_codes: Vec<String>,
    /// Select only this error class; repeat it for more
    #[arg(long = "error-class")]
    pub error_classes: Vec<String>,
    /// Select only executions that failed at this node
    #[arg(long)]
    pub failed_node: Option<String>,
    /// Select only executions that finished after this time, in RFC 3339
    #[arg(long)]
    pub finished_after: Option<String>,
    /// Select only executions that finished before this time, in RFC 3339
    #[arg(long)]
    pub finished_before: Option<String>,
    /// Maximum number of executions to show
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct BatchApplyArgs {
    /// Identifier from the preview
    #[arg(long)]
    pub preview_id: String,
    /// Digest from the preview
    #[arg(long)]
    pub preview_digest: String,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct BatchStatusArgs {
    /// Batch identifier
    #[arg(long, conflicts_with = "command_id")]
    pub batch_id: Option<String>,
    /// Identifier of the command that applied the batch
    #[arg(long, required_unless_present = "batch_id")]
    pub command_id: Option<String>,
    /// Continue from a cursor returned earlier
    #[arg(long)]
    pub cursor: Option<String>,
    /// Maximum number of items in one page
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
}

#[derive(Clone, Debug, Args)]
pub struct BatchControlArgs {
    /// Batch identifier
    pub batch_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationPlanArgs {
    /// Execution identifier, or @latest
    #[arg(long)]
    pub execution_id: String,
    /// Workflow version to migrate to
    #[arg(long)]
    pub target_version: String,
    /// Digest of the state transform, when the migration needs one
    #[arg(long, default_value = "", hide_default_value = true)]
    pub transform_digest: String,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationApplyArgs {
    /// Execution identifier, or @latest
    #[arg(long)]
    pub execution_id: String,
    /// Digest from the plan
    #[arg(long)]
    pub plan_digest: String,
    /// Expiry time from the plan
    #[arg(long)]
    pub plan_expires_at: String,
    /// Workflow version to migrate to
    #[arg(long)]
    pub target_version: String,
    /// Digest of the state transform, when the migration needs one
    #[arg(long, default_value = "", hide_default_value = true)]
    pub transform_digest: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct MigrationReceiptArgs {
    /// Migration identifier
    #[arg(long, conflicts_with_all = ["execution_id", "command_id"])]
    pub migration_id: Option<String>,
    /// Execution identifier, or @latest; needs --command-id
    #[arg(long, requires = "command_id")]
    pub execution_id: Option<String>,
    /// Identifier of the command that applied the migration
    #[arg(long, requires = "execution_id")]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum BreakpointCommand {
    /// Continue an execution that stopped at a breakpoint
    Resume(BreakpointResumeArgs),
}

#[derive(Clone, Debug, Args)]
pub struct BreakpointResumeArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Node with the breakpoint
    #[arg(long)]
    pub node: String,
    /// Continue only this node, or everything that waits before it
    #[arg(long, value_parser = ["node", "prefix"])]
    pub mode: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

#[derive(Clone, Debug, Args)]
pub struct ResetArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Last history entry to keep
    #[arg(long)]
    pub up_to_sequence: u64,
    /// Show what the reset would change, and get its digest
    #[arg(long)]
    pub dry_run: bool,
    /// Digest from the dry run
    #[arg(long, required_unless_present = "dry_run")]
    pub preview_digest: Option<String>,
    /// Expiry time from the dry run
    #[arg(long, required_unless_present = "dry_run")]
    pub preview_expires_at: Option<String>,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

#[derive(Clone, Debug, Args)]
pub struct RestartAsNewArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Show what the new execution would reuse
    #[arg(long, requires = "up_to_sequence")]
    pub dry_run: bool,
    /// Last history entry to consider, with --dry-run
    #[arg(long, requires = "dry_run")]
    pub up_to_sequence: Option<u64>,
    /// JSON or YAML definition of the new execution [default: the same one]
    #[arg(long, value_name = "FILE")]
    pub target_definition: Option<PathBuf>,
    /// Workflow version of the new execution [default: the same one]
    #[arg(long)]
    pub target_version: Option<String>,
    /// State key to copy; repeat it for more
    #[arg(long)]
    pub state_key: Vec<String>,
    /// Node output to copy; repeat it for more
    #[arg(long)]
    pub invocation_output: Vec<String>,
    /// Promise result to copy; repeat it for more
    #[arg(long)]
    pub promise_view: Vec<String>,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

#[derive(Clone, Debug, Args)]
pub struct SignalArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Node that waits
    #[arg(long)]
    pub node: String,
    /// Data for the node, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub payload: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    #[command(flatten)]
    pub command: CommandArgs,
}

#[derive(Clone, Debug, Args)]
pub struct PublishEventArgs {
    /// Identifier that makes a repeated event safe [default: generated]
    #[arg(long)]
    pub event_id: Option<String>,
    /// Name of the event
    #[arg(long)]
    pub event_name: String,
    /// Key that selects the waiting executions
    #[arg(long)]
    pub correlation_key: String,
    /// Data of the event, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub payload: String,
    /// When it happened, in RFC 3339 [default: now]
    #[arg(long)]
    pub occurred_at: Option<String>,
}

#[derive(Clone, Debug, Subcommand)]
pub enum PendingCommand {
    /// Show the gates of an execution
    Status {
        /// Execution identifier, or @latest
        execution_id: String,
    },
    /// Keep an execution from starting
    Hold(PendingHoldArgs),
    /// Let a held execution start
    Release(PendingReleaseArgs),
}

#[derive(Clone, Debug, Args)]
pub struct PendingHoldArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Gate to hold
    #[arg(long)]
    pub gate_id: String,
    /// Why the execution must wait
    #[arg(long)]
    pub reason: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct PendingReleaseArgs {
    /// Execution identifier, or @latest
    pub execution_id: String,
    /// Gate to release
    #[arg(long)]
    pub gate_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct NodeTestArgs {
    /// Draft that contains the node
    #[arg(long)]
    pub draft_id: String,
    /// Node to run
    #[arg(long)]
    pub node_id: String,
    /// Event that the node receives, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub event: String,
    /// Context that the node receives, as JSON
    #[arg(
        id = "node_context",
        long = "node-context",
        value_name = "JSON",
        default_value = "{}"
    )]
    pub context: String,
    /// Configuration that replaces the one of the node, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub config_override: String,
    /// Workflow variables, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub variables: String,
    /// Outputs of the earlier nodes, as JSON
    #[arg(long, value_name = "JSON", default_value = "{}")]
    pub upstream_outputs: String,
    /// Maximum time for the node, in milliseconds
    #[arg(long, default_value_t = 30_000)]
    pub timeout_ms: u64,
    /// Apply the retry and timeout policy of the node
    #[arg(long)]
    pub use_node_policy: bool,
    /// Revision of the draft to test
    #[arg(long)]
    pub expected_revision: i64,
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
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Start(_) => "execution start",
            Self::Wait { .. } => "execution wait",
            Self::List(_) => "execution list",
            Self::Count { .. } => "execution count",
            Self::Get { .. } => "execution get",
            Self::Trace { .. } => "execution trace",
            Self::Explain { .. } => "execution explain",
            Self::Tasks { .. } => "execution tasks",
            Self::Capture(_) => "execution capture",
            Self::Timeline { .. } => "execution timeline",
            Self::Journal { .. } => "execution journal",
            Self::Watch { .. } => "execution watch",
            Self::Pause(_) => "execution pause",
            Self::Resume(_) => "execution resume",
            Self::Cancel(_) => "execution cancel",
            Self::Terminate(_) => "execution terminate",
            Self::Retry(_) => "execution retry",
            Self::Migrate { command } => match command {
                MigrationCommand::Plan(_) => "execution migrate plan",
                MigrationCommand::Apply(_) => "execution migrate apply",
                MigrationCommand::Receipt(_) => "execution migrate receipt",
            },
            Self::Repin(_) => "execution repin",
            Self::Batch { command } => match command {
                BatchCommand::Preview(_) => "execution batch preview",
                BatchCommand::Apply(_) => "execution batch apply",
                BatchCommand::Status(_) => "execution batch status",
                BatchCommand::Pause(_) => "execution batch pause",
                BatchCommand::Resume(_) => "execution batch resume",
                BatchCommand::Cancel(_) => "execution batch cancel",
            },
            Self::Breakpoint { .. } => "execution breakpoint resume",
            Self::Reset(_) => "execution reset",
            Self::RestartAsNew(_) => "execution restart-as-new",
            Self::Signal(_) => "execution signal",
            Self::PublishEvent(_) => "execution publish-event",
            Self::Receipt { .. } => "execution receipt",
            Self::Pending { command } => match command {
                PendingCommand::Status { .. } => "execution pending status",
                PendingCommand::Hold(_) => "execution pending hold",
                PendingCommand::Release(_) => "execution pending release",
            },
            Self::NodeTest(_) => "execution node-test",
            Self::ExportReplay { .. } => "execution export-replay",
        }
    }

    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Outcome, OperationError> {
        let value = match self {
            Self::Start(args) => return args.execute(session).await,
            Self::Wait { execution_id } => {
                return ExecutionHost::wait(session, &execution_id).await;
            }
            Self::Watch {
                execution_id,
                after_cursor,
                compact,
            } => return ExecutionHost::watch(session, &execution_id, after_cursor, compact).await,
            Self::Timeline {
                execution_id,
                reverse,
                follow,
            } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                if follow {
                    return host.follow_timeline(session, execution).await;
                }
                host.client
                    .list_timeline(
                        host.scope,
                        execution.execution_id,
                        execution.run_id,
                        reverse,
                    )
                    .await?
            }
            Self::Tasks { execution_id } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client.list_human_tasks(host.scope, execution).await?
            }
            Self::List(args) => args.execute(session).await?,
            Self::Count {
                workflow_ids,
                pinned_workflow_versions,
                pinned_build_ids,
                statuses,
            } => {
                let mut host = ExecutionHost::connect(session).await?;
                host.client
                    .count_executions(
                        host.scope,
                        workflow_ids,
                        pinned_workflow_versions,
                        pinned_build_ids,
                        statuses,
                    )
                    .await?
            }
            Self::Get { execution_id } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client
                    .get_execution(host.scope, execution.execution_id, execution.run_id)
                    .await?
            }
            Self::Trace { execution_id } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client.execution_trace(host.scope, execution).await?
            }
            Self::Explain { execution_id, node } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client
                    .explain_execution(host.scope, execution, node)
                    .await?
            }
            Self::Journal {
                execution_id,
                limit,
                cursor,
                reverse,
            } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client
                    .list_timeline_page(
                        host.scope,
                        execution.execution_id,
                        execution.run_id,
                        limit,
                        cursor.unwrap_or_default(),
                        reverse,
                    )
                    .await?
            }
            Self::Receipt {
                execution_id,
                command_id,
            } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                host.client
                    .get_receipt(
                        host.scope,
                        execution.execution_id,
                        execution.run_id,
                        command_id,
                    )
                    .await?
            }
            Self::ExportReplay { execution_id, out } => {
                export_replay(session, &execution_id, out).await?
            }
            Self::Pause(args) => {
                args.submit(
                    session,
                    "Pause execution",
                    false,
                    Action::Pause(pb::Pause {}),
                )
                .await?
            }
            Self::Resume(args) => {
                args.submit(
                    session,
                    "Resume execution",
                    false,
                    Action::Resume(pb::Resume {}),
                )
                .await?
            }
            Self::Cancel(args) => {
                args.submit(
                    session,
                    "Cancel execution",
                    true,
                    Action::Cancel(pb::Cancel {}),
                )
                .await?
            }
            Self::Terminate(args) => {
                args.submit(
                    session,
                    "Terminate execution",
                    true,
                    Action::Terminate(pb::Terminate {}),
                )
                .await?
            }
            Self::Retry(args) => {
                let mut command = args.command;
                command.command_id.get_or_insert_with(|| new_id("retry"));
                ActionExecutionArgs {
                    execution_id: args.execution_id,
                    revision: args.revision,
                    command,
                }
                .submit(
                    session,
                    "Retry node",
                    false,
                    Action::RerunFrom(pb::RerunFrom { node: args.node }),
                )
                .await?
            }
            Self::Signal(args) => {
                let payload_json = json_bytes(&args.payload, "--payload")?;
                ActionExecutionArgs {
                    execution_id: args.execution_id,
                    revision: args.revision,
                    command: args.command,
                }
                .submit(
                    session,
                    "Signal execution",
                    false,
                    Action::WakeWait(pb::WakeWait {
                        node: args.node,
                        payload_json,
                    }),
                )
                .await?
            }
            Self::Breakpoint {
                command: BreakpointCommand::Resume(args),
            } => args.execute(session).await?,
            Self::Capture(args) => args.execute(session).await?,
            Self::Repin(args) => {
                let mut change =
                    ExecutionChange::prepare(session, &args.execution_id, args.revision, false)
                        .await?;
                let revision = change.settle(session, "Re-pin execution").await?;
                let command_id = args.command.command_id.unwrap_or_else(|| new_id("repin"));
                let ExecutionHost { client, scope, .. } = &mut change.host;
                client
                    .repin_execution(
                        scope.clone(),
                        change.execution,
                        revision,
                        command_id,
                        args.command
                            .reason
                            .unwrap_or_else(|| "operator requested execution re-pin".into()),
                    )
                    .await?
            }
            Self::Migrate { command } => command.execute(session).await?,
            Self::Batch { command } => command.execute(session).await?,
            Self::Reset(args) => args.execute(session).await?,
            Self::RestartAsNew(args) => args.execute(session).await?,
            Self::Pending { command } => command.execute(session).await?,
            Self::PublishEvent(args) => {
                let payload = parse_json(&args.payload, "--payload")?;
                let mut host = ExecutionHost::connect(session).await?;
                host.client
                    .publish_event(
                        host.scope,
                        args.event_id.unwrap_or_else(|| new_id("event")),
                        args.event_name,
                        args.correlation_key,
                        payload,
                        args.occurred_at,
                    )
                    .await?
            }
            Self::NodeTest(args) => args.execute(session).await?,
        };
        Ok(Outcome::Show(value))
    }
}

/// A connection to the Host that keeps the executions of the selected scope.
struct ExecutionHost {
    client: ControlClient,
    scope: Scope,
    run_id: String,
    /// The context and scope, as a confirmation shows them.
    place: [(&'static str, String); 2],
}

impl ExecutionHost {
    async fn connect(session: &Session<'_, '_>) -> Result<Self, OperationError> {
        let context = session.context()?;
        let scope = context.scope()?;
        Ok(Self {
            client: session.host(&context).await?,
            place: scope_details(&context, &scope),
            run_id: context.run_id,
            scope,
        })
    }

    /// Finds the execution that the user named. For `@latest` it says which one it chose.
    async fn select(
        &mut self,
        session: &mut Session<'_, '_>,
        execution_id: &str,
    ) -> Result<pb::ExecutionRef, OperationError> {
        if execution_id != LATEST {
            return Ok(pb::ExecutionRef {
                execution_id: execution_id.to_owned(),
                run_id: self.run_id.clone(),
            });
        }
        let page = self
            .client
            .query_executions(
                self.scope.clone(),
                1,
                String::new(),
                Vec::new(),
                Vec::new(),
                true,
            )
            .await?;
        if page["partial"] == true {
            return Err(OperationError::Usage(
                "this Host cannot tell which execution is the latest one; pass its identifier",
            ));
        }
        let latest = page
            .pointer("/executions/0/execution")
            .ok_or(OperationError::NoExecutions)?;
        let execution = pb::ExecutionRef {
            execution_id: latest.text_at("executionId"),
            run_id: latest.text_at("runId"),
        };
        session
            .console
            .notice(&["Latest execution: ", &execution.execution_id].concat());
        Ok(execution)
    }

    /// Reads the execution as it is now, for a confirmation.
    async fn subject(&mut self, execution: &pb::ExecutionRef) -> Result<Subject, OperationError> {
        let detail = self
            .client
            .get_execution(
                self.scope.clone(),
                execution.execution_id.clone(),
                execution.run_id.clone(),
            )
            .await?;
        let summary = detail.get("summary").ok_or(OperationError::Internal)?;
        let mut details = vec![(
            "Execution",
            [
                &execution.execution_id,
                " (",
                &summary.text_at("workflowId"),
                ", ",
                &summary.text_at("status"),
                ")",
            ]
            .concat(),
        )];
        details.extend(self.place.iter().cloned());
        Subject::new(details, summary)
    }
}

/// One change to one execution, from its checks to the revision that is sent.
struct ExecutionChange {
    host: ExecutionHost,
    execution: pb::ExecutionRef,
    approval: Approval,
}

impl ExecutionChange {
    /// Checks the options first, so a script fails before it connects.
    async fn prepare(
        session: &mut Session<'_, '_>,
        execution_id: &str,
        revision: RevisionArgs,
        high_risk: bool,
    ) -> Result<Self, OperationError> {
        let approval = session.plan_change(high_risk, execution_id == LATEST, revision)?;
        let mut host = ExecutionHost::connect(session).await?;
        let execution = host.select(session, execution_id).await?;
        Ok(Self {
            host,
            execution,
            approval,
        })
    }

    async fn settle(
        &mut self,
        session: &mut Session<'_, '_>,
        title: &str,
    ) -> Result<i64, OperationError> {
        let Self {
            host,
            execution,
            approval,
        } = self;
        session
            .settle_change(*approval, title, async || host.subject(execution).await)
            .await
    }
}

/// Adds the scope, the principal and the revisions to the receipt of a change.
fn change_output(
    scope: &Scope,
    expected_revision: Option<i64>,
    command_id: Option<String>,
    receipt: &Value,
) -> Value {
    ExecutionMutationMetadata {
        expected_revision,
        command_id,
    }
    .wrap(
        &json!({
            "organization": scope.organization,
            "project": scope.project,
            "environment": scope.environment,
        }),
        receipt,
    )
}

fn json_bytes(text: &str, label: &'static str) -> Result<Vec<u8>, OperationError> {
    serde_json::to_vec(&parse_json(text, label)?).map_err(|_| OperationError::Internal)
}

impl StartArgs {
    /// Waits for the result that `start` already asked for.
    async fn wait_for_start(
        session: &Session<'_, '_>,
        started: &mut StartedExecution,
    ) -> Result<Value, OperationError> {
        let limit = session.timeout;
        let finish = async {
            match limit {
                Some(limit) => TimeTimeout(limit, started.finish())
                    .await
                    .map_err(|_| OperationError::WaitTimeout { resume: None })?,
                None => started.finish().await,
            }
            .map_err(|error| {
                if error.is_connection_loss() {
                    OperationError::HostUnavailable
                } else {
                    error.into()
                }
            })
        };
        tokio::select! {
            _ = SignalCtrlC() => Err(OperationError::WaitInterrupted { resume: None }),
            result = finish => result,
        }
    }

    async fn execute(mut self, session: &mut Session<'_, '_>) -> Result<Outcome, OperationError> {
        let source = self.source()?;
        let input = self.read_input(session)?;
        let context = session.context()?;
        if context.starts_locally() && (self.detach || self.workflow.is_some()) {
            return Err(OperationError::HostRequired);
        }
        let scope = context.scope()?;
        let (mut client, process) = session.host_or_temporary(&context).await?;
        let resumable = process.is_none();
        let result = self
            .run(
                session,
                &mut client,
                scope,
                context.run_id,
                source,
                &input,
                resumable,
            )
            .await;
        let stopped = stop_temporary(process).await;
        let outcome = result?;
        stopped?;
        Ok(outcome)
    }

    fn source(&mut self) -> Result<StartSource, OperationError> {
        match (&self.workflow, &self.definition_file) {
            (Some(workflow_id), _) => Ok(StartSource::Registered {
                workflow_id: workflow_id.clone(),
                version: self.version.take(),
                tag: self.tag.take(),
            }),
            (None, Some(path)) => Ok(StartSource::Definition(read_definition(path)?)),
            (None, None) => Err(OperationError::Usage(
                "pass a definition file or --workflow",
            )),
        }
    }

    fn read_input(&self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match (&self.input, &self.input_file) {
            (Some(text), _) => parse_json(text, "--input"),
            (None, Some(path)) if path.as_os_str() == "-" => {
                parse_json(&session.console.read_input()?, "standard input")
            }
            (None, Some(path)) => read_json_file(path),
            (None, None) => Ok(json!({})),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The start needs its own connection, which can be temporary"
    )]
    async fn run(
        self,
        session: &mut Session<'_, '_>,
        client: &mut ControlClient,
        scope: Scope,
        run_id: String,
        source: StartSource,
        input: &Value,
        resumable: bool,
    ) -> Result<Outcome, OperationError> {
        let mut started = client
            .start(scope.clone(), source, input, self.id, run_id, !self.detach)
            .await?;
        let execution = pb::ExecutionRef {
            execution_id: started.submission.text_at("execution.executionId"),
            run_id: started.submission.text_at("execution.runId"),
        };
        let watch = session.follow_up(&["execution watch ", &execution.execution_id].concat());
        if self.detach {
            session.console.notice(&["Follow it: ", &watch].concat());
            return Ok(Outcome::Show(started.submission.clone()));
        }
        session.console.notice(
            &[
                "Started ",
                &execution.execution_id,
                ". Waiting for the result...",
            ]
            .concat(),
        );
        let resume = resumable
            .then(|| session.follow_up(&["execution wait ", &execution.execution_id].concat()));
        let result = match Self::wait_for_start(session, &mut started).await {
            Err(OperationError::WaitTimeout { .. }) => {
                return Err(OperationError::WaitTimeout { resume });
            }
            Err(OperationError::WaitInterrupted { .. }) => {
                return Err(OperationError::WaitInterrupted { resume });
            }
            Err(OperationError::HostUnavailable) if resumable => {
                return ExecutionHost::wait_for_end(session, client, scope, execution).await;
            }
            result => result?,
        };
        Ok(ExecutionHost::finished_outcome(
            session, &execution, result, resumable,
        ))
    }
}

impl ExecutionHost {
    /// Prints the result and fails the command when the execution did not succeed.
    fn finished_outcome(
        session: &mut Session<'_, '_>,
        execution: &pb::ExecutionRef,
        result: Value,
        inspectable: bool,
    ) -> Outcome {
        if Tone::finished(&result.text_at("status")) == Some(true) {
            return Outcome::Show(result);
        }
        if inspectable {
            let explain =
                session.follow_up(&["execution explain ", &execution.execution_id].concat());
            session.console.notice(&["See why: ", &explain].concat());
        }
        Outcome::ShowWith(result, CliExitCode::ExecutionFailed)
    }

    async fn wait(
        session: &mut Session<'_, '_>,
        execution_id: &str,
    ) -> Result<Outcome, OperationError> {
        let mut host = ExecutionHost::connect(session).await?;
        let execution = host.select(session, execution_id).await?;
        ExecutionHost::wait_for_end(session, &mut host.client, host.scope, execution).await
    }

    async fn wait_for_end(
        session: &mut Session<'_, '_>,
        client: &mut ControlClient,
        scope: Scope,
        execution: pb::ExecutionRef,
    ) -> Result<Outcome, OperationError> {
        let resume = session.follow_up(&["execution wait ", &execution.execution_id].concat());
        let followed = Follower::new(
            client,
            scope.clone(),
            execution.clone(),
            0,
            Progress::Silent,
        )
        .run(session)
        .await;
        match followed {
            Ok(Followed::Finished { .. }) => {}
            Ok(Followed::Interrupted) => {
                return Err(OperationError::WaitInterrupted {
                    resume: Some(resume),
                });
            }
            Err(OperationError::WaitTimeout { .. }) => {
                return Err(OperationError::WaitTimeout {
                    resume: Some(resume),
                });
            }
            Err(error) => return Err(error),
        }
        let result = client.execution_result(scope, execution.clone()).await?;
        Ok(ExecutionHost::finished_outcome(
            session, &execution, result, true,
        ))
    }

    async fn watch(
        session: &mut Session<'_, '_>,
        execution_id: &str,
        after_cursor: u64,
        compact: bool,
    ) -> Result<Outcome, OperationError> {
        let mut host = ExecutionHost::connect(session).await?;
        let execution = host.select(session, execution_id).await?;
        let progress = if session.format == OutputFormat::Table && session.console.terminal.redraw {
            Progress::Live(LiveView { compact })
        } else {
            Progress::Events
        };
        let followed = Follower::new(
            &mut host.client,
            host.scope,
            execution.clone(),
            after_cursor,
            progress,
        )
        .run(session)
        .await;
        let status =
            ExecutionHost::finish_following(session, &execution, "execution watch ", followed)?;
        let Some(status) = status else {
            return Ok(Outcome::Shown(CliExitCode::Unavailable));
        };
        if Tone::finished(&status) == Some(true) {
            return Ok(Outcome::Shown(CliExitCode::Success));
        }
        let explain = session.follow_up(&["execution explain ", &execution.execution_id].concat());
        session.console.notice(&["See why: ", &explain].concat());
        Ok(Outcome::Shown(CliExitCode::ExecutionFailed))
    }

    /// Returns the final status, or nothing after it told the user how to continue.
    fn finish_following(
        session: &mut Session<'_, '_>,
        execution: &pb::ExecutionRef,
        command: &str,
        followed: Result<Followed, OperationError>,
    ) -> Result<Option<String>, OperationError> {
        let resume = session.follow_up(&[command, &execution.execution_id].concat());
        match followed {
            Ok(Followed::Finished { status }) => Ok(Some(status)),
            Ok(Followed::Interrupted) => {
                session
                    .console
                    .notice(&["\n", NOT_CANCELLED, "\nWatch again: ", &resume].concat());
                Ok(None)
            }
            Err(OperationError::WaitTimeout { .. }) => Err(OperationError::WaitTimeout {
                resume: Some(resume),
            }),
            Err(error) => Err(error),
        }
    }

    async fn follow_timeline(
        mut self,
        session: &mut Session<'_, '_>,
        execution: pb::ExecutionRef,
    ) -> Result<Outcome, OperationError> {
        let timeline = self
            .client
            .list_timeline(
                self.scope.clone(),
                execution.execution_id.clone(),
                execution.run_id.clone(),
                false,
            )
            .await?;
        let mut cursor = 0;
        for entry in timeline["entries"].as_array().into_iter().flatten() {
            cursor = entry["sequence"].as_u64().unwrap_or(cursor);
            let event = json!({
                "cursor": cursor,
                "observedAt": entry["at"],
                "timeline": entry,
            });
            print_event(&event, session)?;
        }
        let followed = Follower::new(
            &mut self.client,
            self.scope,
            execution.clone(),
            cursor,
            Progress::Timeline,
        )
        .run(session)
        .await;
        let status = ExecutionHost::finish_following(
            session,
            &execution,
            "execution timeline --follow ",
            followed,
        )?;
        Ok(Outcome::Shown(match status {
            Some(_) => CliExitCode::Success,
            None => CliExitCode::Unavailable,
        }))
    }
}

/// Exports the history of one execution. `snapshot export` uses it too.
pub async fn export_replay(
    session: &mut Session<'_, '_>,
    execution_id: &str,
    out: Option<PathBuf>,
) -> Result<Value, OperationError> {
    let mut host = ExecutionHost::connect(session).await?;
    let execution = host.select(session, execution_id).await?;
    let replay = host.client.export_replay(host.scope, execution).await?;
    let Some(path) = out else {
        return Ok(replay);
    };
    let bytes = serde_json::to_vec_pretty(&replay).map_err(|_| OperationError::Internal)?;
    fs::write(&path, bytes).map_err(|source| OperationError::io(&path, source))?;
    Ok(json!({
        "written": path,
        "historyComplete": replay["historyComplete"],
        "exportedAt": replay["exportedAt"],
    }))
}

impl ListArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let mut host = ExecutionHost::connect(session).await?;
        let page = Page {
            rows: "executions",
            next: "nextCursor",
            option: "--cursor",
            first: self.cursor,
            all: self.all,
        };
        let listed = session
            .read_pages(page, async |cursor| {
                let scope = host.scope.clone();
                let workflow_ids = self.workflow_ids.clone();
                let statuses = self.statuses.clone();
                Ok(match &self.trace_id {
                    Some(trace_id) => {
                        host.client
                            .query_executions_by_trace_id(
                                scope,
                                self.limit,
                                cursor,
                                workflow_ids,
                                statuses,
                                trace_id.clone(),
                            )
                            .await?
                    }
                    None => {
                        host.client
                            .query_executions(
                                scope,
                                self.limit,
                                cursor,
                                workflow_ids,
                                statuses,
                                true,
                            )
                            .await?
                    }
                })
            })
            .await?;
        if listed["hidden"].as_u64().is_some_and(|hidden| hidden > 0) {
            session
                .console
                .notice("More results: use a higher --limit, up to 100.");
        }
        if listed["partial"] == true {
            session.console.notice(
                "This Host keeps no index of its executions, so older ones may be missing.",
            );
        }
        Ok(listed)
    }
}

impl ActionExecutionArgs {
    async fn submit(
        self,
        session: &mut Session<'_, '_>,
        title: &str,
        high_risk: bool,
        action: Action,
    ) -> Result<Value, OperationError> {
        let mut change =
            ExecutionChange::prepare(session, &self.execution_id, self.revision, high_risk).await?;
        let revision = change.settle(session, title).await?;
        change.submit(revision, action, self.command).await
    }
}

impl ExecutionChange {
    async fn submit(
        mut self,
        revision: i64,
        action: Action,
        command: CommandArgs,
    ) -> Result<Value, OperationError> {
        let command_id = command.command_id.unwrap_or_else(|| new_id("control"));
        let receipt = self
            .host
            .client
            .submit_control_action(
                self.host.scope.clone(),
                self.execution,
                pb::ControlAction {
                    action: Some(action),
                },
                command.reason,
                revision,
                Some(command_id.clone()),
            )
            .await?;
        Ok(change_output(
            &self.host.scope,
            Some(revision),
            Some(command_id),
            &receipt,
        ))
    }
}

impl BreakpointResumeArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let mut change =
            ExecutionChange::prepare(session, &self.execution_id, self.revision, false).await?;
        let revision = change.settle(session, "Resume from breakpoint").await?;
        let action = Action::ResumeFromBreakpoint(pb::ResumeFromBreakpoint {
            execution_id: change.execution.execution_id.clone(),
            node_id: self.node,
            mode: self.mode,
        });
        change.submit(revision, action, self.command).await
    }
}

impl CaptureExecutionArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let mut change =
            ExecutionChange::prepare(session, &self.execution_id, self.revision, false).await?;
        let revision = change.settle(session, "Change output capture").await?;
        let command_id = self.command_id.unwrap_or_else(|| new_id("capture"));
        let ExecutionHost { client, scope, .. } = &mut change.host;
        let receipt = client
            .set_execution_capture(
                scope.clone(),
                change.execution,
                matches!(self.outputs, CaptureToggle::On),
                revision,
                command_id.clone(),
            )
            .await?;
        Ok(change_output(
            scope,
            Some(revision),
            Some(command_id),
            &receipt,
        ))
    }
}

impl MigrationCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Plan(args) => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &args.execution_id).await?;
                Ok(host
                    .client
                    .plan_migration(
                        host.scope,
                        execution,
                        args.target_version,
                        args.transform_digest,
                    )
                    .await?)
            }
            Self::Apply(args) => {
                let mut change =
                    ExecutionChange::prepare(session, &args.execution_id, args.revision, true)
                        .await?;
                let revision = change.settle(session, "Migrate execution").await?;
                let command_id = args.command_id.unwrap_or_else(|| new_id("migration"));
                let ExecutionHost { client, scope, .. } = &mut change.host;
                let receipt = client
                    .apply_migration(pb::ApplyMigrationRequest {
                        scope: Some(scope.clone()),
                        execution: Some(change.execution),
                        plan_digest: args.plan_digest,
                        expected_revision: revision,
                        command_id: command_id.clone(),
                        plan_expires_at: args.plan_expires_at,
                        target_version: args.target_version,
                        transform_digest: args.transform_digest,
                    })
                    .await?;
                Ok(change_output(
                    scope,
                    Some(revision),
                    Some(command_id),
                    &receipt,
                ))
            }
            Self::Receipt(args) => {
                let mut host = ExecutionHost::connect(session).await?;
                match (args.migration_id, args.execution_id, args.command_id) {
                    (Some(migration_id), _, _) => Ok(host
                        .client
                        .migration_receipt(host.scope, migration_id)
                        .await?),
                    (None, Some(execution_id), Some(command_id)) => {
                        let execution = host.select(session, &execution_id).await?;
                        Ok(host
                            .client
                            .migration_receipt_by_command(host.scope, execution, command_id)
                            .await?)
                    }
                    _ => Err(OperationError::Usage(
                        "provide --migration-id or both --execution-id and --command-id",
                    )),
                }
            }
        }
    }
}

impl BatchCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Preview(args) => args.execute(session).await,
            Self::Apply(args) => {
                let context = session.context()?;
                let mut details = vec![("Preview", args.preview_id.clone())];
                details.extend(scope_details(&context, &context.scope()?));
                session.approve("Apply batch", &details)?;
                let mut host = ExecutionHost::connect(session).await?;
                let command_id = args.command_id.unwrap_or_else(|| new_id("batch"));
                let receipt = host
                    .client
                    .apply_batch(
                        host.scope.clone(),
                        args.preview_id,
                        args.preview_digest,
                        command_id.clone(),
                    )
                    .await?;
                Ok(change_output(&host.scope, None, Some(command_id), &receipt))
            }
            Self::Status(args) => {
                let mut host = ExecutionHost::connect(session).await?;
                Ok(host
                    .client
                    .get_batch(
                        host.scope,
                        args.batch_id,
                        args.command_id,
                        args.cursor.unwrap_or_default(),
                        args.limit,
                    )
                    .await?)
            }
            Self::Pause(args) => {
                args.execute(session, "Pause batch", BatchControlAction::Pause)
                    .await
            }
            Self::Resume(args) => {
                args.execute(session, "Resume batch", BatchControlAction::Resume)
                    .await
            }
            Self::Cancel(args) => {
                args.execute(session, "Cancel batch", BatchControlAction::Cancel)
                    .await
            }
        }
    }
}

impl BatchPreviewArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let action = self.action.to_proto(self.target_version, self.reason)?;
        let mut host = ExecutionHost::connect(session).await?;
        let window = (self.finished_after.is_some() || self.finished_before.is_some()).then_some(
            pb::TimeRange {
                from: self.finished_after.unwrap_or_default(),
                to: self.finished_before.unwrap_or_default(),
            },
        );
        Ok(host
            .client
            .preview_batch(
                host.scope,
                pb::BatchSelector {
                    workflow_id: self.workflow_id.unwrap_or_default(),
                    pinned_workflow_version: self.pinned_version.unwrap_or_default(),
                    pinned_build_id: self.pinned_build_id.unwrap_or_default(),
                    statuses: self.statuses,
                    error_codes: self.error_codes,
                    error_classes: self.error_classes,
                    failed_node: self.failed_node.unwrap_or_default(),
                    window,
                },
                action,
                self.command_id.unwrap_or_else(|| new_id("batch-preview")),
                self.limit,
            )
            .await?)
    }
}

impl BatchControlArgs {
    async fn execute(
        self,
        session: &mut Session<'_, '_>,
        title: &str,
        action: BatchControlAction,
    ) -> Result<Value, OperationError> {
        let high_risk = action == BatchControlAction::Cancel;
        let approval = session.plan_change(high_risk, false, self.revision)?;
        let mut host = ExecutionHost::connect(session).await?;
        let revision = session
            .settle_change(approval, title, async || {
                let response = host
                    .client
                    .get_batch(
                        host.scope.clone(),
                        Some(self.batch_id.clone()),
                        None,
                        String::new(),
                        1,
                    )
                    .await?;
                let batch = response.get("batch").ok_or(OperationError::Internal)?;
                let mut details = vec![(
                    "Batch",
                    [self.batch_id.as_str(), " (", &batch.text_at("state"), ")"].concat(),
                )];
                details.extend(host.place.iter().cloned());
                Subject::new(details, batch)
            })
            .await?;
        let command_id = self.command_id.unwrap_or_else(|| new_id("batch"));
        let receipt = host
            .client
            .control_batch(
                host.scope.clone(),
                self.batch_id,
                u64::try_from(revision).map_err(|_| OperationError::Internal)?,
                command_id.clone(),
                action,
            )
            .await?;
        Ok(change_output(
            &host.scope,
            Some(revision),
            Some(command_id),
            &receipt,
        ))
    }
}

impl ResetArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        if self.dry_run {
            let mut host = ExecutionHost::connect(session).await?;
            let execution = host.select(session, &self.execution_id).await?;
            return Ok(host
                .client
                .preview_reset(
                    host.scope,
                    execution.execution_id,
                    execution.run_id,
                    self.up_to_sequence,
                )
                .await?);
        }
        let mut change =
            ExecutionChange::prepare(session, &self.execution_id, self.revision, true).await?;
        let revision = change.settle(session, "Reset execution").await?;
        let command_id = self.command.command_id.unwrap_or_else(|| new_id("reset"));
        let ExecutionHost { client, scope, .. } = &mut change.host;
        let receipt = client
            .reset_to_point(pb::ResetToPointRequest {
                scope: Some(scope.clone()),
                execution: Some(change.execution),
                command_id: command_id.clone(),
                expected_revision: revision,
                reason: self
                    .command
                    .reason
                    .unwrap_or_else(|| "flektorctl execution reset".into()),
                up_to_sequence: self.up_to_sequence,
                preview_digest: self.preview_digest.unwrap_or_default(),
                preview_expires_at: self.preview_expires_at.unwrap_or_default(),
            })
            .await?;
        Ok(change_output(
            scope,
            Some(revision),
            Some(command_id),
            &receipt,
        ))
    }
}

impl RestartAsNewArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let target = self
            .target_definition
            .as_deref()
            .map(read_definition)
            .transpose()?;
        if let (true, Some(up_to_sequence)) = (self.dry_run, self.up_to_sequence) {
            let mut host = ExecutionHost::connect(session).await?;
            let execution = host.select(session, &self.execution_id).await?;
            return Ok(host
                .client
                .preview_restart(
                    host.scope,
                    execution,
                    up_to_sequence,
                    target,
                    self.target_version,
                )
                .await?);
        }
        let mut change =
            ExecutionChange::prepare(session, &self.execution_id, self.revision, true).await?;
        let revision = change.settle(session, "Restart as a new execution").await?;
        let command_id = self.command.command_id.unwrap_or_else(|| new_id("restart"));
        let target_definition_json = target
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| OperationError::Internal)?
            .unwrap_or_default();
        let ExecutionHost { client, scope, .. } = &mut change.host;
        let receipt = client
            .restart_as_new(pb::RestartAsNewRequest {
                scope: Some(scope.clone()),
                execution: Some(change.execution),
                command_id: command_id.clone(),
                expected_revision: revision,
                reason: self
                    .command
                    .reason
                    .unwrap_or_else(|| "flektorctl execution restart-as-new".into()),
                derive: Some(pb::RestartDeriveSelector {
                    state_keys: self.state_key,
                    invocation_outputs: self.invocation_output,
                    promise_views: self.promise_view,
                }),
                target_definition_json,
                target_version: self.target_version.unwrap_or_default(),
            })
            .await?;
        Ok(change_output(
            scope,
            Some(revision),
            Some(command_id),
            &receipt,
        ))
    }
}

impl PendingCommand {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let (execution_id, revision, gate_id, reason, key) = match self {
            Self::Status { execution_id } => {
                let mut host = ExecutionHost::connect(session).await?;
                let execution = host.select(session, &execution_id).await?;
                return Ok(host.client.pending_status(host.scope, execution).await?);
            }
            Self::Hold(args) => (
                args.execution_id,
                args.revision,
                args.gate_id,
                Some(args.reason),
                args.idempotency_key,
            ),
            Self::Release(args) => (
                args.execution_id,
                args.revision,
                args.gate_id,
                None,
                args.idempotency_key,
            ),
        };
        let mut change = ExecutionChange::prepare(session, &execution_id, revision, false).await?;
        let title = match reason {
            Some(_) => "Hold execution",
            None => "Release execution",
        };
        let revision = change.settle(session, title).await?;
        let revision = u64::try_from(revision).map_err(|_| OperationError::Internal)?;
        let ExecutionHost { client, scope, .. } = change.host;
        let mut client = client;
        Ok(match reason {
            Some(reason) => {
                client
                    .hold_pending_gate(scope, change.execution, gate_id, reason, revision, key)
                    .await?
            }
            None => {
                client
                    .release_pending_gate(scope, change.execution, gate_id, revision, key)
                    .await?
            }
        })
    }
}

impl NodeTestArgs {
    async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        let event_json = json_bytes(&self.event, "--event")?;
        let context_json = json_bytes(&self.context, "--node-context")?;
        let config_override_json = json_bytes(&self.config_override, "--config-override")?;
        let variables_json = json_bytes(&self.variables, "--variables")?;
        let upstream_outputs_json = json_bytes(&self.upstream_outputs, "--upstream-outputs")?;
        let mut host = ExecutionHost::connect(session).await?;
        Ok(host
            .client
            .start_node_test(pb::StartNodeTestRequest {
                scope: Some(host.scope),
                request_id: new_id("node-test"),
                draft_id: self.draft_id,
                expected_revision: self.expected_revision,
                node_id: self.node_id,
                event_json,
                context_json,
                config_override_json,
                variables_json,
                upstream_outputs_json,
                timeout_ms: self.timeout_ms,
                use_node_policy: self.use_node_policy,
            })
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use clap::{Command, Subcommand};
    use serde_json::json;

    use crate::commands::execution::{
        ExecutionCommand, ExecutionMutationMetadata, HELP_GROUPS, grouped_help,
    };

    #[test]
    fn the_grouped_help_lists_every_command_once() {
        // Arrange
        let command = ExecutionCommand::augment_subcommands(Command::new("execution"));
        let mut names = command
            .get_subcommands()
            .map(|command| command.get_name().to_owned())
            .collect::<Vec<_>>();
        let mut grouped = HELP_GROUPS
            .iter()
            .flat_map(|(_, names)| names.iter().map(|name| (*name).to_owned()))
            .collect::<Vec<_>>();

        // Act
        names.sort();
        grouped.sort();

        // Assert
        assert_eq!(grouped, names);
        assert!(grouped_help().contains("Recover:"));
    }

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
