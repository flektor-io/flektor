use std::path::PathBuf;

use clap::{Args, Subcommand, ValueEnum};
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::protocol_impl::flektor_control_v1::schedule_target::Selector;
use flektor_host::protocol_impl::flektor_control_v1::{ScheduleStatus, Scope};
use serde_json::Value;

use crate::client::{ControlClient, ScheduleStateAction, UpdateScheduleOptions};
use crate::commands::documents::{new_id, read_json_file};
use crate::operation_error::OperationError;
use crate::session::{Approval, Page, RevisionArgs, Session, Subject, scope_details};
use crate::ui::view::JsonText;

#[derive(Clone, Debug, Subcommand)]
pub enum ScheduleCommand {
    /// Create a schedule
    #[command(
        after_help = "Examples:\n  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version 1.0.0 --spec-file schedule.json --command-id schedule-create-1\n  flektorctl schedule create --schedule-id nightly --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-create-2"
    )]
    Create(ScheduleCreateArgs),
    /// Show one schedule
    #[command(after_help = "Examples:\n  flektorctl schedule get nightly --output json")]
    Get {
        /// Schedule identifier
        schedule_id: String,
    },
    /// Show the recorded result of a schedule command
    #[command(
        after_help = "Examples:\n  flektorctl schedule receipt nightly --command-id schedule-create-1 --kind write --output json"
    )]
    Receipt(ScheduleReceiptArgs),
    /// List schedules
    #[command(
        after_help = "Examples:\n  flektorctl schedule list --status active --limit 50 --output table"
    )]
    List(ScheduleListArgs),
    /// Replace the workflow and specification of a schedule
    #[command(
        after_help = "Examples:\n  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version 1.0.1 --spec-file schedule.json --command-id schedule-update-1\n  flektorctl schedule update nightly --expected-revision 4 --workflow-id reconcile --workflow-version-tag stable --spec-file schedule.json --command-id schedule-update-2"
    )]
    Update(ScheduleUpdateArgs),
    /// Stop starting executions
    #[command(
        after_help = "Examples:\n  flektorctl schedule pause nightly --expected-revision 4 --command-id schedule-pause-1"
    )]
    Pause(ScheduleMutationArgs),
    /// Start executions again
    #[command(
        after_help = "Examples:\n  flektorctl schedule resume nightly --expected-revision 5 --command-id schedule-resume-1\n  flektorctl schedule resume nightly --expected-revision 5 --catch-up-count 10 --command-id schedule-resume-2"
    )]
    Resume(ScheduleResumeArgs),
    /// Delete a schedule
    #[command(
        after_help = "Examples:\n  flektorctl schedule delete nightly --expected-revision 5 --command-id schedule-delete-1"
    )]
    Delete(ScheduleMutationArgs),
    /// Start one execution now
    #[command(
        after_help = "Examples:\n  flektorctl schedule trigger nightly --trigger-id manual-1 --expected-revision 5 --command-id schedule-trigger-1"
    )]
    Trigger(ScheduleTriggerArgs),
    /// Start the executions of a past period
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
    fn as_proto(self) -> pb::ScheduleReceiptKind {
        match self {
            Self::Write => pb::ScheduleReceiptKind::Write,
            Self::Occurrences => pb::ScheduleReceiptKind::Occurrences,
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
) -> Result<pb::ScheduleTarget, OperationError> {
    let selector = match (version, version_tag) {
        (Some(version), None) => Selector::Version(version),
        (None, Some(version_tag)) => Selector::VersionTag(version_tag),
        _ => {
            return Err(OperationError::Usage(
                "specify exactly one of --workflow-version or --workflow-version-tag",
            ));
        }
    };
    Ok(pb::ScheduleTarget {
        selector: Some(selector),
    })
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleCreateArgs {
    /// Schedule identifier
    #[arg(long)]
    pub schedule_id: String,
    /// Workflow identifier
    #[arg(long)]
    pub workflow_id: String,
    /// Exact workflow version to run
    #[arg(
        long,
        required_unless_present = "workflow_version_tag",
        conflicts_with = "workflow_version_tag"
    )]
    pub workflow_version: Option<String>,
    /// Workflow version tag to run
    #[arg(
        long,
        required_unless_present = "workflow_version",
        conflicts_with = "workflow_version"
    )]
    pub workflow_version_tag: Option<String>,
    /// JSON file with the schedule specification
    #[arg(long)]
    pub spec_file: PathBuf,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleReceiptArgs {
    /// Schedule identifier
    pub schedule_id: String,
    /// Identifier of the command to look up
    #[arg(long, required = true)]
    pub command_id: String,
    /// What the command changed
    #[arg(long, value_enum, required = true)]
    pub kind: ScheduleReceiptKind,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleListArgs {
    /// Read every page
    #[arg(long, conflicts_with = "cursor")]
    pub all: bool,
    /// Maximum number of schedules in one page
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
    /// Continue from a cursor returned earlier
    #[arg(long)]
    pub cursor: Option<String>,
    /// Show only schedules in this state
    #[arg(long, value_enum)]
    pub status: Option<ScheduleStatusFilter>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleUpdateArgs {
    /// Schedule identifier
    pub schedule_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Workflow identifier
    #[arg(long)]
    pub workflow_id: String,
    /// Exact workflow version to run
    #[arg(
        long,
        required_unless_present = "workflow_version_tag",
        conflicts_with = "workflow_version_tag"
    )]
    pub workflow_version: Option<String>,
    /// Workflow version tag to run
    #[arg(
        long,
        required_unless_present = "workflow_version",
        conflicts_with = "workflow_version"
    )]
    pub workflow_version_tag: Option<String>,
    /// JSON file with the schedule specification
    #[arg(long)]
    pub spec_file: PathBuf,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleMutationArgs {
    /// Schedule identifier
    pub schedule_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleResumeArgs {
    /// Schedule identifier
    pub schedule_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
    /// Missed runs to start, newest last
    #[arg(long)]
    pub catch_up_count: Option<u32>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleTriggerArgs {
    /// Schedule identifier
    pub schedule_id: String,
    /// Identifier of this manual run
    #[arg(long)]
    pub trigger_id: String,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Args)]
pub struct ScheduleBackfillArgs {
    /// Schedule identifier
    pub schedule_id: String,
    /// Start of the period, in RFC 3339
    #[arg(long)]
    pub from: String,
    /// End of the period, in RFC 3339
    #[arg(long)]
    pub to: String,
    /// Maximum number of executions to start
    #[arg(long, default_value_t = 100)]
    pub max_occurrences: u32,
    #[command(flatten)]
    pub revision: RevisionArgs,
    /// Identifier that makes a repeated request safe [default: generated]
    #[arg(long)]
    pub command_id: Option<String>,
}

impl ScheduleCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Create(_) => "schedule create",
            Self::Get { .. } => "schedule get",
            Self::Receipt(_) => "schedule receipt",
            Self::List(_) => "schedule list",
            Self::Update(_) => "schedule update",
            Self::Pause(_) => "schedule pause",
            Self::Resume(_) => "schedule resume",
            Self::Delete(_) => "schedule delete",
            Self::Trigger(_) => "schedule trigger",
            Self::Backfill(_) => "schedule backfill",
        }
    }

    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Value, OperationError> {
        match self {
            Self::Create(args) => {
                let spec = read_json_file(&args.spec_file)?;
                let target = schedule_target(args.workflow_version, args.workflow_version_tag)?;
                let mut host = ScheduleHost::connect(session).await?;
                Ok(host
                    .client
                    .create_schedule(
                        host.scope,
                        args.schedule_id,
                        args.workflow_id,
                        target,
                        &spec,
                        command_id(args.command_id),
                    )
                    .await?)
            }
            Self::Get { schedule_id } => {
                let mut host = ScheduleHost::connect(session).await?;
                Ok(host.client.get_schedule(host.scope, schedule_id).await?)
            }
            Self::Receipt(args) => {
                let mut host = ScheduleHost::connect(session).await?;
                Ok(host
                    .client
                    .schedule_receipt(
                        host.scope,
                        args.schedule_id,
                        args.command_id,
                        args.kind.as_proto(),
                    )
                    .await?)
            }
            Self::List(args) => {
                let mut host = ScheduleHost::connect(session).await?;
                let status = args.status.map_or(0, ScheduleStatusFilter::as_proto);
                let page = Page {
                    rows: "schedules",
                    next: "nextCursor",
                    option: "--cursor",
                    first: args.cursor,
                    all: args.all,
                };
                session
                    .read_pages(page, async |cursor| {
                        Ok(host
                            .client
                            .list_schedules(host.scope.clone(), args.limit, cursor, status)
                            .await?)
                    })
                    .await
            }
            Self::Update(args) => {
                let approval = session.plan_change(false, false, args.revision)?;
                let spec = read_json_file(&args.spec_file)?;
                let target = schedule_target(args.workflow_version, args.workflow_version_tag)?;
                let mut host = ScheduleHost::connect(session).await?;
                let expected_revision = host
                    .settle(session, approval, "Update schedule", &args.schedule_id)
                    .await?;
                Ok(host
                    .client
                    .update_schedule(UpdateScheduleOptions {
                        scope: host.scope,
                        schedule_id: args.schedule_id,
                        expected_revision,
                        workflow_id: args.workflow_id,
                        target,
                        spec,
                        command_id: command_id(args.command_id),
                    })
                    .await?)
            }
            Self::Pause(args) => {
                args.change_state(session, "Pause schedule", ScheduleStateAction::Pause, None)
                    .await
            }
            Self::Resume(args) => {
                let catch_up_count = args.catch_up_count;
                ScheduleMutationArgs {
                    schedule_id: args.schedule_id,
                    revision: args.revision,
                    command_id: args.command_id,
                }
                .change_state(
                    session,
                    "Resume schedule",
                    ScheduleStateAction::Resume,
                    catch_up_count,
                )
                .await
            }
            Self::Delete(args) => {
                args.change_state(
                    session,
                    "Delete schedule",
                    ScheduleStateAction::Delete,
                    None,
                )
                .await
            }
            Self::Trigger(args) => {
                let approval = session.plan_change(false, false, args.revision)?;
                let mut host = ScheduleHost::connect(session).await?;
                let revision = host
                    .settle(session, approval, "Trigger schedule", &args.schedule_id)
                    .await?;
                Ok(host
                    .client
                    .trigger_schedule(
                        host.scope,
                        args.schedule_id,
                        args.trigger_id,
                        command_id(args.command_id),
                        revision,
                    )
                    .await?)
            }
            Self::Backfill(args) => {
                let approval = session.plan_change(false, false, args.revision)?;
                let mut host = ScheduleHost::connect(session).await?;
                let revision = host
                    .settle(session, approval, "Backfill schedule", &args.schedule_id)
                    .await?;
                Ok(host
                    .client
                    .backfill_schedule(
                        host.scope,
                        args.schedule_id,
                        args.from,
                        args.to,
                        args.max_occurrences,
                        revision,
                        command_id(args.command_id),
                    )
                    .await?)
            }
        }
    }
}

impl ScheduleMutationArgs {
    async fn change_state(
        self,
        session: &mut Session<'_, '_>,
        title: &str,
        action: ScheduleStateAction,
        catch_up_count: Option<u32>,
    ) -> Result<Value, OperationError> {
        let high_risk = matches!(action, ScheduleStateAction::Delete);
        let approval = session.plan_change(high_risk, false, self.revision)?;
        let mut host = ScheduleHost::connect(session).await?;
        let revision = host
            .settle(session, approval, title, &self.schedule_id)
            .await?;
        Ok(host
            .client
            .change_schedule_state(
                host.scope,
                self.schedule_id,
                revision,
                command_id(self.command_id),
                action,
                catch_up_count,
            )
            .await?)
    }
}

struct ScheduleHost {
    client: ControlClient,
    scope: Scope,
    /// The context and scope, as a confirmation shows them.
    place: [(&'static str, String); 2],
}

impl ScheduleHost {
    async fn connect(session: &Session<'_, '_>) -> Result<Self, OperationError> {
        let context = session.context()?;
        let scope = context.scope()?;
        Ok(Self {
            client: session.host(&context).await?,
            place: scope_details(&context, &scope),
            scope,
        })
    }

    async fn settle(
        &mut self,
        session: &mut Session<'_, '_>,
        approval: Approval,
        title: &str,
        schedule_id: &str,
    ) -> Result<u64, OperationError> {
        let Self {
            client,
            scope,
            place,
        } = self;
        let revision = session
            .settle_change(approval, title, async || {
                let schedule = client
                    .get_schedule(scope.clone(), schedule_id.to_owned())
                    .await?;
                let record = schedule.get("schedule").unwrap_or(&schedule);
                let workflow = record.text_at("workflowId");
                let mut details = vec![("Schedule", [schedule_id, " (", &workflow, ")"].concat())];
                details.extend(place.iter().cloned());
                Subject::new(details, record)
            })
            .await?;
        u64::try_from(revision).map_err(|_| OperationError::Internal)
    }
}

fn command_id(given: Option<String>) -> String {
    given.unwrap_or_else(|| new_id("schedule"))
}
