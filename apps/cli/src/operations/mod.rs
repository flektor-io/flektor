use std::path::PathBuf;
use std::thread::Builder as ThreadBuilder;
use std::time::Duration;

use clap::{Args, CommandFactory, Parser, Subcommand};
use clap_complete::{Shell, generate as generate_completion};
use flektor_contracts::domain::utils::{CanonicalJsonError, Component};
use flektor_host::protocol_impl::flektor_control_v1::ExecutionRef;
use serde_json::Value;

use crate::commands::components::{self, ComponentCommand};
use crate::commands::context_cmd::{self, ContextCommand};
use crate::commands::dev::DevArgs;
use crate::commands::doctor;
use crate::commands::execution::{ExecutionCommand, export_replay, grouped_help};
use crate::commands::host::{HostCommand, WorkerCommand};
use crate::commands::operator::OperatorCommand;
use crate::commands::plugin::{self, PluginCommand};
use crate::commands::schedule::ScheduleCommand;
use crate::commands::snapshot::{self, SnapshotCommand};
use crate::commands::storage::StorageCommand;
use crate::commands::workflow::WorkflowCommand;
use crate::context::ContextOverrides;
use crate::host_error::CliExitCode;
use crate::operation_error::OperationError;
use crate::output::OutputFormat;
use crate::session::{
    Outcome, Session, clean_token, parse_duration, read_token_file, stop_temporary,
};
use crate::ui::console::Console;
use crate::ui::terminal::DisplayFlags;

const GLOBAL: &str = "Global options";
const COMPLETION_STACK_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Parser)]
#[command(
    name = "flektorctl",
    version,
    about = "Run and operate Flektor workflows",
    after_help = "Start here:\n  flektorctl dev                                 Start a local Host\n  flektorctl workflow validate order.yaml        Check a definition\n  flektorctl --context dev execution start order.yaml\n  flektorctl doctor                              Find a connection problem"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: CliCommand,
    #[command(flatten)]
    pub target: TargetOptions,
    #[command(flatten)]
    pub display: DisplayOptions,
}

/// Which Host and scope a command uses.
#[derive(Clone, Debug, Args)]
#[command(next_help_heading = GLOBAL)]
pub struct TargetOptions {
    /// Stored context to use [env: FLEKTOR_CONTEXT]
    #[arg(long, global = true, value_name = "NAME")]
    pub context: Option<String>,
    /// Endpoint of the Host [env: FLEKTOR_ENDPOINT]
    #[arg(long, global = true, value_name = "URL")]
    pub endpoint: Option<String>,
    /// Token for the Host; prefer --token-file [env: FLEKTOR_TOKEN]
    #[arg(long, global = true, value_name = "TOKEN", conflicts_with_all = ["token_file", "token_stdin"])]
    pub token: Option<String>,
    /// Read the token from a file
    #[arg(
        long,
        global = true,
        value_name = "FILE",
        conflicts_with = "token_stdin"
    )]
    pub token_file: Option<PathBuf>,
    /// Read the token from standard input
    #[arg(long, global = true)]
    pub token_stdin: bool,
    /// Organization to work in [env: FLEKTOR_ORGANIZATION]
    #[arg(long, global = true, value_name = "ORGANIZATION")]
    pub organization: Option<String>,
    /// Project to work in [env: FLEKTOR_PROJECT]
    #[arg(long, global = true, value_name = "PROJECT")]
    pub project: Option<String>,
    /// Environment to work in [env: FLEKTOR_ENVIRONMENT]
    #[arg(long, global = true, value_name = "ENVIRONMENT")]
    pub environment: Option<String>,
    /// Run of the execution [env: FLEKTOR_RUN_ID]
    #[arg(long, global = true, value_name = "RUN_ID")]
    pub run_id: Option<String>,
    /// Directory for local snapshots and plugins
    #[arg(long, global = true, value_name = "DIRECTORY")]
    pub data_dir: Option<PathBuf>,
    /// Configuration file with the stored contexts
    #[arg(long, global = true, value_name = "FILE")]
    pub config: Option<PathBuf>,
}

/// How a command answers.
#[derive(Clone, Debug, Args)]
#[command(next_help_heading = GLOBAL)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each field is one independent command-line switch"
)]
pub struct DisplayOptions {
    /// Output format: table, name, json, or jsonpath=EXPRESSION
    #[arg(long, global = true, value_name = "FORMAT", default_value = "table")]
    pub output: OutputFormat,
    /// Longest time to wait for each answer, such as 30s or 5m
    #[arg(long, global = true, value_name = "DURATION", value_parser = parse_duration)]
    pub timeout: Option<Duration>,
    /// Approve a change without a question
    #[arg(long, global = true)]
    pub yes: bool,
    /// Hide notices and next steps
    #[arg(long, global = true)]
    pub quiet: bool,
    /// Print lines instead of redrawing them
    #[arg(long, global = true)]
    pub plain: bool,
    /// Use only ASCII symbols
    #[arg(long, global = true)]
    pub ascii: bool,
    /// Do not use colors [env: NO_COLOR]
    #[arg(long, global = true)]
    pub no_color: bool,
}

#[derive(Clone, Debug, Subcommand)]
pub enum CliCommand {
    /// Start a local Host for development
    #[command(
        after_help = "Examples:\n  flektorctl dev\n  flektorctl dev --watch workflows\n  flektorctl dev --grpc-bind 127.0.0.1:0 --http-bind 127.0.0.1:0 --context-name tests"
    )]
    Dev(DevArgs),
    /// Check, register, and compare workflow definitions
    Workflow {
        #[command(subcommand)]
        command: WorkflowCommand,
    },
    /// Start, inspect, and control executions
    #[command(help_template = grouped_help())]
    Execution {
        #[command(subcommand)]
        command: ExecutionCommand,
    },
    /// Start executions at set times
    Schedule {
        #[command(subcommand)]
        command: ScheduleCommand,
    },
    /// Look up the operators that nodes can use
    Operator {
        #[command(subcommand)]
        command: OperatorCommand,
    },
    /// Store the endpoints and credentials you work with
    Context {
        #[command(subcommand)]
        command: ContextCommand,
    },
    /// Find out why commands cannot reach the Host
    Doctor,
    /// Show the version and capabilities of the Host
    Info,
    /// Administer a Host
    Host {
        #[command(subcommand)]
        command: HostCommand,
    },
    /// Inspect connected workers
    Worker {
        #[command(subcommand)]
        command: WorkerCommand,
    },
    /// Inspect executions that wait to start
    Queue {
        #[command(subcommand)]
        command: QueueCommand,
    },
    /// Prepare the database of a Host
    Storage {
        #[command(subcommand)]
        command: StorageCommand,
    },
    /// Export and check execution snapshots
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
    /// Create, install, and run plugins
    Plugin {
        #[command(subcommand)]
        command: PluginCommand,
    },
    /// Prepare and verify the components of a project
    Components {
        #[command(subcommand)]
        command: ComponentCommand,
    },
    /// Print a script that completes commands in your shell
    #[command(
        after_help = "Examples:\n  flektorctl completion bash > ~/.local/share/bash-completion/completions/flektorctl\n  flektorctl completion powershell | Out-String | Invoke-Expression"
    )]
    Completion {
        /// Shell to write the script for
        shell: Shell,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum QueueCommand {
    /// Show why an execution has not started
    #[command(after_help = "Examples:\n  flektorctl queue status exec-123 --output json")]
    Status {
        /// Execution identifier
        execution_id: String,
    },
}

impl CliCommand {
    /// The name that machine-readable results and errors carry.
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Dev(_) => "dev",
            Self::Workflow { command } => command.name(),
            Self::Execution { command } => command.name(),
            Self::Schedule { command } => command.name(),
            Self::Operator { command } => command.name(),
            Self::Context { command } => command.name(),
            Self::Doctor => "doctor",
            Self::Info => "info",
            Self::Host { command } => command.name(),
            Self::Worker { command } => command.name(),
            Self::Queue { .. } => "queue status",
            Self::Storage { command } => command.name(),
            Self::Snapshot { command } => command.name(),
            Self::Plugin { command } => command.name(),
            Self::Components { command } => command.name(),
            Self::Completion { .. } => "completion",
        }
    }

    async fn run(self, session: &mut Session<'_, '_>) -> Result<Outcome, OperationError> {
        let value = match self {
            Self::Dev(args) => return args.execute(session).await,
            Self::Workflow { command } => return command.execute(session).await,
            Self::Execution { command } => return command.execute(session).await,
            Self::Doctor => return Ok(doctor::execute(session).await),
            Self::Completion { shell } => return print_completion(shell, session),
            Self::Schedule { command } => command.execute(session).await?,
            Self::Operator { command } => command.execute()?,
            Self::Context { command } => context_cmd::execute(command, session)?,
            Self::Info => info(session).await?,
            Self::Host { command } => command.execute(session).await?,
            Self::Worker { command } => command.execute(session).await?,
            Self::Queue {
                command: QueueCommand::Status { execution_id },
            } => {
                let context = session.context()?;
                let scope = context.scope()?;
                let execution = ExecutionRef {
                    execution_id,
                    run_id: context.run_id.clone(),
                };
                let mut client = session.host(&context).await?;
                client.pending_status(scope, execution).await?
            }
            Self::Storage { command } => command.execute().await?,
            Self::Snapshot { command } => match command {
                SnapshotCommand::Export { execution_id, out } => {
                    export_replay(session, &execution_id, out).await?
                }
                SnapshotCommand::Verify { path } => snapshot::verify(&path).await?,
                SnapshotCommand::Import(args) => {
                    snapshot::import(&session.context()?, args).await?
                }
            },
            Self::Plugin { command } => plugin::execute(session, command).await?,
            Self::Components { command } => components::execute(session, command).await?,
        };
        Ok(Outcome::Show(value))
    }
}

impl Cli {
    /// The presentation switches, which the caller needs to describe its terminal.
    pub fn display_flags(&self) -> DisplayFlags {
        DisplayFlags {
            no_color: self.display.no_color,
            ascii: self.display.ascii,
            plain: self.display.plain,
            quiet: self.display.quiet,
        }
    }

    /// Whether errors must be JSON as well.
    pub fn wants_json(&self) -> bool {
        self.display.output == OutputFormat::Json
    }

    /// Whether the command itself reads standard input, so a token cannot come from there too.
    fn reads_input(&self) -> bool {
        matches!(
            &self.command,
            CliCommand::Execution {
                command: ExecutionCommand::Start(args),
            } if args.input_file.as_deref().is_some_and(|path| path.as_os_str() == "-")
        )
    }
}

impl TargetOptions {
    fn token(&self, console: &mut Console<'_>) -> Result<Option<String>, OperationError> {
        if let Some(path) = &self.token_file {
            return read_token_file(path).map(Some);
        }
        if self.token_stdin {
            return clean_token(&console.read_input()?)
                .map(Some)
                .ok_or(OperationError::Usage(
                    "standard input does not contain exactly one token",
                ));
        }
        Ok(self.token.clone())
    }
}

/// Runs one command and prints its result.
pub async fn execute(cli: Cli, console: &mut Console<'_>) -> Result<CliExitCode, OperationError> {
    if cli.target.token_stdin && cli.reads_input() {
        return Err(OperationError::Usage(
            "standard input can carry the token or the input, not both",
        ));
    }
    let token = cli.target.token(console)?;
    let Cli {
        command,
        target,
        display,
    } = cli;
    let mut session = Session {
        console,
        command: command.name(),
        format: display.output,
        overrides: ContextOverrides {
            config: target.config,
            context: target.context,
            endpoint: target.endpoint,
            token,
            admin_endpoint: None,
            admin_token: None,
            organization: target.organization,
            project: target.project,
            environment: target.environment,
            run_id: target.run_id,
            data_dir: target.data_dir,
        },
        timeout: display.timeout,
        approved: display.yes,
    };
    match command.run(&mut session).await? {
        Outcome::Show(value) => {
            session.emit(&value)?;
            Ok(CliExitCode::Success)
        }
        Outcome::ShowWith(value, code) => {
            session.emit(&value)?;
            Ok(code)
        }
        Outcome::Shown(code) => Ok(code),
    }
}

fn print_completion(
    shell: Shell,
    session: &mut Session<'_, '_>,
) -> Result<Outcome, OperationError> {
    // Building every subcommand at once needs more stack than the main thread has on Windows.
    let script = ThreadBuilder::new()
        .stack_size(COMPLETION_STACK_BYTES)
        .spawn(move || {
            let mut script = Vec::new();
            generate_completion(shell, &mut Cli::command(), "flektorctl", &mut script);
            script
        })
        .map_err(|_| OperationError::Internal)?
        .join()
        .map_err(|_| OperationError::Internal)?;
    let script = String::from_utf8(script).map_err(|_| OperationError::Internal)?;
    session.console.result(script.trim_end())?;
    Ok(Outcome::Shown(CliExitCode::Success))
}

async fn info(session: &Session<'_, '_>) -> Result<Value, OperationError> {
    let context = session.context()?;
    let scope = context.scope()?;
    let (mut client, process) = session.host_or_temporary(&context).await?;
    let result = client.info(scope).await;
    stop_temporary(process).await?;
    Ok(result?)
}

pub fn digest_json(value: &Value) -> Result<String, CanonicalJsonError> {
    Component::fingerprint(value)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
