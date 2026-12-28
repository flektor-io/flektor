use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::fs;
use std::io::ErrorKind as IoErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::Utc;
use clap::Args;
use flektor_host::protocol_impl::flektor_control_v1::Scope;
use serde_json::Value;

use crate::admin_client::HostAdminClient;
use crate::client::{CallLimits, ControlClient};
use crate::context::{self, ContextOverrides, ResolvedContext, TargetKind};
use crate::host_error::CliExitCode;
use crate::local::LocalHostProcess;
use crate::operation_error::OperationError;
use crate::output::OutputFormat;
use crate::ui::console::{Confirmation, Console};
use crate::ui::view::JsonText;

/// How a command states which revision it wants to change.
#[derive(Clone, Copy, Debug, Default, Args)]
pub struct RevisionArgs {
    /// Apply the change only if the resource is still at this revision
    #[arg(long, value_name = "REVISION", value_parser = clap::value_parser!(i64).range(0..))]
    pub expected_revision: Option<i64>,
    /// Read the current revision and use it without asking
    #[arg(long, conflicts_with = "expected_revision")]
    pub use_current_revision: bool,
}

/// Where an administrative command connects. It never uses the execution credentials.
#[derive(Clone, Default, Args)]
pub struct HostAdminConnectionArgs {
    /// Administration endpoint of the Host [env: FLEKTOR_ADMIN_ENDPOINT]
    #[arg(long, value_name = "URL")]
    pub admin_endpoint: Option<String>,
    /// Administration token; prefer --admin-token-file [env: FLEKTOR_ADMIN_AUTH_TOKEN]
    #[arg(long, value_name = "TOKEN", conflicts_with = "admin_token_file")]
    pub admin_token: Option<String>,
    /// Read the administration token from a file
    #[arg(long, value_name = "FILE")]
    pub admin_token_file: Option<PathBuf>,
}

impl Debug for HostAdminConnectionArgs {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter
            .debug_struct("HostAdminConnectionArgs")
            .field("admin_endpoint_configured", &self.admin_endpoint.is_some())
            .field("admin_token_configured", &self.admin_token.is_some())
            .field("admin_token_file", &self.admin_token_file)
            .finish()
    }
}

impl HostAdminConnectionArgs {
    pub fn token(&self) -> Result<Option<String>, OperationError> {
        match &self.admin_token_file {
            Some(path) => read_token_file(path).map(Some),
            None => Ok(self.admin_token.clone()),
        }
    }
}

/// What a command leaves for the CLI to do after it finished.
pub enum Outcome {
    /// Print this value.
    Show(Value),
    /// Print this value and finish with this code.
    ShowWith(Value, CliExitCode),
    /// Everything was already printed.
    Shown(CliExitCode),
}

/// The target of a change, as the Host reports it now.
pub struct Subject {
    pub details: Vec<(&'static str, String)>,
    pub revision: i64,
}

impl Subject {
    /// Takes the revision from the record that the Host returned.
    pub fn new(
        details: Vec<(&'static str, String)>,
        record: &Value,
    ) -> Result<Self, OperationError> {
        let revision = record
            .get("revision")
            .and_then(Value::as_i64)
            .ok_or(OperationError::Internal)?;
        Ok(Self { details, revision })
    }
}

/// How a list command reads its pages.
pub struct Page {
    /// The field with the rows.
    pub rows: &'static str,
    /// The field with the position of the next page.
    pub next: &'static str,
    /// The option that takes that position.
    pub option: &'static str,
    pub first: Option<String>,
    pub all: bool,
}

/// The outcome of the checks that need no connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Approval {
    revision: Option<i64>,
    ask: bool,
}

/// A change that may need the user's approval before it is sent.
#[derive(Clone, Copy, Debug)]
pub struct Change {
    /// The change is hard to undo, so it needs `--yes` or an answer.
    pub high_risk: bool,
    /// The user has not seen the exact target or revision yet.
    pub unseen: bool,
}

/// One running command: its options, its streams and how it reaches the Host.
pub struct Session<'s, 'c> {
    pub console: &'s mut Console<'c>,
    pub command: &'static str,
    pub format: OutputFormat,
    pub overrides: ContextOverrides,
    pub timeout: Option<Duration>,
    /// The user passed `--yes`.
    pub approved: bool,
}

impl Session<'_, '_> {
    pub fn context(&self) -> Result<ResolvedContext, OperationError> {
        context::resolve(&self.overrides)
    }

    pub fn limits(&self) -> CallLimits {
        CallLimits::new(self.timeout)
    }

    /// Prints the result of the command.
    pub fn emit(&mut self, value: &Value) -> Result<(), OperationError> {
        let text = self
            .format
            .render(self.command, value, &self.console.terminal, Utc::now())?;
        if text.is_empty() {
            return Ok(());
        }
        self.console.result(&text)
    }

    /// Prints one event of a stream as one line.
    pub fn emit_event(&mut self, value: &Value) -> Result<(), OperationError> {
        match self.format.render_event(self.command, value)? {
            Some(line) => self.console.result(&line),
            None => Ok(()),
        }
    }

    /// Writes a follow-up command that works with the context this command used.
    pub fn follow_up(&self, command: &str) -> String {
        match &self.overrides.context {
            Some(name) => ["flektorctl --context ", name, " ", command].concat(),
            None => ["flektorctl ", command].concat(),
        }
    }

    /// Connects to a Host that keeps running after this command.
    pub async fn host(&self, context: &ResolvedContext) -> Result<ControlClient, OperationError> {
        require_running_host(context)?;
        Ok(
            ControlClient::connect(&context.endpoint, context.token.as_deref(), self.limits())
                .await?,
        )
    }

    /// Connects to the selected Host, or starts a temporary one for a local context.
    pub async fn host_or_temporary(
        &self,
        context: &ResolvedContext,
    ) -> Result<(ControlClient, Option<LocalHostProcess>), OperationError> {
        if !context.starts_locally() {
            context::require_remote_auth(&context.endpoint, context.token.as_deref())?;
            let client =
                ControlClient::connect(&context.endpoint, context.token.as_deref(), self.limits())
                    .await?;
            return Ok((client, None));
        }
        let process = LocalHostProcess::spawn(context.organization()?).await?;
        match ControlClient::connect(process.endpoint(), Some(process.token()), self.limits()).await
        {
            Ok(client) => Ok((client, Some(process))),
            Err(error) => {
                let _ = process.shutdown().await;
                Err(error.into())
            }
        }
    }

    /// Connects to the administration endpoint. The execution token is never sent there.
    pub async fn admin(
        &self,
        args: &HostAdminConnectionArgs,
    ) -> Result<HostAdminClient, OperationError> {
        let (endpoint, token) = self.admin_target(args)?;
        let endpoint = endpoint.ok_or(OperationError::AdminEndpointMissing)?;
        let token = token
            .filter(|token| !token.is_empty())
            .ok_or(OperationError::AdminTokenMissing)?;
        Ok(HostAdminClient::connect(&endpoint, &token, self.limits()).await?)
    }

    pub fn admin_is_configured(
        &self,
        args: &HostAdminConnectionArgs,
    ) -> Result<bool, OperationError> {
        let (endpoint, token) = self.admin_target(args)?;
        Ok(endpoint.is_some() || token.is_some())
    }

    /// The administration endpoint, as a confirmation shows it.
    pub fn admin_endpoint(&self, args: &HostAdminConnectionArgs) -> Result<String, OperationError> {
        self.admin_target(args)?
            .0
            .ok_or(OperationError::AdminEndpointMissing)
    }

    fn admin_target(
        &self,
        args: &HostAdminConnectionArgs,
    ) -> Result<(Option<String>, Option<String>), OperationError> {
        let overrides = ContextOverrides {
            admin_endpoint: args.admin_endpoint.clone(),
            admin_token: args.token()?,
            ..self.overrides.clone()
        };
        let context = context::resolve(&overrides)?;
        Ok((context.admin_endpoint, context.admin_token))
    }

    /// Returns the revision to send, or nothing when the command must read it first.
    pub fn given_revision(&self, args: RevisionArgs) -> Result<Option<i64>, OperationError> {
        if args.expected_revision.is_some() || args.use_current_revision {
            return Ok(args.expected_revision);
        }
        if self.console.terminal.interactive && !self.approved {
            return Ok(None);
        }
        Err(OperationError::Usage(
            "pass --expected-revision <REVISION>, or --use-current-revision to accept the current one",
        ))
    }

    /// Fails early when the change needs an answer that nobody can give.
    pub fn must_ask(&self, change: Change) -> Result<bool, OperationError> {
        let ask = change.unseen || (change.high_risk && !self.approved);
        if ask && !self.console.terminal.interactive {
            return Err(OperationError::Usage(if change.unseen {
                "this change needs an explicit target when nobody can confirm it"
            } else {
                "this change needs confirmation; pass --yes to approve it"
            }));
        }
        Ok(ask)
    }

    /// Checks the options of a change before the command connects to the Host.
    pub fn plan_change(
        &self,
        high_risk: bool,
        unseen_target: bool,
        revision: RevisionArgs,
    ) -> Result<Approval, OperationError> {
        let given = self.given_revision(revision)?;
        let ask = self.must_ask(Change {
            high_risk,
            unseen: unseen_target || (given.is_none() && !revision.use_current_revision),
        })?;
        Ok(Approval {
            revision: given,
            ask,
        })
    }

    /// Returns the revision to send. It reads and shows the target when the plan requires it.
    pub async fn settle_change(
        &mut self,
        approval: Approval,
        title: &str,
        read: impl AsyncFnOnce() -> Result<Subject, OperationError>,
    ) -> Result<i64, OperationError> {
        if let (Some(revision), false) = (approval.revision, approval.ask) {
            return Ok(revision);
        }
        let mut subject = read().await?;
        let revision = approval.revision.unwrap_or(subject.revision);
        if approval.ask {
            subject.details.push(("Revision", revision.to_string()));
            self.ask(title, &subject.details, None)?;
        }
        Ok(revision)
    }

    pub fn ask(
        &mut self,
        title: &str,
        details: &[(&'static str, String)],
        typed: Option<&str>,
    ) -> Result<(), OperationError> {
        let accepted = self.console.confirm(&Confirmation {
            title,
            details,
            typed,
        })?;
        if accepted {
            Ok(())
        } else {
            Err(OperationError::Declined)
        }
    }

    /// Reads one page, or every page, and says how to continue when more remain.
    pub async fn read_pages(
        &mut self,
        page: Page,
        mut fetch: impl AsyncFnMut(String) -> Result<Value, OperationError>,
    ) -> Result<Value, OperationError> {
        let mut result = fetch(page.first.unwrap_or_default()).await?;
        loop {
            let next = result.text_at(page.next);
            if next.is_empty() {
                return Ok(result);
            }
            if !page.all {
                self.console
                    .notice(&["More results: add --all, or ", page.option, " ", &next].concat());
                return Ok(result);
            }
            let mut following = fetch(next.clone()).await?;
            if following.text_at(page.next) == next {
                return Err(OperationError::Internal);
            }
            let rows = following.get_mut(page.rows).map(Value::take);
            let continuation = following.get_mut(page.next).map(Value::take);
            if let (Some(Value::Array(all)), Some(Value::Array(rows))) =
                (result.get_mut(page.rows), rows)
            {
                all.extend(rows);
            }
            if let Some(field) = result.get_mut(page.next) {
                *field = continuation.unwrap_or_default();
            }
        }
    }

    /// Approves a change that needs the exact name of its target.
    pub fn approve_by_name(
        &mut self,
        title: &str,
        details: &[(&'static str, String)],
        name: &str,
        given: Option<&str>,
    ) -> Result<(), OperationError> {
        match given {
            Some(given) if given == name => Ok(()),
            Some(_) => Err(OperationError::Usage(
                "--confirm does not match the name of the target",
            )),
            None if self.console.terminal.interactive => self.ask(title, details, Some(name)),
            None => Err(OperationError::Usage(
                "this change needs confirmation; pass --confirm with the name of the target",
            )),
        }
    }

    /// Approves a change that has no revision to show.
    pub fn approve(
        &mut self,
        title: &str,
        details: &[(&'static str, String)],
    ) -> Result<(), OperationError> {
        let change = Change {
            high_risk: true,
            unseen: false,
        };
        if self.must_ask(change)? {
            self.ask(title, details, None)?;
        }
        Ok(())
    }
}

/// Stops a Host that was started only for this command.
pub async fn stop_temporary(process: Option<LocalHostProcess>) -> Result<(), OperationError> {
    match process {
        Some(process) => process.shutdown().await,
        None => Ok(()),
    }
}

/// Rejects a context whose Host would disappear, and its data with it, when the command ends.
pub fn require_running_host(context: &ResolvedContext) -> Result<(), OperationError> {
    if context.kind != TargetKind::Grpc {
        return Err(OperationError::HostRequired);
    }
    if context.token.as_deref().is_none_or(str::is_empty) {
        return Err(OperationError::TokenMissing);
    }
    Ok(())
}

pub fn scope_details(context: &ResolvedContext, scope: &Scope) -> [(&'static str, String); 2] {
    [
        (
            "Context",
            context.name.clone().unwrap_or_else(|| "(none)".into()),
        ),
        (
            "Scope",
            [
                scope.organization.as_str(),
                scope.project.as_str(),
                scope.environment.as_str(),
            ]
            .join(" / "),
        ),
    ]
}

pub fn read_token_file(path: &Path) -> Result<String, OperationError> {
    let contents = fs::read_to_string(path).map_err(|source| OperationError::io(path, source))?;
    clean_token(&contents).ok_or_else(|| OperationError::io(path, IoErrorKind::InvalidData.into()))
}

/// Accepts one token with surrounding whitespace, such as the final newline of a file.
pub fn clean_token(contents: &str) -> Option<String> {
    let token = contents.trim();
    (!token.is_empty() && !token.contains(char::is_whitespace)).then(|| token.to_owned())
}

/// Parses a duration such as `500ms`, `30s`, `5m` or `1h`.
pub fn parse_duration(text: &str) -> Result<Duration, OperationError> {
    const HELP: OperationError =
        OperationError::Usage("use a number and a unit: 500ms, 30s, 5m or 1h");
    let digits = text.len()
        - text
            .trim_start_matches(|digit: char| digit.is_ascii_digit())
            .len();
    let (number, unit) = text.split_at(digits);
    let number = number.parse::<u64>().map_err(|_| HELP)?;
    let millis = match unit {
        "ms" => Some(number),
        "s" => number.checked_mul(1_000),
        "m" => number.checked_mul(60_000),
        "h" => number.checked_mul(3_600_000),
        _ => None,
    };
    match millis {
        // tonic sends the limit as at most eight digits, so a day is a safe upper bound.
        Some(millis) if (1..=86_400_000).contains(&millis) => Ok(Duration::from_millis(millis)),
        Some(_) => Err(OperationError::Usage(
            "the duration must be between 1ms and 24h",
        )),
        None => Err(HELP),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::context::ContextOverrides;
    use crate::operation_error::OperationError;
    use crate::output::OutputFormat;
    use crate::session::{Change, RevisionArgs, Session, clean_token, parse_duration};
    use crate::ui::console::Console;
    use crate::ui::terminal::Terminal;

    fn with_session<T>(
        interactive: bool,
        approved: bool,
        answer: &str,
        test: impl FnOnce(&mut Session<'_, '_>) -> T,
    ) -> T {
        let (mut out, mut messages) = (Vec::new(), Vec::new());
        let mut input = answer.as_bytes();
        let terminal = Terminal {
            interactive,
            ..Terminal::piped()
        };
        let mut console = Console::new(terminal, &mut out, &mut messages, &mut input);
        test(&mut Session {
            console: &mut console,
            command: "test",
            format: OutputFormat::Table,
            overrides: ContextOverrides::default(),
            timeout: None,
            approved,
        })
    }

    #[test]
    fn a_script_must_name_the_revision_or_accept_the_current_one() {
        // Arrange
        let missing = RevisionArgs::default();
        let current = RevisionArgs {
            use_current_revision: true,
            ..missing
        };
        let given = RevisionArgs {
            expected_revision: Some(0),
            ..missing
        };

        // Act and assert
        with_session(false, true, "", |session| {
            assert!(matches!(
                session.given_revision(missing),
                Err(OperationError::Usage(_))
            ));
            assert!(matches!(session.given_revision(current), Ok(None)));
            assert!(matches!(session.given_revision(given), Ok(Some(0))));
        });
        with_session(true, false, "", |session| {
            assert!(matches!(session.given_revision(missing), Ok(None)));
        });
    }

    #[test]
    fn a_high_risk_change_never_runs_without_an_approval() {
        // Arrange
        let change = Change {
            high_risk: true,
            unseen: false,
        };

        // Act and assert
        with_session(false, false, "y\n", |session| {
            assert!(session.must_ask(change).is_err());
        });
        with_session(false, true, "", |session| {
            assert!(matches!(session.must_ask(change), Ok(false)));
        });
        with_session(true, false, "\n", |session| {
            assert!(matches!(
                session.approve("Cancel", &[]),
                Err(OperationError::Declined)
            ));
        });
        with_session(true, false, "y\n", |session| {
            assert!(session.approve("Cancel", &[]).is_ok());
        });
    }

    #[test]
    fn yes_does_not_approve_a_target_the_user_has_not_seen() {
        // Arrange
        let change = Change {
            high_risk: true,
            unseen: true,
        };

        // Act and assert
        with_session(false, true, "", |session| {
            assert!(session.must_ask(change).is_err());
        });
        with_session(true, true, "", |session| {
            assert!(matches!(session.must_ask(change), Ok(true)));
        });
    }

    #[test]
    fn tokens_lose_only_their_surrounding_whitespace() {
        assert_eq!(clean_token(" secret\r\n").as_deref(), Some("secret"));
        assert_eq!(clean_token("two tokens"), None);
        assert_eq!(clean_token("\n"), None);
    }

    #[test]
    fn durations_need_a_unit_and_a_sane_size() {
        assert_eq!(
            parse_duration("500ms").ok(),
            Some(Duration::from_millis(500))
        );
        assert_eq!(parse_duration("5m").ok(), Some(Duration::from_secs(300)));
        for invalid in [
            "",
            "5",
            "s",
            "0s",
            "25h",
            "5 m",
            "-1s",
            "99999999999999999999h",
        ] {
            assert!(parse_duration(invalid).is_err(), "{invalid}");
        }
    }
}
