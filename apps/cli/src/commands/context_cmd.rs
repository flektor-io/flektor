use clap::{Args, Subcommand, ValueEnum};
use serde_json::{Value, json};

use crate::context::{self, ContextConfig, ContextType, StoredContext};
use crate::operation_error::OperationError;
use crate::session::{HostAdminConnectionArgs, Session};

#[derive(Clone, Debug, Subcommand)]
pub enum ContextCommand {
    /// Show the context that commands use by default
    Current,
    /// List every context
    List,
    /// Show one context, without its tokens
    Show {
        /// Context name; the current one when omitted
        name: Option<String>,
    },
    /// Make a context the default
    #[command(after_help = "Examples:\n  flektorctl context use production")]
    Use {
        /// Context name
        name: String,
    },
    /// Create a context, or change only the fields given
    #[command(
        after_help = "Examples:\n  flektorctl context set production --type grpc --endpoint https://host.example --organization acme --token-file token.txt\n  flektorctl context set production --project billing\n  flektorctl context set production --unset project"
    )]
    Set(Box<ContextSetArgs>),
    /// Delete a context and its stored tokens
    Delete {
        /// Context name
        name: String,
    },
}

impl ContextCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Current => "context current",
            Self::List => "context list",
            Self::Show { .. } => "context show",
            Self::Use { .. } => "context use",
            Self::Set(_) => "context set",
            Self::Delete { .. } => "context delete",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct ContextSetArgs {
    /// Context name
    pub name: String,
    /// Kind of Host, required for a new context: grpc for a running one, local for a temporary one
    #[arg(long = "type", value_enum)]
    pub kind: Option<ContextType>,
    /// Remove a stored field; repeat it for more fields
    #[arg(long, value_enum, value_name = "FIELD")]
    pub unset: Vec<ContextField>,
    #[command(flatten)]
    pub admin: HostAdminConnectionArgs,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ContextField {
    Endpoint,
    Token,
    AdminEndpoint,
    AdminToken,
    DataDir,
    Organization,
    Project,
    Environment,
    RunId,
}

impl ContextField {
    fn clear(self, context: &mut StoredContext) {
        match self {
            Self::Endpoint => context.endpoint = None,
            Self::Token => context.token = None,
            Self::AdminEndpoint => context.admin_endpoint = None,
            Self::AdminToken => context.admin_token = None,
            Self::DataDir => context.data_dir = None,
            Self::Organization => context.organization = None,
            Self::Project => context.project = None,
            Self::Environment => context.environment = None,
            Self::RunId => context.run_id = None,
        }
    }
}

pub fn execute(
    command: ContextCommand,
    session: &mut Session<'_, '_>,
) -> Result<Value, OperationError> {
    let path = context::config_path(session.overrides.config.as_deref())?;
    let mut config = context::load(&path)?;
    match command {
        ContextCommand::Current => Ok(json!({
            "currentContext": config.current_context,
            "context": config
                .current_context
                .as_deref()
                .and_then(|name| config.find(name))
                .map(StoredContext::summary),
        })),
        ContextCommand::List => Ok(json!({
            "currentContext": config.current_context,
            "contexts": config
                .contexts
                .iter()
                .map(|context| {
                    let mut summary = context.summary();
                    summary["current"] =
                        json!(config.current_context.as_deref() == Some(context.name.as_str()));
                    summary
                })
                .collect::<Vec<_>>(),
        })),
        ContextCommand::Show { name } => {
            let name =
                name.or_else(|| config.current_context.clone())
                    .ok_or(OperationError::Usage(
                        "no context is selected; pass a name or run: flektorctl context use <name>",
                    ))?;
            config
                .find(&name)
                .map(StoredContext::summary)
                .ok_or_else(|| config.missing_context(&name))
        }
        ContextCommand::Use { name } => {
            if config.find(&name).is_none() {
                return Err(config.missing_context(&name));
            }
            config.current_context = Some(name.clone());
            context::save(&path, &config)?;
            Ok(json!({ "currentContext": name }))
        }
        ContextCommand::Set(args) => {
            let name = args.name.clone();
            let summary = set(&mut config, &args, session)?;
            context::save(&path, &config)?;
            if config.current_context.is_none() {
                session
                    .console
                    .notice(&["Select it: flektorctl context use ", &name].concat());
            }
            Ok(summary)
        }
        ContextCommand::Delete { name } => {
            if config.find(&name).is_none() {
                return Err(config.missing_context(&name));
            }
            config.remove(&name);
            context::save(&path, &config)?;
            Ok(json!({ "deletedContext": name, "currentContext": config.current_context }))
        }
    }
}

fn set(
    config: &mut ContextConfig,
    args: &ContextSetArgs,
    session: &Session<'_, '_>,
) -> Result<Value, OperationError> {
    let mut stored = match (config.find(&args.name), args.kind) {
        (Some(existing), kind) => StoredContext {
            kind: kind.unwrap_or(existing.kind),
            // An edited context belongs to the user, so `flektorctl dev` must not remove it.
            managed: false,
            ..existing.clone()
        },
        (None, Some(kind)) => StoredContext::new(args.name.clone(), kind),
        (None, None) => {
            return Err(OperationError::Usage(
                "a new context needs --type grpc or --type local",
            ));
        }
    };
    for field in &args.unset {
        field.clear(&mut stored);
    }
    let admin_token = args.admin.token()?;
    let given = &session.overrides;
    for (field, value) in [
        (&mut stored.endpoint, &given.endpoint),
        (&mut stored.token, &given.token),
        (&mut stored.admin_endpoint, &args.admin.admin_endpoint),
        (&mut stored.admin_token, &admin_token),
        (&mut stored.organization, &given.organization),
        (&mut stored.project, &given.project),
        (&mut stored.environment, &given.environment),
        (&mut stored.run_id, &given.run_id),
    ] {
        if value.is_some() {
            field.clone_from(value);
        }
    }
    if given.data_dir.is_some() {
        stored.data_dir.clone_from(&given.data_dir);
    }
    let summary = stored.summary();
    config.put(stored);
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::path::Path;

    use clap::Parser;
    use futures::executor::block_on;
    use serde_json::Value;
    use uuid::Uuid;

    use crate::context::load;
    use crate::operation_error::OperationError;
    use crate::operations::{Cli, execute};
    use crate::ui::console::Console;
    use crate::ui::terminal::Terminal;

    fn run(config: &Path, args: &[&str]) -> Result<Value, OperationError> {
        let config = config.to_str().expect("path");
        let cli = Cli::try_parse_from(
            [
                "flektorctl",
                "--config",
                config,
                "--output",
                "json",
                "context",
            ]
            .iter()
            .chain(args),
        )
        .expect("parse");
        let (mut out, mut messages) = (Vec::new(), Vec::new());
        let mut input = "piped-secret\n".as_bytes();
        let mut console = Console::new(Terminal::piped(), &mut out, &mut messages, &mut input);
        block_on(execute(cli, &mut console))?;
        let output: Value = serde_json::from_slice(&out).expect("JSON");
        assert!(!output.to_string().contains("secret"));
        Ok(output["data"].clone())
    }

    #[test]
    fn set_changes_only_the_given_fields_and_unset_removes_one() {
        // Arrange
        let directory = EnvTempDir().join(format!("flektor-context-set-{}", Uuid::new_v4()));
        let config = directory.join("config.yaml");
        run(
            &config,
            &[
                "set",
                "prod",
                "--type",
                "grpc",
                "--endpoint",
                "https://host.example",
                "--organization",
                "acme",
                "--project",
                "billing",
                "--token-stdin",
            ],
        )
        .expect("create");

        // Act
        let changed = run(&config, &["set", "prod", "--environment", "live"]).expect("change");
        let cleared = run(&config, &["set", "prod", "--unset", "project"]).expect("clear");

        // Assert
        assert_eq!(changed["organization"], "acme");
        assert_eq!(changed["project"], "billing");
        assert_eq!(changed["environment"], "live");
        assert_eq!(changed["tokenSet"], true);
        assert_eq!(cleared["project"], Value::Null);
        assert_eq!(cleared["organization"], "acme");
        let stored = load(&config).expect("load");
        assert_eq!(stored.contexts[0].token.as_deref(), Some("piped-secret"));
        fs::remove_dir_all(directory).expect("cleanup");
    }

    #[test]
    fn deleting_the_current_context_leaves_none_selected() {
        // Arrange
        let directory = EnvTempDir().join(format!("flektor-context-delete-{}", Uuid::new_v4()));
        let config = directory.join("config.yaml");
        run(&config, &["set", "one", "--type", "local"]).expect("create");
        run(&config, &["use", "one"]).expect("use");

        // Act
        let deleted = run(&config, &["delete", "one"]).expect("delete");
        let missing = run(&config, &["use", "one"]).expect_err("missing");

        // Assert
        assert_eq!(deleted["currentContext"], Value::Null);
        assert_eq!(missing.exit_code().as_u8(), 3);
        assert!(load(&config).expect("load").contexts.is_empty());
        fs::remove_dir_all(directory).expect("cleanup");
    }
}
