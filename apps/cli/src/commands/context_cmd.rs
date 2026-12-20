use clap::{Args, Subcommand, ValueEnum};
use serde_json::{Value, json};
use std::path::PathBuf;

use crate::context::{self, StoredContext};
use crate::operations::OperationError;

#[derive(Clone, Debug, Subcommand)]
pub enum ContextCommand {
    Current,
    List,
    Use { name: String },
    Set(ContextSetArgs),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ContextType {
    Local,
    Grpc,
}

#[derive(Clone, Debug, Args)]
pub struct ContextSetArgs {
    pub name: String,
    #[arg(long = "type", value_enum)]
    pub kind: ContextType,
    #[arg(long)]
    pub endpoint: Option<String>,
    #[arg(long)]
    pub token: Option<String>,
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    #[arg(long)]
    pub organization: Option<String>,
    #[arg(long)]
    pub project: Option<String>,
    #[arg(long)]
    pub environment: Option<String>,
    #[arg(long)]
    pub run_id: Option<String>,
}

pub fn execute(
    command: ContextCommand,
    config_path: Option<&PathBuf>,
) -> Result<Value, OperationError> {
    let path = context::config_path(config_path.map(PathBuf::as_path))?;
    let mut config = context::load(&path)?;
    match command {
        ContextCommand::Current => {
            let selected = config
                .current_context
                .as_deref()
                .and_then(|name| config.contexts.iter().find(|item| item.name() == name));
            Ok(json!({
                "currentContext": config.current_context,
                "context": selected.map(StoredContext::summary),
            }))
        }
        ContextCommand::List => Ok(json!({
            "currentContext": config.current_context,
            "contexts": config.contexts.iter().map(StoredContext::summary).collect::<Vec<_>>(),
        })),
        ContextCommand::Use { name } => {
            if !config.contexts.iter().any(|item| item.name() == name) {
                return Err(OperationError::Message(format!(
                    "context `{name}` was not found"
                )));
            }
            config.current_context = Some(name.clone());
            context::save(&path, &config)?;
            Ok(json!({ "currentContext": name }))
        }
        ContextCommand::Set(args) => {
            let stored = match args.kind {
                ContextType::Local => {
                    if args.endpoint.is_some() || args.token.is_some() {
                        return Err(OperationError::Message(
                            "--endpoint and --token apply only to grpc contexts".into(),
                        ));
                    }
                    StoredContext::Local {
                        name: args.name,
                        data_dir: args.data_dir,
                        organization: args.organization,
                        project: args.project,
                        environment: args.environment,
                        run_id: args.run_id,
                    }
                }
                ContextType::Grpc => StoredContext::Grpc {
                    name: {
                        if args.data_dir.is_some() {
                            return Err(OperationError::Message(
                                "--data-dir applies only to local contexts".into(),
                            ));
                        }
                        args.name
                    },
                    endpoint: args.endpoint.ok_or_else(|| {
                        OperationError::Message("--endpoint is required for a grpc context".into())
                    })?,
                    token: args.token,
                    organization: args.organization,
                    project: args.project,
                    environment: args.environment,
                    run_id: args.run_id,
                },
            };
            if let Some(existing) = config
                .contexts
                .iter_mut()
                .find(|item| item.name() == stored.name())
            {
                *existing = stored.clone();
            } else {
                config.contexts.push(stored.clone());
            }
            context::save(&path, &config)?;
            Ok(stored.summary())
        }
    }
}
