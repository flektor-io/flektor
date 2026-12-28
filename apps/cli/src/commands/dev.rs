use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use clap::Args;
use serde_json::{Value, json};
use tokio::fs::read_dir as FsReadDir;
use tokio::net::TcpStream;
use tokio::time::{interval as TimeInterval, timeout as TimeTimeout};

use crate::client::ControlClient;
use crate::commands::documents::is_yaml;
use crate::commands::workflow::{
    DefinitionKind, RegisterArgs, WorkflowValidationLevel, register, validate_file,
};
use crate::context::{self, ContextType, DEFAULT_LOCAL_ORGANIZATION, StoredContext};
use crate::host_error::CliExitCode;
use crate::local::{LocalHostExit, LocalHostProcess};
use crate::operation_error::OperationError;
use crate::output::OutputFormat;
use crate::session::{Outcome, Session};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
/// A file must stay unchanged this long, so a half-written file is not registered.
const SETTLE_TIME: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Args)]
pub struct DevArgs {
    /// Address for gRPC clients and flektorctl
    #[arg(long, value_name = "ADDRESS", default_value = "127.0.0.1:50051")]
    pub grpc_bind: String,
    /// Address for HTTP clients
    #[arg(long, value_name = "ADDRESS", default_value = "127.0.0.1:3000")]
    pub http_bind: String,
    /// Register the workflows of this directory, and again when they change
    #[arg(long, value_name = "DIRECTORY")]
    pub watch: Option<PathBuf>,
    /// Name of the context that other terminals use while this Host runs
    #[arg(long, value_name = "NAME", default_value = "dev")]
    pub context_name: String,
}

impl DevArgs {
    pub async fn execute(self, session: &mut Session<'_, '_>) -> Result<Outcome, OperationError> {
        let config_path = context::config_path(session.overrides.config.as_deref())?;
        let resolved = session.context()?;
        let mut published = StoredContext::new(self.context_name.clone(), ContextType::Grpc);
        published.managed = true;
        published.organization = Some(
            resolved
                .organization
                .clone()
                .unwrap_or_else(|| DEFAULT_LOCAL_ORGANIZATION.into()),
        );
        published.project = Some(resolved.project.clone());
        published.environment = Some(resolved.environment.clone());
        check_context_name(&config_path, &self.context_name).await?;

        let organization = published.organization.as_deref().unwrap_or_default();
        let process =
            LocalHostProcess::spawn_with_options(&self.grpc_bind, &self.http_bind, organization)
                .await?;
        published.endpoint = Some(process.endpoint().to_owned());
        published.token = Some(process.token().to_owned());
        let endpoints = json!({
            "endpoint": process.endpoint(),
            "httpEndpoint": process.http_endpoint(),
            "context": self.context_name,
        });
        let served = async {
            publish(&config_path, &published)?;
            self.announce(&process, session, &endpoints)?;
            match &self.watch {
                Some(root) => {
                    let mut client = ControlClient::connect(
                        process.endpoint(),
                        Some(process.token()),
                        session.limits(),
                    )
                    .await?;
                    watch_workflows(root, &mut client, &published, session).await
                }
                None => {
                    LocalHostExit::shutdown_signal()
                        .await
                        .map_err(|_| SIGNAL_ERROR)?;
                    Ok(Value::Null)
                }
            }
        }
        .await;
        let withdrawn = withdraw(&config_path, &published);
        let stopped = process.shutdown().await;
        let watch = served?;
        withdrawn?;
        stopped?;
        if matches!(session.format, OutputFormat::Table | OutputFormat::Name) {
            session.console.notice("Flektor dev stopped.");
        } else {
            let mut event = endpoints;
            event["status"] = "stopped".into();
            event["watch"] = watch;
            session.emit_event(&event)?;
        }
        Ok(Outcome::Shown(CliExitCode::Success))
    }

    fn announce(
        &self,
        process: &LocalHostProcess,
        session: &mut Session<'_, '_>,
        endpoints: &Value,
    ) -> Result<(), OperationError> {
        if !matches!(session.format, OutputFormat::Table | OutputFormat::Name) {
            let mut event = endpoints.clone();
            event["status"] = "ready".into();
            session.emit_event(&event)?;
        }
        let mut lines = vec![
            "Flektor dev is ready".to_owned(),
            String::new(),
            ["  gRPC      ", process.endpoint()].concat(),
            ["  HTTP      ", process.http_endpoint()].concat(),
            ["  Context   ", &self.context_name].concat(),
            "  Data      in memory; lost when this process stops".into(),
        ];
        if let Some(root) = &self.watch {
            lines.push(["  Watching  ", &root.display().to_string()].concat());
        }
        lines.extend([
            String::new(),
            "In another terminal:".into(),
            [
                "  flektorctl --context ",
                &self.context_name,
                " execution list",
            ]
            .concat(),
            String::new(),
            "Press Ctrl-C to stop.".into(),
        ]);
        session.console.notice(&lines.join("\n"));
        Ok(())
    }
}

const SIGNAL_ERROR: OperationError =
    OperationError::Usage("could not wait for the shutdown signal");

/// Refuses a name that belongs to the user, or to another `flektorctl dev` that still runs.
async fn check_context_name(path: &Path, name: &str) -> Result<(), OperationError> {
    let config = context::load(path)?;
    let Some(existing) = config.find(name) else {
        return Ok(());
    };
    if !existing.managed {
        return Err(OperationError::ContextExists {
            name: name.to_owned(),
        });
    }
    let address = existing
        .endpoint
        .as_deref()
        .and_then(|endpoint| endpoint.split_once("://"))
        .map(|(_, address)| address.trim_end_matches('/'))
        .unwrap_or_default();
    let probe = TimeTimeout(Duration::from_secs(1), TcpStream::connect(address)).await;
    if matches!(probe, Ok(Ok(_))) {
        return Err(OperationError::ContextInUse {
            name: name.to_owned(),
        });
    }
    Ok(())
}

fn publish(path: &Path, published: &StoredContext) -> Result<(), OperationError> {
    let mut config = context::load(path)?;
    if config
        .find(&published.name)
        .is_some_and(|existing| !existing.managed)
    {
        return Err(OperationError::ContextExists {
            name: published.name.clone(),
        });
    }
    config.put(published.clone());
    context::save(path, &config)
}

/// Removes the context only while it still is the one that this process wrote.
fn withdraw(path: &Path, published: &StoredContext) -> Result<(), OperationError> {
    let mut config = context::load(path)?;
    let ours = config
        .find(&published.name)
        .is_some_and(|existing| existing.managed && existing.token == published.token);
    if ours {
        config.remove(&published.name);
        context::save(path, &config)?;
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct WorkflowFileState {
    length: u64,
    modified: Option<SystemTime>,
}

async fn watch_workflows(
    root: &Path,
    client: &mut ControlClient,
    published: &StoredContext,
    session: &mut Session<'_, '_>,
) -> Result<Value, OperationError> {
    let mut previous = BTreeMap::new();
    let mut pending = BTreeMap::new();
    let mut registered = 0u64;
    let mut invalid = 0u64;
    let mut poll = TimeInterval(POLL_INTERVAL);
    let shutdown = LocalHostExit::shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut shutdown => {
                result.map_err(|_| SIGNAL_ERROR)?;
                return Ok(json!({"registered": registered, "invalid": invalid}));
            }
            _ = poll.tick() => {}
        }
        let current = scan_workflow_files(root).await?;
        let now = Instant::now();
        for (path, state) in &current {
            if previous.get(path) != Some(state) {
                pending.insert(path.clone(), now);
            }
        }
        pending.retain(|path, _| current.contains_key(path));
        previous = current;
        let due = pending
            .iter()
            .filter(|(_, changed_at)| now.duration_since(**changed_at) >= SETTLE_TIME)
            .map(|(path, _)| path.clone())
            .collect::<Vec<_>>();
        for path in due {
            pending.remove(&path);
            let shown = path.display().to_string();
            match register_changed_workflow(client, published, &path).await {
                Ok(None) => {
                    registered += 1;
                    session.console.notice(&["Registered ", &shown].concat());
                }
                Ok(Some(findings)) => {
                    invalid += 1;
                    session
                        .console
                        .notice(&["Not registered: ", &shown, " is invalid", &findings].concat());
                }
                Err(error) => {
                    invalid += 1;
                    session
                        .console
                        .notice(&["Not registered: ", &shown, ": ", &error.to_string()].concat());
                }
            }
        }
    }
}

/// Registers one file. An invalid definition is not sent and returns its findings.
async fn register_changed_workflow(
    client: &mut ControlClient,
    published: &StoredContext,
    path: &Path,
) -> Result<Option<String>, OperationError> {
    let report = validate_file(path, WorkflowValidationLevel::Structural, &[])?;
    if report["valid"] != Value::Bool(true) {
        let findings = report["diagnostics"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|finding| {
                let field = |name: &str| finding[name].as_str().unwrap_or_default().to_owned();
                [
                    "\n  ".to_owned(),
                    field("code"),
                    " at ".into(),
                    field("path"),
                ]
            })
            .collect();
        return Ok(Some(findings));
    }
    register(
        client,
        published.scope(),
        RegisterArgs {
            definition_file: path.to_path_buf(),
            kind: DefinitionKind::Graph,
            workflow_id: None,
            version: None,
        },
    )
    .await?;
    Ok(None)
}

async fn scan_workflow_files(
    root: &Path,
) -> Result<BTreeMap<PathBuf, WorkflowFileState>, OperationError> {
    let mut directories = vec![root.to_path_buf()];
    let mut files = BTreeMap::new();
    while let Some(directory) = directories.pop() {
        let failed = |source| OperationError::io(&directory, source);
        let mut entries = FsReadDir(&directory).await.map_err(failed)?;
        while let Some(entry) = entries.next_entry().await.map_err(failed)? {
            let path = entry.path();
            let file_type = entry
                .file_type()
                .await
                .map_err(|source| OperationError::io(&path, source))?;
            if file_type.is_dir() {
                directories.push(path);
            } else if file_type.is_file()
                && (is_yaml(&path) || path.extension().is_some_and(|name| name == "json"))
            {
                let metadata = entry
                    .metadata()
                    .await
                    .map_err(|source| OperationError::io(&path, source))?;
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

#[cfg(test)]
mod tests {
    use std::env::temp_dir as EnvTempDir;
    use std::fs;

    use uuid::Uuid;

    use crate::commands::dev::{check_context_name, scan_workflow_files};
    use crate::context::{ContextConfig, ContextType, StoredContext, load, save};

    #[tokio::test]
    async fn the_watcher_finds_nested_json_and_yaml_files_only() {
        // Arrange
        let root = EnvTempDir().join(format!("flektorctl-dev-test-{}", Uuid::new_v4()));
        let nested = root.join("nested");
        fs::create_dir_all(&nested).expect("watch root");
        fs::write(root.join("order.json"), b"{}").expect("JSON file");
        fs::write(nested.join("order.yaml"), b"{}").expect("YAML file");
        fs::write(nested.join("notes.txt"), b"ignored").expect("other file");

        // Act
        let files = scan_workflow_files(&root).await.expect("scan");

        // Assert
        assert_eq!(
            files.into_keys().collect::<Vec<_>>(),
            [nested.join("order.yaml"), root.join("order.json")]
        );
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[tokio::test]
    async fn a_context_that_the_user_created_is_never_replaced() {
        // Arrange
        let directory = EnvTempDir().join(format!("flektorctl-dev-context-{}", Uuid::new_v4()));
        let path = directory.join("config.yaml");
        let mut config = ContextConfig::default();
        config.put(StoredContext::new("dev".into(), ContextType::Local));
        save(&path, &config).expect("save");

        // Act
        let error = check_context_name(&path, "dev").await.expect_err("in use");

        // Assert
        assert_eq!(error.code(), "CONTEXT_CONFLICT");
        assert_eq!(load(&path).expect("load").contexts.len(), 1);
        fs::remove_dir_all(directory).expect("cleanup");
    }
}
