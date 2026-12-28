use clap::Parser;
use flektor_app_cli::{LocalHostExit, LocalHostProcess, ServerProfile};
use std::env::var as EnvVar;
use std::fs::read_to_string as FsReadToString;
use std::path::PathBuf;
use std::process::ExitCode;
use tokio::runtime::Builder;

/// Workflow registration and execution traverse deeply nested documents.
const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "flektor-server",
    version,
    about = "Run a Flektor server: local by default, or for remote clients with --config"
)]
struct ServerArgs {
    /// JSON profile with storage, verified callers, and listeners that can leave loopback.
    #[arg(long, exclusive = true)]
    config: Option<PathBuf>,
    /// Loopback address of the gRPC listener.
    #[arg(long, default_value = "127.0.0.1:50051")]
    grpc_bind: String,
    /// Loopback address of the HTTP listener.
    #[arg(long, default_value = "127.0.0.1:3000")]
    http_bind: String,
    /// Bearer token. Other local users can read it from the process list; prefer `--token-file`.
    #[arg(long, conflicts_with = "token_file")]
    token: Option<String>,
    /// File that contains the bearer token.
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// Organization that the token can use. `FLEKTOR_ORGANIZATION` sets it too.
    #[arg(long)]
    organization: Option<String>,
    /// Serve the versioned workflow API for clients that are not Flektor SDKs.
    #[arg(long)]
    workflow_api: bool,
}

impl ServerArgs {
    fn configured_token(&self) -> Result<Option<String>, &'static str> {
        let token = match &self.token_file {
            Some(path) => Some(
                FsReadToString(path)
                    .map_err(|_| "could not read the token file")?
                    .trim_end()
                    .to_owned(),
            ),
            None => self.token.clone().or_else(|| EnvVar("FLEKTOR_TOKEN").ok()),
        };
        if token
            .as_ref()
            .is_some_and(|token| token.len() < LocalHostProcess::MIN_TOKEN_BYTES)
        {
            return Err("the token must contain at least 64 bytes");
        }
        Ok(token)
    }

    async fn serve_profile(path: PathBuf) -> ExitCode {
        let served = match ServerProfile::from_file(&path) {
            Ok(profile) => {
                let stop = async {
                    if let Err(error) = LocalHostExit::shutdown_signal().await {
                        eprintln!("flektor-server: could not wait for a signal: {error}");
                    }
                };
                profile
                    .serve(stop, |started| {
                        eprintln!(
                            "flektor-server listening on {} and {}",
                            started.grpc_endpoint(),
                            started.http_endpoint()
                        );
                        if let Some(admin) = started.admin_endpoint() {
                            eprintln!("flektor-server administration on {admin}");
                        }
                    })
                    .await
            }
            Err(error) => Err(error),
        };
        match served {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("flektor-server: {error}");
                ExitCode::FAILURE
            }
        }
    }

    async fn serve_local(self) -> ExitCode {
        let args = self;
        let configured = match args.configured_token() {
            Ok(token) => token,
            Err(error) => {
                eprintln!("flektor-server: {error}");
                return ExitCode::FAILURE;
            }
        };
        let generated = configured.is_none();
        let token = configured.unwrap_or_else(LocalHostProcess::generate_session_token);
        let organization = args
            .organization
            .or_else(|| EnvVar("FLEKTOR_ORGANIZATION").ok())
            .unwrap_or_else(|| "local".into());
        match LocalHostProcess::spawn_with_options_and_token(
            &args.grpc_bind,
            &args.http_bind,
            &token,
            &organization,
            args.workflow_api,
        )
        .await
        {
            Ok(process) => {
                eprintln!(
                    "flektor-server listening on {} and {}; press Ctrl-C to stop",
                    process.endpoint(),
                    process.http_endpoint()
                );
                // Only a token that this process created is unknown to its operator.
                if generated {
                    eprintln!("FLEKTOR_TOKEN={token}");
                }
                match process.wait_until_interrupted().await {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(error) => {
                        eprintln!("flektor-server: {error}");
                        ExitCode::FAILURE
                    }
                }
            }
            Err(error) => {
                eprintln!("flektor-server: {error}");
                ExitCode::FAILURE
            }
        }
    }
}

fn main() -> ExitCode {
    let args = ServerArgs::parse();
    let mut builder = if args.config.is_some() {
        Builder::new_multi_thread()
    } else {
        Builder::new_current_thread()
    };
    let runtime = match builder
        .enable_all()
        .thread_stack_size(WORKER_STACK_BYTES)
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("flektor-server: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async {
        match args.config.clone() {
            // A worker thread has the larger stack; the main thread does not.
            Some(path) => tokio::spawn(ServerArgs::serve_profile(path))
                .await
                .unwrap_or(ExitCode::FAILURE),
            None => args.serve_local().await,
        }
    })
}
