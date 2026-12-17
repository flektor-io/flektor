use clap::Parser;
use flektor_app_cli::LocalHostProcess;
use std::env::var as EnvVar;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "flektor-server",
    version,
    about = "Run the local single-node Flektor server"
)]
struct ServerArgs {
    #[arg(long, default_value = "127.0.0.1:50051")]
    grpc_bind: String,
    #[arg(long, default_value = "127.0.0.1:3000")]
    http_bind: String,
    #[arg(long)]
    token: Option<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = ServerArgs::parse();
    let token = match args.token.or_else(|| EnvVar("FLEKTOR_TOKEN").ok()) {
        Some(token) => token,
        None => LocalHostProcess::generate_session_token(),
    };
    if token.len() < 64 {
        eprintln!("flektor-server: FLEKTOR_TOKEN must contain at least 64 bytes");
        return ExitCode::FAILURE;
    }
    match LocalHostProcess::spawn_with_options_and_token(&args.grpc_bind, &args.http_bind, &token)
        .await
    {
        Ok(process) => {
            eprintln!(
                "flektor-server listening on {} and {}; press Ctrl-C to stop",
                process.endpoint(),
                process.http_endpoint()
            );
            eprintln!("FLEKTOR_TOKEN={token}");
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
