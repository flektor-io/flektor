use clap::Parser;
use flektor_app_cli::LocalHostProcess;
use serde::Serialize;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::write as FsWrite;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "flektor-conformance-host",
    version,
    about = "Run an authenticated loopback Flektor host for SDK conformance"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:0")]
    grpc_bind: String,
    #[arg(long, default_value = "127.0.0.1:0")]
    http_bind: String,
    #[arg(long)]
    token: String,
    #[arg(long)]
    readiness: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Readiness<'a> {
    endpoint: &'a str,
    http_endpoint: &'a str,
    token: &'a str,
    contract_version: &'static str,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Args::parse();
    if args.token.len() < 16 {
        eprintln!("conformance host token must contain at least 16 characters");
        return ExitCode::from(2);
    }

    let process = match LocalHostProcess::spawn_for_conformance(
        &args.grpc_bind,
        &args.http_bind,
        &args.token,
    )
    .await
    {
        Ok(process) => process,
        Err(error) => {
            eprintln!("could not start conformance host: {error}");
            return ExitCode::FAILURE;
        }
    };

    let readiness = Readiness {
        endpoint: process.endpoint(),
        http_endpoint: process.http_endpoint(),
        token: process.token(),
        contract_version: "1.0.0",
    };
    if let Some(path) = args.readiness {
        if let Some(parent) = path.parent()
            && let Err(error) = FsCreateDirAll(parent)
        {
            eprintln!("could not create readiness directory: {error}");
            return ExitCode::FAILURE;
        }
        let content = match serde_json::to_vec_pretty(&readiness) {
            Ok(content) => content,
            Err(error) => {
                eprintln!("could not serialize readiness: {error}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(error) = FsWrite(path, content) {
            eprintln!("could not write readiness: {error}");
            return ExitCode::FAILURE;
        }
    }
    let readiness_json = match serde_json::to_string(&readiness) {
        Ok(readiness_json) => readiness_json,
        Err(error) => {
            eprintln!("could not serialize readiness: {error}");
            return ExitCode::FAILURE;
        }
    };
    println!("{readiness_json}");

    match process.wait_until_interrupted().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("conformance host stopped with error: {error}");
            ExitCode::FAILURE
        }
    }
}
