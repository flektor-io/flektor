use std::error::Error as ErrorError;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::write as FsWrite;
use std::path::PathBuf;
use tokio::signal::ctrl_c as SignalCtrlC;

use clap::Parser;
use flektor_host::protocol_impl::ServerTransportLimits;
use flektor_host::protocol_impl::connect_json::{
    ConnectJsonOptions, ConnectJsonServer, MAX_REQUEST_BYTES,
};
use serde::Serialize;
use tokio::net::TcpListener;

#[derive(Debug, Parser)]
#[command(
    name = "flektor-sdk-gateway",
    version,
    about = "Private JSON gateway for SDK conformance against the Rust gRPC engine"
)]
struct Args {
    #[arg(long)]
    grpc_endpoint: String,
    #[arg(long, default_value = "127.0.0.1:0")]
    http_bind: String,
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    readiness: Option<PathBuf>,
}

#[derive(Serialize)]
struct Readiness<'a> {
    endpoint: &'a str,
    transport: &'static str,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn ErrorError>> {
    let args = Args::parse();
    let listener = TcpListener::bind(&args.http_bind).await?;
    let address = listener.local_addr()?;
    let endpoint = format!("http://{address}");
    let readiness = Readiness {
        endpoint: &endpoint,
        transport: "json-gateway-over-grpc",
    };
    if let Some(path) = args.readiness {
        if let Some(parent) = path.parent() {
            FsCreateDirAll(parent)?;
        }
        FsWrite(path, serde_json::to_vec_pretty(&readiness)?)?;
    }
    println!("{}", serde_json::to_string(&readiness)?);

    let transport_limits = ServerTransportLimits::default();
    let router = ConnectJsonOptions {
        grpc_endpoint: args.grpc_endpoint,
        bearer_token: args.token,
        max_request_bytes: MAX_REQUEST_BYTES,
        probes: None,
    }
    .into_router_with_transport_limits(transport_limits)?;
    ConnectJsonServer::new(listener, router, transport_limits)?
        .serve_with_graceful_shutdown(async {
            let _ = SignalCtrlC().await;
        })
        .await?;
    Ok(())
}
