#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::process::{Command, Stdio, id as ProcessId};
use std::time::Duration;

use flektor_contracts::tls;
use flektor_sdk::client::{FlektorError, WorkflowRegistration};
use flektor_sdk::{ExecutionStatus, Flektor, FlektorConnection, Scope};
use reqwest::{Client, StatusCode};
use serde_json::json;

#[path = "support/server.rs"]
mod server;
use server::{Server, fixture_token};

fn rejected(arguments: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_flektor-server"))
        .args(arguments)
        .env(
            "FLEKTORCTL_LOCAL_HOST_BIN",
            env!("CARGO_BIN_EXE_flektorctl"),
        )
        .env_remove("FLEKTOR_TOKEN")
        .env_remove("FLEKTOR_ORGANIZATION")
        .stdin(Stdio::null())
        .output()
        .expect("run the server");
    assert!(!output.status.success());
    String::from_utf8(output.stderr).expect("UTF-8 output")
}

async fn register(
    server: &Server,
    token: &str,
    organization: &str,
) -> Result<(Flektor, WorkflowRegistration), FlektorError> {
    let connection = FlektorConnection::new(
        server.http.clone(),
        Scope::new(organization, "orders", "test"),
    )
    .expect("connection")
    .with_token(token);
    let session = Flektor::connect(connection).await?;
    let registration = session
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "order", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await?;
    Ok((session, registration))
}

#[tokio::test]
async fn a_configured_server_runs_an_order_without_printing_its_token() {
    // Arrange
    let token = fixture_token();
    let path = EnvTempDir().join(format!("flektor-server-token-{}", ProcessId()));
    fs::write(&path, format!("{token}\n")).expect("token file");
    let server = Server::start(
        &[
            "--token-file",
            path.to_str().expect("UTF-8 path"),
            "--organization",
            "acme",
        ],
        None,
    );
    fs::remove_file(&path).expect("remove the token file");
    tls::initialize_tls_provider().expect("install the TLS provider");

    // Act
    let ready = Client::new()
        .get(format!("{}/readyz", server.http))
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .expect("readiness")
        .status();
    let (session, registration) = register(&server, &token, "acme").await.expect("register");
    let result = session.run(&registration, json!({})).await.expect("run");
    session.close().await.expect("close the client");
    let printed = server.stop();

    // Assert
    assert_eq!(ready, StatusCode::OK);
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    assert_eq!(result.output, Some(json!({"answer": 42})));
    assert!(!printed.contains(&token));
    assert!(!printed.contains("FLEKTOR_TOKEN"));
}

#[tokio::test]
async fn another_token_or_organization_is_rejected() {
    // Arrange
    let token = fixture_token();
    let server = Server::start(&[], Some(&token));

    // Act
    let allowed = register(&server, &token, "local").await;
    let other_token = register(&server, &"another-token-".repeat(5), "local").await;
    let other_organization = register(&server, &token, "acme").await;
    server.stop();

    // Assert
    assert!(allowed.is_ok());
    assert!(other_token.is_err());
    assert!(other_organization.is_err());
}

#[test]
fn a_generated_token_is_printed_once() {
    // Arrange
    let mut server = Server::start(&[], None);

    // Act
    server.wait_for("FLEKTOR_TOKEN=");
    let printed = server.stop();

    // Assert
    assert_eq!(printed.matches("FLEKTOR_TOKEN=").count(), 1);
}

#[test]
fn an_invalid_configuration_stops_before_listening() {
    // Arrange
    let token = fixture_token();

    // Act
    let short = rejected(&["--token", "short"]);
    let public = rejected(&["--grpc-bind", "0.0.0.0:0", "--token", &token]);
    let missing = rejected(&["--token-file", "does-not-exist"]);

    // Assert
    assert!(short.contains("at least 64 bytes"));
    assert!(!public.contains("listening on"));
    assert!(!public.contains(&token));
    assert!(missing.contains("could not read the token file"));
}

#[cfg(target_os = "linux")]
#[test]
fn a_system_without_ca_certificates_stops_with_the_reason() {
    // Act
    let output = Command::new(env!("CARGO_BIN_EXE_flektor-server"))
        .env(
            "FLEKTORCTL_LOCAL_HOST_BIN",
            env!("CARGO_BIN_EXE_flektorctl"),
        )
        .env("FLEKTOR_TOKEN", fixture_token())
        .env("SSL_CERT_FILE", "/dev/null")
        .env_remove("SSL_CERT_DIR")
        .stdin(Stdio::null())
        .output()
        .expect("run the server");

    // Assert
    let printed = String::from_utf8(output.stderr).expect("UTF-8 output");
    assert!(!output.status.success());
    assert!(printed.contains("check that the system has CA certificates"));
}

#[cfg(unix)]
#[test]
fn a_termination_signal_drains_the_server() {
    // Arrange
    let mut server = Server::start(&[], Some(&fixture_token()));

    // Act
    let signalled = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    let status = server.child.wait().expect("server exit");

    // Assert
    assert!(signalled.success());
    assert!(status.success());
}
