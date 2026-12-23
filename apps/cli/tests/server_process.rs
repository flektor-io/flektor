#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio, id as ProcessId};
use std::thread::{JoinHandle, spawn as ThreadSpawn};
use std::time::Duration;

use flektor_contracts::tls;
use flektor_sdk::client::{FlektorError, WorkflowRegistration};
use flektor_sdk::{ExecutionStatus, Flektor, FlektorConnection, Scope};
use reqwest::{Client, StatusCode};
use serde_json::json;

struct Server {
    child: Child,
    http: String,
    stderr: Option<JoinHandle<String>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(arguments: &[&str], token: Option<&str>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_flektor-server"));
        command
            .args(["--grpc-bind", "127.0.0.1:0", "--http-bind", "127.0.0.1:0"])
            .args(arguments)
            .env(
                "FLEKTORCTL_LOCAL_HOST_BIN",
                env!("CARGO_BIN_EXE_flektorctl"),
            )
            .env_remove("FLEKTOR_TOKEN")
            .env_remove("FLEKTOR_ORGANIZATION")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(token) = token {
            command.env("FLEKTOR_TOKEN", token);
        }
        let mut child = command.spawn().expect("start the server");
        let mut reader = BufReader::new(child.stderr.take().expect("server stderr"));
        let mut first = String::new();
        reader.read_line(&mut first).expect("server startup line");
        let endpoints: Vec<_> = first
            .split_whitespace()
            .filter(|word| word.starts_with("http://"))
            .map(|word| word.trim_end_matches(';').to_owned())
            .collect();
        assert_eq!(endpoints.len(), 2, "unexpected startup output: {first}");
        Self {
            child,
            http: endpoints[1].clone(),
            stderr: Some(ThreadSpawn(move || {
                reader.read_to_string(&mut first).expect("server stderr");
                first
            })),
        }
    }

    fn stop(mut self) -> String {
        self.child.kill().expect("stop the server");
        self.child.wait().expect("reap the server");
        let output = self.stderr.take().expect("server output reader");
        output.join().expect("server output")
    }
}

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

fn fixture_token() -> String {
    "fixture-token-".repeat(5)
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
    // Act
    let printed = Server::start(&[], None).stop();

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
