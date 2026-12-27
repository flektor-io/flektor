#[path = "../src/recovery.rs"]
mod recovery;

use flektor_sdk::client::FlektorError;
use flektor_sdk::{Flektor, Scope, SessionTransport, Workflow};
use serde_json::json;

use recovery::settle;

const ORDER: &str = include_str!("../workflow.yaml");
const DELAY: &str = include_str!("../testing-delay-workflow.yaml");

fn scope() -> Scope {
    Scope::new("acme", "quickstart", "development")
}

fn order() -> Workflow {
    Workflow::from_yaml(ORDER).expect("order workflow parses")
}

fn unknown_operation() -> Workflow {
    Workflow::from_yaml(&ORDER.replace("core.set", "acme.missing:operation"))
        .expect("an unknown operation is still a well formed document")
}

async fn register_and_run(app: &Flektor, workflow: Workflow) -> Result<String, FlektorError> {
    let registration = app.register(workflow).await?;
    let result = app.run(&registration, json!({"orderId": 42})).await?;
    Ok(result.output.unwrap_or_default().to_string())
}

/// The close error is injected as a value. The public API offers no way to make the `close` of an
/// in-process session fail on demand.
fn failed_close() -> FlektorError {
    FlektorError::Host("injected close failure".into())
}

#[test]
fn parses_without_a_host_and_rejects_invalid_yaml() {
    order();

    let report = Workflow::from_yaml("workflow: [").expect_err("invalid YAML");

    assert_eq!(report.diagnostics[0].code, "invalid_document");
}

#[tokio::test]
async fn a_rejected_registration_leaves_the_session_usable() {
    let app = Flektor::create(scope()).await.expect("session");

    let error = app
        .register(unknown_operation())
        .await
        .expect_err("unknown operation");
    assert_eq!(error.code(), "OPERATOR_UNAVAILABLE");
    assert!(!error.retryable());
    let output = register_and_run(&app, order()).await.expect("next attempt");

    assert_eq!(output, r#"{"orderId":42,"status":"processed"}"#);
    app.close().await.expect("close");
}

#[tokio::test]
async fn a_remote_session_runs_the_same_order() {
    let host = Flektor::builder(scope())
        .transport(SessionTransport::Loopback)
        .build()
        .await
        .expect("session");
    let remote = Flektor::connect(host.connection().expect("loopback listener"))
        .await
        .expect("remote session");

    let output = register_and_run(&remote, order())
        .await
        .expect("remote run");
    remote.close().await.expect("remote close");

    assert_eq!(output, r#"{"orderId":42,"status":"processed"}"#);
    register_and_run(&host, order())
        .await
        .expect("closing a remote session leaves the Host running");
    host.close().await.expect("close");
}

#[tokio::test]
async fn cancels_a_waiting_execution() {
    let app = Flektor::create(scope()).await.expect("session");
    let registration = app
        .register(Workflow::from_yaml(DELAY).expect("delay workflow parses"))
        .await
        .expect("registration");
    let execution = app.start(&registration, json!({})).await.expect("start");

    execution.cancel("not needed").await.expect("cancel");
    let result = execution.result().await.expect("terminal result");

    assert_eq!(result.status.as_str(), "cancelled");
    app.close().await.expect("close");
}

#[tokio::test]
async fn the_run_error_survives_a_close_error() {
    let app = Flektor::create(scope()).await.expect("session");

    let run = register_and_run(&app, unknown_operation()).await;
    app.close().await.expect("close");
    let error = settle(run, Err(failed_close())).expect_err("both failed");

    assert_eq!(error.code(), "OPERATOR_UNAVAILABLE");
}

#[tokio::test]
async fn a_close_error_is_returned_when_the_run_succeeds() {
    let app = Flektor::create(scope()).await.expect("session");

    let run = register_and_run(&app, order()).await;
    app.close().await.expect("close");
    let error = settle(run, Err(failed_close())).expect_err("close failed");

    assert!(matches!(error, FlektorError::Host(_)));
}
