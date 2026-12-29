use flektor_sdk::testing::TestSession;
use flektor_sdk::{Workflow, explain};
use serde_json::{Map, Value, json};
use std::env::var as EnvVar;
use std::error::Error;
use std::fs::read as FsRead;
use std::io::Error as IoError;
use tokio::time::Duration as TimeDuration;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let fixture_path = EnvVar("FLEKTOR_CONFORMANCE_FIXTURE")
        .unwrap_or_else(|_| "contracts/1.0.0/fixtures/sdk-playground.json".to_owned());
    let fixture: Value = serde_json::from_slice(&FsRead(fixture_path)?)?;
    let valid_scenario = scenario(&fixture, "sdk-graph-authoring")?;
    let invalid_scenario = scenario(&fixture, "sdk-graph-invalid")?;
    let simulation_scenario = scenario(&fixture, "sdk-test-session-terminal")?;

    let document = fixture_document(valid_scenario)?;
    let simulation_document = fixture_document(simulation_scenario)?;
    let validation = document.validate();
    let invalid_document = invalid_scenario
        .get("document")
        .ok_or_else(|| IoError::other("invalid scenario is missing document"))?;
    let invalid_validation = Workflow::parse(&serde_json::to_vec(invalid_document)?);
    let (invalid_valid, invalid_diagnostics) = match invalid_validation {
        Ok(document) => {
            let report = document.validate();
            (report.valid(), report.diagnostics.len())
        }
        Err(report) => (false, report.diagnostics.len()),
    };
    let expected_valid = expected_bool(valid_scenario, "valid")?;
    let expected_invalid = expected_bool(invalid_scenario, "valid")?;
    if validation.valid() != expected_valid || invalid_valid != expected_invalid {
        return Err("authoring validation does not match fixture expectations".into());
    }

    let explanation = explain(document.workflow(), None);
    if !explanation.valid {
        return Err("workflow explanation is invalid".into());
    }

    let simulation_input: Map<String, Value> = serde_json::from_value(
        simulation_scenario
            .get("input")
            .cloned()
            .ok_or("simulation scenario is missing input")?,
    )?;
    let session = TestSession::builder().build().await?;
    let registration = session.register(simulation_document).await?;
    let execution = session.start(&registration, simulation_input).await?;
    session.run_until_idle().await?;
    let result = execution.result().await?;
    let trace = result.trace;
    let expected_simulation_status = expected_string(simulation_scenario, "status")?;
    if trace.status.as_str() != expected_simulation_status {
        return Err(format!(
            "simulation status mismatch: got {}, want {expected_simulation_status}",
            trace.status.as_str()
        )
        .into());
    }

    let valid_workflow_id = expected_string(valid_scenario, "workflowId")?;
    let simulation_workflow_id = expected_string(simulation_scenario, "workflowId")?;
    let mut output = json!({
        "language": "rust",
        "scenarios": [
            {
                "id": "sdk-graph-authoring",
                "mode": "authoring",
                "valid": validation.valid(),
                "workflow": valid_workflow_id,
                "digest": document.digest(),
            },
            {
                "id": "sdk-graph-invalid",
                "mode": "authoring",
                "valid": invalid_valid,
                "diagnostics": invalid_diagnostics,
            },
            {
            "id": "sdk-test-session-terminal",
            "mode": "test-session",
                "status": trace.status,
                "workflow": simulation_workflow_id,
                "nodes": trace.nodes.len(),
            }
        ]
    });

    #[cfg(feature = "protocol")]
    if let Some(endpoint) = EnvVar("FLEKTOR_CONFORMANCE_ENDPOINT")
        .ok()
        .filter(|endpoint| !endpoint.is_empty())
    {
        let remote_scenario = scenario(&fixture, "sdk-remote-terminal")?;
        output["remote"] = run_remote(&endpoint, remote_scenario).await?;
    }

    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn scenario<'a>(fixture: &'a Value, id: &str) -> Result<&'a Value, Box<dyn Error>> {
    fixture
        .get("scenarios")
        .and_then(Value::as_array)
        .and_then(|scenarios| {
            scenarios
                .iter()
                .find(|scenario| scenario.get("id").and_then(Value::as_str) == Some(id))
        })
        .ok_or_else(|| IoError::other(format!("fixture is missing scenario {id}")).into())
}

fn fixture_document(scenario: &Value) -> Result<Workflow, Box<dyn Error>> {
    let document = scenario
        .get("document")
        .ok_or_else(|| IoError::other("scenario is missing document"))?;
    Ok(Workflow::parse(&serde_json::to_vec(document)?)?)
}

fn expected_string(scenario: &Value, name: &str) -> Result<String, Box<dyn Error>> {
    scenario
        .get("expect")
        .and_then(|expect| expect.get(name))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| IoError::other(format!("fixture expectation {name} is missing")).into())
}

fn expected_bool(scenario: &Value, name: &str) -> Result<bool, Box<dyn Error>> {
    scenario
        .get("expect")
        .and_then(|expect| expect.get(name))
        .and_then(Value::as_bool)
        .ok_or_else(|| IoError::other(format!("fixture expectation {name} is missing")).into())
}

#[cfg(feature = "protocol")]
async fn run_remote(endpoint: &str, scenario: &Value) -> Result<Value, Box<dyn Error>> {
    use flektor_sdk::{Flektor, FlektorConnection, Scope};

    let token = EnvVar("FLEKTOR_CONFORMANCE_TOKEN")?;
    let connection = FlektorConnection::new(
        endpoint,
        Scope::new("example-org", "playground", "development"),
    )?
    .with_token(token);
    let runtime = Flektor::connect(connection).await?;
    let workflow = fixture_document(scenario)?;
    let expected_workflow_id = expected_string(scenario, "workflowId")?;
    let expected_status = expected_string(scenario, "status")?;
    let registration = runtime.register(workflow.json()).await?;
    if registration.workflow_id != expected_workflow_id {
        return Err(format!(
            "remote workflow mismatch: got {}, want {expected_workflow_id}",
            registration.workflow_id
        )
        .into());
    }
    let input = scenario
        .get("input")
        .cloned()
        .ok_or_else(|| IoError::other("remote scenario is missing input"))?;
    let execution = runtime.start(expected_workflow_id.clone(), input).await?;
    let deadline = TimeInstant::now() + TimeDuration::from_secs(10);
    let status = loop {
        let status = execution.status().await?;
        if is_terminal_status(status.as_str()) {
            break status;
        }
        if TimeInstant::now() >= deadline {
            return Err(format!("remote execution did not finish; last status: {status}").into());
        }
        TimeSleep(TimeDuration::from_millis(25)).await;
    };
    if status.as_str() != expected_status {
        return Err(format!("remote status mismatch: got {status}, want {expected_status}").into());
    }
    let result = execution.result().await?;
    runtime.close().await?;
    Ok(json!({
        "id": scenario.get("id").and_then(Value::as_str).unwrap_or("sdk-remote-terminal"),
        "mode": "remote",
        "workflow": registration.workflow_id,
        "status": status,
        "result": result,
    }))
}

#[cfg(feature = "protocol")]
fn is_terminal_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "succeeded" | "failed" | "cancelled" | "terminated" | "compensated"
    )
}
