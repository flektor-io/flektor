use std::sync::Arc;
use std::time::Duration as TimeDuration;
use tokio::time::timeout as TimeTimeout;

use flektor_sdk::code::host::{CodeEntrypointFuture, CodeWorkerRegistry, CodeWorkflowDefinition};
use flektor_sdk::code::runtime::{CodeContext, CodeError, ValueOrFailure, replay_code};
use flektor_sdk::code::shared_core::VmError;
use flektor_sdk::code::{WorkflowRef, host};
use flektor_sdk::host::HostComposition;
use flektor_sdk::{ExecutionStatus, Flektor, HostOptions, Scope};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Value, json};

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel, success,
};
use crate::scenarios::{case, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0401-code-imperative-run",
            ScenarioLevel::DurableCode,
            "Imperative durable code",
            "Record state and durable effects through CodeContext.",
            vec![case("success", ExpectedOutcome::Succeeded, imperative)],
        ),
        simple_scenario(
            "scn-0402-combinator-all-any",
            ScenarioLevel::DurableCode,
            "All and any combinators",
            "Build durable future trees for all and first-success semantics.",
            vec![case("success", ExpectedOutcome::Succeeded, all_any)],
        ),
        simple_scenario(
            "scn-0403-combinator-race-quorum",
            ScenarioLevel::DurableCode,
            "Race and quorum combinators",
            "Build first-completion and m-of-n durable future trees.",
            vec![case("success", ExpectedOutcome::Succeeded, race_quorum)],
        ),
        simple_scenario(
            "scn-0404-code-timeout",
            ScenarioLevel::DurableCode,
            "Durable timeout",
            "Represent timeout as a race against a durable timer.",
            vec![case("success", ExpectedOutcome::Succeeded, timeout)],
        ),
        simple_scenario(
            "scn-0405-durable-replay",
            ScenarioLevel::DurableCode,
            "Durable replay",
            "Replay the same deterministic code and compare its command digest.",
            vec![case("success", ExpectedOutcome::Succeeded, replay)],
        ),
        simple_scenario(
            "scn-0406-graph-code-local-host",
            ScenarioLevel::DurableCode,
            "Graph and Code through the local Host",
            "Run Graph to Code and Code to Graph calls through one real local Host and Worker.",
            vec![case(
                "both-directions",
                ExpectedOutcome::Succeeded,
                graph_code_local_host,
            )],
        ),
    ]
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn echo_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("playground-code-echo", "1.0.0")
        .entrypoint("playground_code_echo", echo_entrypoint)
        .expect("valid echo definition")
}

fn echo_entrypoint<'a>(ctx: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(playground_code_echo(ctx, input))
}

async fn playground_code_echo(ctx: &mut CodeContext, input: Value) -> Result<Value, CodeError> {
    let _ = ctx;
    Ok(json!({"reply": input["message"]}))
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn calls_graph_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("playground-code-calls-graph", "1.0.0")
        .entrypoint("playground_code_calls_graph", calls_graph_entrypoint)
        .expect("valid calls-graph definition")
}

fn calls_graph_entrypoint<'a>(ctx: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(playground_code_calls_graph(ctx, input))
}

async fn playground_code_calls_graph(
    ctx: &mut CodeContext,
    input: Value,
) -> Result<Value, CodeError> {
    let payload = serde_json::to_vec(&input)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    let future = ctx
        .workflow_ref(WorkflowRef::in_scope(
            "test-project",
            "test",
            "playground-graph-echo",
            "1.0.0",
        ))
        .run(payload, "application/json")?;
    let resolved = ctx.resolve(&future)?;
    let [ValueOrFailure::Value { bytes, .. }] = resolved.as_slice() else {
        return Ok(Value::Null);
    };
    serde_json::from_slice(bytes)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))
}

fn graph_code_local_host() -> Future {
    async move {
        let mut workers = CodeWorkerRegistry::default();
        workers
            .register_workflow(echo_definition())
            .map_err(|error| ScenarioError(error.to_string()))?;
        workers
            .register_workflow(calls_graph_definition())
            .map_err(|error| ScenarioError(error.to_string()))?;

        let extension = host::workflow_extension(Arc::new(workers))
            .map_err(|error| ScenarioError(error.to_string()))?;
        let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
            .options(HostOptions::default())
            .composition(HostComposition::stateless().mount_workflow_extension(extension))
            .build()
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let outcome = async {
            host.register(echo_definition().into_descriptor())
                .await
                .map_err(|error| ScenarioError(error.to_string()))?;
            host.register(calls_graph_definition().into_descriptor())
                .await
                .map_err(|error| ScenarioError(error.to_string()))?;
            host.register(graph_document(
                "playground-graph-echo",
                "core.end",
                json!({"reply": "@event.message"}),
                None,
            ))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
            host.register(graph_document(
                "playground-graph-calls-code",
                "core.workflow_call",
                json!({
                    "workflowId": "playground-code-echo",
                    "version": "1.0.0",
                    "input": {"map": {"message": "@event.message"}}
                }),
                Some(json!({"reply": "@node.invoke.output.reply"})),
            ))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;

            let graph_execution = host
                .start(
                    "playground-graph-calls-code",
                    json!({"message": "from-graph"}),
                )
                .await
                .map_err(|error| ScenarioError(error.to_string()))?;
            let graph_to_code = TimeTimeout(TimeDuration::from_secs(10), graph_execution.result())
                .await
                .map_err(|_| ScenarioError("Graph to Code call timed out".into()))?
                .map_err(|error| ScenarioError(error.to_string()))?;

            let code_execution = host
                .start(
                    "playground-code-calls-graph",
                    json!({"message": "from-code"}),
                )
                .await
                .map_err(|error| ScenarioError(error.to_string()))?;
            let code_to_graph = TimeTimeout(TimeDuration::from_secs(10), code_execution.result())
                .await
                .map_err(|_| ScenarioError("Code to Graph call timed out".into()))?
                .map_err(|error| ScenarioError(error.to_string()))?;

            if graph_to_code.status != ExecutionStatus::Succeeded
                || graph_to_code.output.as_ref() != Some(&json!({"reply": "from-graph"}))
            {
                return Err(ScenarioError(format!(
                    "Graph to Code result was not preserved: {graph_to_code:?}"
                )));
            }
            if code_to_graph.status != ExecutionStatus::Succeeded
                || code_to_graph.output.as_ref() != Some(&json!({"reply": "from-code"}))
            {
                return Err(ScenarioError(format!(
                    "Code to Graph result was not preserved: {code_to_graph:?}"
                )));
            }

            Ok(json!({
                "graphToCode": graph_to_code.output,
                "codeToGraph": code_to_graph.output,
                "host": "local-rust",
                "worker": "common"
            }))
        }
        .await;
        let close = host.close().await;
        let output = outcome?;
        close.map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(output))
    }
    .boxed()
}

fn graph_document(
    workflow_id: &str,
    first_operation: &str,
    first_input: Value,
    finish_input: Option<Value>,
) -> Value {
    let mut nodes = vec![json!({
        "id": "invoke",
        "operation": first_operation,
        "input": first_input
    })];
    let workflow = json!({
        "id": workflow_id,
        "entry": ["invoke"]
    });
    let mut edges = Vec::new();
    if let Some(finish_input) = finish_input {
        nodes.push(json!({
            "id": "finish",
            "operation": "core.end",
            "input": finish_input
        }));
        edges.push(json!({"from": "invoke", "to": "finish", "on": "succeeded"}));
    }
    let mut document = json!({
        "apiVersion": "1.0.0",
        "workflow": workflow,
        "nodes": nodes
    });
    if !edges.is_empty() {
        document["edges"] = json!(edges);
    }
    document
}

fn imperative() -> Future {
    async move {
        let trace = replay_code(
            |context, _| {
                context.state_set(b"answer".to_vec(), b"42".to_vec(), "text/plain".into())?;
                let _ = context.run("child")?;
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(
            json!({"commands": trace.commands.len(), "digest": trace.digest}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn all_any() -> Future {
    async move {
        let trace = replay_code(
            |context, _| {
                let left = context.sleep(1, Some("left"))?;
                let right = context.sleep(2, Some("right"))?;
                let all = context
                    .all(&[left.clone(), right.clone()])
                    .expect("all has children");
                let _any = context.any(&[left, right]).expect("any has children");
                let _ = all;
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(
            json!({"commands": trace.commands.len(), "futureTree": "all + firstSucceeded"}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn race_quorum() -> Future {
    async move {
        let trace = replay_code(
            |context, _| {
                let a = context.sleep(1, Some("a"))?;
                let b = context.sleep(2, Some("b"))?;
                let c = context.sleep(3, Some("c"))?;
                let _race = context
                    .race(&[a.clone(), b.clone(), c.clone()])
                    .expect("race has children");
                let _quorum = context.quorum(2, &[a, b, c]).expect("valid quorum");
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(
            json!({"commands": trace.commands.len(), "futureTree": "firstCompleted + quorum(2/3)"}),
        ))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn timeout() -> Future {
    async move {
        let trace = replay_code(|context, _| {
            let operation = context.run("slow-operation")?;
            let bounded = context.timeout(&operation, 10).expect("valid timeout");
            let _ = bounded;
            Ok(())
        }, None, 42).map_err(|error| ScenarioError(error.to_string()))?;
        Ok(success(json!({"commands": trace.commands.len(), "deadlineMs": 10, "timeout": "firstCompleted"})))
    }
    .boxed()
}

fn replay() -> Future {
    async move {
        let first = replay_code(
            |context, _| {
                context.state_set(b"stable".to_vec(), b"yes".to_vec(), "text/plain".into())?;
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        let second = replay_code(
            |context, _| {
                context.state_set(b"stable".to_vec(), b"yes".to_vec(), "text/plain".into())?;
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        if first.digest != second.digest || first.commands != second.commands {
            return Err(ScenarioError("replay command digest changed".into()));
        }
        Ok(successful_case(
            json!({"digest": first.digest, "commands": first.commands.len()}),
        ))
    }
    .boxed()
}
