use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_core::expressions::ValueExpr;
use flektor_sdk::testing::TestSession;
use flektor_sdk::{Workflow, explain};
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel, success,
};
use crate::scenarios::{case, simple_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0101-hello-workflow",
            ScenarioLevel::Quickstart,
            "Hello workflow",
            "Build and execute a minimal mapping workflow through the public SDK testing session.",
            vec![case("success", ExpectedOutcome::Succeeded, hello)],
        ),
        simple_scenario(
            "scn-0102-parse-json-yaml",
            ScenarioLevel::Quickstart,
            "Parse JSON and YAML",
            "Normalize the same workflow from both supported document encodings.",
            vec![case("success", ExpectedOutcome::Succeeded, parse_documents)],
        ),
        simple_scenario(
            "scn-0103-canonical-digest",
            ScenarioLevel::Quickstart,
            "Canonical digest",
            "Prove that canonical serialization makes the workflow digest stable.",
            vec![case(
                "success",
                ExpectedOutcome::Succeeded,
                canonical_digest,
            )],
        ),
        simple_scenario(
            "scn-0104-dag-dependencies",
            ScenarioLevel::Quickstart,
            "DAG dependencies",
            "Explain a branching graph and inspect its derived dependencies.",
            vec![case(
                "success",
                ExpectedOutcome::Succeeded,
                dag_dependencies,
            )],
        ),
    ]
}

fn hello() -> Future {
    async move {
        let mut workflow = Workflow::create("hello");
        workflow.event("test.started", json!({"type": "object"}));
        let start = workflow
            .node_named("start", "mapping")
            .input([("message", ValueExpr::Literal(json!("hello Flektor")))]);
        workflow.entry([start]);
        let workflow = workflow.build().map_err(|report| {
            ScenarioError::with_context("invalid workflow", format_args!("{report:?}"))
        })?;
        let session = TestSession::builder()
            .build()
            .await
            .map_err(|_error| ScenarioError("testing session failed to build".into()))?;
        let registration = session
            .register(workflow.clone())
            .await
            .map_err(|_error| ScenarioError("workflow registration failed".into()))?;
        let execution = session
            .start(&registration, Default::default())
            .await
            .map_err(|_error| ScenarioError("workflow execution failed to start".into()))?;
        session
            .run_until_idle()
            .await
            .map_err(|_error| ScenarioError("testing session failed to drain".into()))?;
        let result = execution
            .result()
            .await
            .map_err(|_error| ScenarioError("workflow result is unavailable".into()))?;
        if result.status.as_str() != "succeeded" {
            return Err(ScenarioError(format!(
                "unexpected trace status: {}",
                result.status
            )));
        }
        let output = result
            .node("start")
            .and_then(|node| node.outputs.clone())
            .map(serde_json::Value::Object);
        Ok(success(json!({
            "status": result.status.as_str(),
            "output": result.output,
            "node": output,
            "digest": workflow.digest(),
        })))
    }
    .boxed()
}

fn parse_documents() -> Future {
    async move {
        let json_document = WorkflowDocument::from_json_str(
            r#"{"api_version":"1.0.0","workflow":{"id":"parse","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"value":"hello"}}]}"#,
        )
            .map_err(|error| ScenarioError::with_context("JSON", error))?;
        let yaml = r#"
            api_version: 1.0.0
            workflow:
              id: parse
              entry:
                - start
            nodes:
              - id: start
                operation: mapping
                input:
                  value: hello
            "#;
        let yaml_document = WorkflowDocument::from_yaml_str(yaml)
            .map_err(|error| ScenarioError::with_context("YAML", error))?;
        if json_document.workflow.id != yaml_document.workflow.id
            || json_document.nodes.len() != yaml_document.nodes.len()
        {
            return Err(ScenarioError("JSON/YAML normalization differs".into()));
        }
        Ok(success(json!({
            "json_nodes": json_document.nodes.len(),
            "yaml_nodes": yaml_document.nodes.len(),
            "workflow": json_document.workflow.id,
        })))
    }
    .boxed()
}

fn canonical_digest() -> Future {
    async move {
        let first = Workflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"digest","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"b":2,"a":1}}]}"#,
        )
        .map_err(|report| ScenarioError::with_context("first document", format_args!("{report:?}")))?;
        let second = Workflow::parse(
            br#"{"nodes":[{"input":{"a":1,"b":2},"operation":"mapping","id":"start"}],"workflow":{"entry":["start"],"id":"digest"},"apiVersion":"1.0.0"}"#,
        )
        .map_err(|report| ScenarioError::with_context("second document", format_args!("{report:?}")))?;
        if first.canonical_bytes() != second.canonical_bytes() || first.digest() != second.digest() {
            return Err(ScenarioError("canonical bytes are not stable".into()));
        }
        Ok(success(json!({
            "digest": first.digest(),
            "bytes": first.canonical_bytes().len(),
        })))
    }
    .boxed()
}

fn dag_dependencies() -> Future {
    async move {
        let mut workflow = Workflow::create("dag");
        let start = workflow
            .node_named("start", "mapping")
            .input([("value", ValueExpr::Literal(json!(1)))]);
        let left = workflow
            .node_named("left", "mapping")
            .input([("branch", ValueExpr::Literal(json!("left")))]);
        let right = workflow
            .node_named("right", "mapping")
            .input([("branch", ValueExpr::Literal(json!("right")))]);
        workflow.edge(start.succeeded(), left);
        workflow.edge(start.succeeded(), right);
        workflow.entry([start]);
        let document = workflow.build().map_err(|report| {
            ScenarioError::with_context("invalid DAG", format_args!("{report:?}"))
        })?;
        let explanation = explain(document.workflow(), None);
        let left_node = explanation.nodes.iter().find(|node| node.id == "left");
        let right_node = explanation.nodes.iter().find(|node| node.id == "right");
        if !explanation.valid
            || !left_node.is_some_and(|node| node.depends_on == ["start"])
            || !right_node.is_some_and(|node| node.depends_on == ["start"])
        {
            return Err(ScenarioError("DAG explanation mismatch".into()));
        }
        Ok(success(json!({
            "valid": explanation.valid,
            "nodes": explanation.nodes.len(),
            "entry": explanation.entry,
        })))
    }
    .boxed()
}
