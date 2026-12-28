#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_sdk::Workflow;
use flektor_sdk::testing::{Handler, TestExecution, TestExecutionResult, TestSession};
use serde_json::{Map, Value, json};

struct Scenario {
    session: TestSession,
    first: Handler,
    second: Handler,
    undo: Handler,
    target: Handler,
    cleanup: Handler,
}

impl Scenario {
    async fn open() -> Self {
        let first = Handler::output(json!({"text": "one"}));
        let second = Handler::output(json!({"number": 2}));
        let undo = Handler::output(json!({}));
        let target = Handler::output(json!({"reached": true}));
        let cleanup = Handler::output(json!({}));
        let session = TestSession::builder()
            .handler("APP.TEST:FIRST", first.clone())
            .handler("APP.TEST:SECOND", second.clone())
            .handler("APP.TEST:UNDO", undo.clone())
            .handler("APP.TEST:TARGET", target.clone())
            .handler("APP.TEST:CLEANUP", cleanup.clone())
            .build()
            .await
            .expect("test session");
        Self {
            session,
            first,
            second,
            undo,
            target,
            cleanup,
        }
    }

    /// Condition that compares a text with a number, so that no evaluation can succeed.
    fn broken() -> Value {
        json!({"$gte": ["@node.first.output.text", 1]})
    }

    async fn start(&self, target: Value, extra: &[Value], edges: Value) -> TestExecution {
        let entry = if edges[0]["from"].is_string() {
            json!(["first"])
        } else {
            json!(["first", "second"])
        };
        let mut nodes = vec![
            json!({
                "id": "first", "operation": "APP.TEST:FIRST", "input": {}, "compensateWith": "undo"
            }),
            json!({"id": "undo", "operation": "APP.TEST:UNDO", "input": {}}),
        ];
        if entry[1].is_string() {
            nodes.push(json!({"id": "second", "operation": "APP.TEST:SECOND", "input": {}}));
        }
        nodes.push(target);
        nodes.extend_from_slice(extra);
        let document = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "unevaluable-condition", "entry": entry},
            "nodes": nodes,
            "edges": edges,
            "eventCatalog": {
                "revision": "1",
                "events": {"go": {"name": "go", "schema": {"type": "object"}}}
            }
        });
        let workflow = Workflow::from_yaml(&document.to_string()).expect("workflow");
        let registration = self.session.register(workflow).await.expect("registration");
        let execution = self
            .session
            .start(&registration, Map::new())
            .await
            .expect("start");
        self.session.run_until_idle().await.expect("no job repeats");
        execution
    }

    fn target() -> Value {
        json!({"id": "target", "operation": "APP.TEST:TARGET", "input": {}})
    }

    fn cleanup() -> Value {
        json!({"id": "cleanup", "operation": "APP.TEST:CLEANUP", "input": {}})
    }

    fn assert_undone(&self, result: &TestExecutionResult) {
        let target = result.node("target").expect("target trace");
        assert_eq!(result.status.as_str(), "compensated");
        assert_eq!(target.status.as_str(), "failed");
        assert_eq!(self.first.deliveries().len(), 1);
        assert_eq!(self.target.deliveries().len(), 0);
        assert_eq!(self.undo.deliveries().len(), 1);
    }
}

#[tokio::test]
async fn a_join_condition_waits_for_the_source_that_it_reads() {
    for group in ["all", "any"] {
        let scenario = Scenario::open().await;

        let execution = scenario
            .start(
                Scenario::target(),
                &[],
                json!([{
                    "from": {group: ["first", "second"]}, "to": "target",
                    "when": {"$gte": ["@node.second.output.number", 1]}
                }]),
            )
            .await;
        let result = execution.result().await.expect("result");

        assert_eq!(result.status.as_str(), "succeeded", "{group}");
        assert_eq!(scenario.first.deliveries().len(), 1, "{group}");
        assert_eq!(scenario.second.deliveries().len(), 1, "{group}");
        assert_eq!(scenario.target.deliveries().len(), 1, "{group}");
        scenario.session.close();
    }
}

#[tokio::test]
async fn a_condition_that_cannot_be_evaluated_fails_its_node_and_undoes_the_work() {
    let scenario = Scenario::open().await;

    let execution = scenario
        .start(
            Scenario::target(),
            &[],
            json!([{"from": "first", "to": "target", "when": Scenario::broken()}]),
        )
        .await;
    let result = execution.result().await.expect("result");

    scenario.assert_undone(&result);
    scenario.session.close();
}

#[tokio::test]
async fn a_condition_after_a_wait_fails_its_node_and_undoes_the_work() {
    let scenario = Scenario::open().await;
    let wait = json!({
        "id": "wait", "operation": "core.wait_event",
        "input": {"eventName": "go", "correlationKey": "key", "timeoutMs": 60000}
    });

    let execution = scenario
        .start(
            Scenario::target(),
            &[wait],
            json!([
                {"from": "first", "to": "wait"},
                {"from": "wait", "to": "target", "when": Scenario::broken()}
            ]),
        )
        .await;
    scenario
        .session
        .publish_event(&execution, "go", "key", Map::new())
        .await
        .expect("event");
    let result = execution.result().await.expect("result");

    scenario.assert_undone(&result);
    scenario.session.close();
}

#[tokio::test]
async fn a_failure_route_handles_a_condition_that_cannot_be_evaluated() {
    let scenario = Scenario::open().await;
    let mut target = Scenario::target();
    target["onFailure"] = json!("continue");

    let execution = scenario
        .start(
            target,
            &[Scenario::cleanup()],
            json!([
                {"from": "first", "to": "target", "when": Scenario::broken()},
                {"from": "target", "to": "cleanup", "on": "failed"}
            ]),
        )
        .await;
    let result = execution.result().await.expect("result");

    assert_eq!(
        result.node("target").expect("target").status.as_str(),
        "failed"
    );
    assert_eq!(scenario.first.deliveries().len(), 1);
    assert_eq!(scenario.target.deliveries().len(), 0);
    assert_eq!(scenario.cleanup.deliveries().len(), 1);
    scenario.session.close();
}

#[tokio::test]
async fn a_condition_that_cannot_be_evaluated_starts_no_sibling() {
    let scenario = Scenario::open().await;

    let execution = scenario
        .start(
            Scenario::target(),
            &[Scenario::cleanup()],
            json!([
                {"from": "first", "to": "cleanup"},
                {"from": "first", "to": "target", "when": Scenario::broken()}
            ]),
        )
        .await;
    let result = execution.result().await.expect("result");

    scenario.assert_undone(&result);
    assert_eq!(scenario.cleanup.deliveries().len(), 0);
    scenario.session.close();
}
