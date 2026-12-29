#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_sdk::Workflow;
use flektor_sdk::testing::{TestExecutionResult, TestSession};
use serde_json::{Map, Value, json};
use std::time::Duration;
use tokio::time::timeout;

struct Loop;

impl Loop {
    /// Runs a control node followed by an end node that returns the control output.
    async fn run(operation: &str, input: Value, event: Value) -> TestExecutionResult {
        let document = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "inline-body", "entry": ["seed"]},
            "nodes": [
                {"id": "seed", "operation": "core.mapping", "input": {"suffix": "!"}},
                {"id": "control", "operation": operation, "input": input},
                {"id": "done", "operation": "core.end", "input": {"out": "@node.control.output"}}
            ],
            "edges": [{"from": "seed", "to": "control"}, {"from": "control", "to": "done"}]
        });
        Self::run_document(&document, event).await
    }

    async fn run_document(document: &Value, event: Value) -> TestExecutionResult {
        let session = TestSession::builder().build().await.expect("test session");
        let workflow = Workflow::from_yaml(&document.to_string()).expect("workflow");
        let registration = session.register(workflow).await.expect("registration");
        let event: Map<String, Value> = event.as_object().cloned().expect("event object");
        let execution = session.start(&registration, event).await.expect("start");
        session.run_until_idle().await.expect("idle");
        while session.clock().pending_timers() > 0 {
            session
                .clock()
                .advance_to_next_timer()
                .await
                .expect("advance the test clock");
        }
        execution.result().await.expect("result")
    }
}

#[tokio::test]
async fn a_for_each_body_reads_the_item_and_the_outer_scope() {
    // Arrange
    let input = json!({
        "items": [{"name": "ada"}, {"name": "@event.greeting"}],
        "as": "person",
        "maxConcurrency": 2,
        "body": [{"id": "greet", "operation": "core.mapping", "input": {
            "text": {"$concat": ["@event.greeting", " ", "@item.name", "@node.seed.output.suffix"]},
            "whole": "@item"
        }}]
    });

    // Act
    let result = Loop::run("core.for_each", input, json!({"greeting": "hi"})).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["results"][0]["text"], "hi ada!");
    assert_eq!(output["out"]["results"][0]["whole"], json!({"name": "ada"}));
    assert_eq!(output["out"]["results"][1]["text"], "hi hi!");
}

#[tokio::test]
async fn item_data_is_never_evaluated_as_an_expression() {
    // Arrange
    let input = json!({
        "items": "@event.items",
        "as": "item",
        "maxConcurrency": 1,
        "body": [{"id": "copy", "operation": "core.mapping", "input": {"value": "@item"}}]
    });
    let event =
        json!({"secretish": "leak", "items": ["@event.secretish", {"$concat": ["a", "b"]}]});

    // Act
    let result = Loop::run("core.for_each", input, event).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["results"][0]["value"], "@event.secretish");
    assert_eq!(
        output["out"]["results"][1]["value"],
        json!({"$concat": ["a", "b"]})
    );
}

#[tokio::test]
async fn a_for_each_body_passes_output_from_one_step_to_the_next() {
    // Arrange
    let input = json!({
        "items": [1, 2, 3],
        "as": "number",
        "maxConcurrency": 3,
        "body": [
            {"id": "double", "operation": "core.mapping", "input": {"value": {"$math": {"formula": "x * 2", "vars": {"x": "@item"}}}}},
            {"id": "plus", "operation": "mapping", "input": {"value": {"$add": ["@node.double.output.value", 1]}}}
        ]
    });

    // Act
    let result = Loop::run("core.for_each", input, json!({})).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(
        output["out"]["results"],
        json!([{"value": 3}, {"value": 5}, {"value": 7}])
    );
}

#[tokio::test]
async fn a_while_condition_and_body_read_the_iteration_index() {
    // Arrange
    let input = json!({
        "condition": {"$lt": ["@item.index", 3]},
        "limit": 5,
        "body": [{"id": "step", "operation": "core.mapping", "input": {"index": "@item.index"}}]
    });

    // Act
    let result = Loop::run("core.while", input, json!({})).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["iterations"], 3);
    assert_eq!(output["out"]["result"]["index"], 2);
}

#[tokio::test]
async fn a_batch_body_reads_the_batch_items() {
    // Arrange
    let input = json!({
        "items": [1, 2, 3],
        "batchSize": 2,
        "maxConcurrency": 1,
        "body": [{"id": "collect", "operation": "core.mapping", "input": {"items": "@item.items"}}]
    });

    // Act
    let result = Loop::run("core.batch", input, json!({})).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["results"][0]["items"], json!([1, 2]));
    assert_eq!(output["out"]["results"][1]["items"], json!([3]));
}

#[tokio::test]
async fn a_try_body_accepts_the_core_prefix() {
    // Arrange
    let input = json!({
        "body": [{"id": "work", "operation": "core.mapping", "input": {"value": 1}}],
        "finally": [{"id": "clean", "operation": "core.mapping", "input": {}}]
    });

    // Act
    let result = Loop::run("core.try", input, json!({})).await;

    // Assert
    assert_eq!(result.status.to_string(), "succeeded");
}

#[tokio::test]
async fn a_try_step_reads_the_steps_before_it_and_the_result_is_the_last_output() {
    // Arrange
    let input = json!({
        "body": [
            {"id": "first", "operation": "core.mapping", "input": {"value": "@event.value"}},
            {"id": "second", "operation": "core.mapping", "input": {
                "value": {"$add": ["@node.first.output.value", 1]}
            }}
        ]
    });

    // Act
    let result = Loop::run("core.try", input, json!({"value": 4})).await;

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["completed"], json!(["first", "second"]));
    assert_eq!(output["out"]["result"], json!({"value": 5}));
}

#[tokio::test]
async fn a_delay_inside_a_try_body_completes_once() {
    // Arrange
    let input = json!({
        "body": [
            {"id": "pause", "operation": "core.delay", "input": {"durationMs": 1}},
            {"id": "after", "operation": "core.mapping", "input": {"value": "done"}}
        ]
    });

    // Act
    let result = timeout(
        Duration::from_secs(20),
        Loop::run("core.try", input, json!({})),
    )
    .await
    .expect("the delay ends");

    // Assert
    let output = result.output.expect("output");
    assert_eq!(output["out"]["completed"], json!(["pause", "after"]));
    assert_eq!(output["out"]["result"], json!({"value": "done"}));
}

#[tokio::test]
async fn compensation_and_finally_steps_read_what_the_body_did() {
    // Arrange
    let input = json!({
        "body": [
            {"id": "charge", "operation": "core.mapping", "input": {"receipt": "r-1"}},
            {"id": "fail", "operation": "core.assert", "input": {
                "condition": {"$eq": ["@node.charge.output.receipt", "other"]},
                "message": "no stock"
            }}
        ],
        "compensate": [{"for": "charge", "with": {
            "id": "refund", "operation": "core.mapping",
            "input": {"receipt": "@node.charge.output.receipt"}
        }}],
        "finally": [{"id": "audit", "operation": "core.mapping", "input": {
            "receipt": "@node.charge.output.receipt"
        }}]
    });

    // Act
    let result = Loop::run("core.try", input, json!({})).await;

    // Assert
    assert_eq!(result.status.to_string(), "failed");
}

#[tokio::test]
async fn a_malformed_body_step_is_rejected_at_registration() {
    // Arrange
    let session = TestSession::builder().build().await.expect("test session");
    let document = json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "malformed-body", "entry": ["control"]},
        "nodes": [{"id": "control", "operation": "core.for_each", "input": {
            "items": [1], "as": "item", "maxConcurrency": 1,
            "body": [{"name": "render", "type": "MAPPING", "input": {}}]
        }}]
    });

    // Act
    let rejected = match Workflow::from_yaml(&document.to_string()) {
        Ok(workflow) => session.register(workflow).await.is_err(),
        Err(_) => true,
    };

    // Assert
    assert!(rejected);
}

#[tokio::test]
async fn the_published_fan_out_pattern_runs() {
    // Arrange
    let catalog: Value =
        serde_json::from_str(include_str!("../resources/operation-catalog.json")).unwrap();
    let pattern = catalog["patterns"]
        .as_array()
        .and_then(|patterns| patterns.iter().find(|entry| entry["pattern"] == "fan-out"))
        .expect("fan-out pattern");

    // Act
    let result = Loop::run_document(&pattern["document"], json!({})).await;

    // Assert
    let output = result.output.expect("output").to_string();
    assert!(output.contains("recipient@example.test"), "{output}");
}

#[tokio::test]
async fn registration_rejects_an_unknown_expression_operator_in_a_node_and_in_a_body() {
    // Arrange
    let session = TestSession::builder().build().await.expect("test session");
    let value = json!({"value": {"$multiply": ["@event.count", 2]}});
    let cases = [
        (
            json!({"id": "a", "operation": "core.mapping", "input": value}),
            "nodes[0].input.value",
        ),
        (
            json!({"id": "a", "operation": "core.for_each", "input": {
                "items": [1], "as": "item", "maxConcurrency": 1,
                "body": [{"id": "step", "operation": "core.mapping", "input": value}]
            }}),
            "nodes[0].input.body[0].input.value",
        ),
    ];

    for (node, location) in cases {
        let document = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "unknown-operator", "entry": ["a"]},
            "nodes": [node]
        });

        // Act
        let rejection = match Workflow::from_yaml(&document.to_string()) {
            Ok(workflow) => session
                .register(workflow)
                .await
                .err()
                .map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };

        // Assert
        let message = rejection.expect("registration must reject the workflow");
        assert!(message.contains(location), "{message}");
        assert!(message.contains("$multiply"), "{message}");
    }
}
