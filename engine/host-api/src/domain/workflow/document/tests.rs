use crate::domain::utils::Version;
use serde_json::json;

use crate::domain::node::ReadinessFormula;
use crate::domain::workflow::{WorkflowDocument, desugar};

#[test]
fn test_document_minimal() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test-workflow", "entry": ["step1"] },
        "nodes": [
            {
                "id": "step1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;

    // Act
    let doc = WorkflowDocument::from_json_str(json).unwrap();

    // Assert
    assert_eq!(doc.api_version, Version::new(1, 0, 0));
    assert_eq!(doc.workflow.id, "test-workflow");
    assert_eq!(doc.nodes.len(), 1);
}

#[test]
fn test_document_full() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": {
            "id": "payment-saga",
            "name": "Payment Processing",
            "completion_policy": "all_completed",
            "response_node": "format_response",
            "entry": ["validate"]
        },
        "nodes": [
            {
                "id": "validate",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {
                    "url": "https://api.example.com/validate"
                },
                "policies": {
                    "timeout": 5000
                }
            },
            {
                "id": "charge",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {
                    "url": "https://api.example.com/charge"
                }
            },
            {
                "id": "format_response",
                "operation": "mapping",
                "input": {}
            }
        ],
        "edges": [
            {"from": "validate", "to": "charge"},
            {"from": "charge", "to": "format_response"}
        ]
    }"#;

    // Act
    let doc = WorkflowDocument::from_json_str(json).unwrap();

    // Assert
    assert_eq!(doc.nodes.len(), 3);
    assert_eq!(
        doc.workflow.response_node,
        Some("format_response".to_string())
    );
}

#[test]
fn test_round_trip() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test-wf", "entry": ["act1"] },
        "nodes": [
            {
                "id": "act1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;
    let doc = WorkflowDocument::from_json_str(json).unwrap();
    let serialized = serde_json::to_string(&doc).unwrap();

    // Act
    let doc2 = WorkflowDocument::from_json_str(&serialized).unwrap();

    // Assert
    assert_eq!(doc, doc2);
}

#[test]
fn edges_round_trip_without_persisting_the_derived_trigger_view() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "edge-wf", "entry": ["request"] },
        "nodes": [
            { "id": "request", "operation": "mapping", "input": {} },
            { "id": "finish", "operation": "mapping", "input": {} }
        ],
        "edges": [{
            "from": "request",
            "to": { "node": "finish", "when": {
                "$eq": ["@node.request.output.statusCode", 200]
            }}
        }]
    }"#;

    // Act
    let document = WorkflowDocument::from_json_str(json).expect("edges document");
    let serialized = serde_json::to_value(&document).expect("serialized document");
    let round_tripped = WorkflowDocument::from_json_str(&serialized.to_string())
        .expect("round-tripped edges document");

    // Assert
    assert_eq!(
        serde_json::to_value(&document).expect("canonical document"),
        serde_json::to_value(&round_tripped).expect("round-tripped canonical document")
    );
    assert!(serialized["nodes"][1].get("triggers").is_none());
    assert_eq!(serialized["edges"][0]["to"]["when"]["$eq"][1], json!(200));
    let readiness = desugar(&document.edges);
    let trigger = serde_json::to_value(readiness.get("finish").expect("derived readiness"))
        .expect("serialized readiness");
    assert_eq!(
        trigger["match"]["$eq"][0],
        json!("@node.request.output.statusCode")
    );
}

#[test]
fn legacy_node_triggers_are_rejected_before_normal_node_parsing() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "legacy", "entry": ["start"] },
        "nodes": [{
            "id": "start",
            "operation": "mapping",
            "input": {},
            "triggers": { "event": { "name": "node.other.succeeded" } }
        }]
    }"#;

    // Act
    let error = WorkflowDocument::from_json_str(json).expect_err("legacy trigger rejected");

    // Assert
    assert!(error.to_string().contains("triggers_removed"), "{error}");
    assert!(error.to_string().contains("nodes[0].triggers"), "{error}");
}

#[test]
fn edges_and_respond_are_canonicalized() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "authoring", "entry": ["prepare"] },
        "nodes": [
            { "id": "prepare", "operation": "mapping", "input": {} },
            {
                "id": "echo",
                "operation": "mapping",
                "input": {}
            },
            {
                "id": "finish",
                "operation": "end",
                "respond": true,
                "input": {}
            }
        ],
        "edges": [
            {"from": "prepare", "to": "echo"},
            {"from": "echo", "to": "finish"}
        ]
    }"#;
    let mut doc = WorkflowDocument::from_json_str(json).unwrap();

    // Act
    doc.canonicalize_authoring().unwrap();

    // Assert
    assert_eq!(doc.workflow.entry, vec!["prepare".to_string()]);
    let mut readiness = desugar(&doc.edges);
    let triggers = readiness.remove("echo").expect("echo readiness");
    assert!(matches!(
        &triggers,
        ReadinessFormula::Event { id, event, .. }
            if !id.is_empty() && event == "node.prepare.succeeded"
    ));
    assert_eq!(doc.workflow.response_node.as_deref(), Some("finish"));
    let serialized = serde_json::to_value(&doc).unwrap();
    assert_eq!(serialized["nodes"][0]["operation"], json!("mapping"));
    assert!(serialized["nodes"][1].get("triggers").is_none());
    assert!(serialized["nodes"][2].get("triggers").is_none());
    assert_eq!(serialized["edges"][0]["from"], "prepare");
    assert_eq!(serialized["edges"][1]["to"], "finish");
    assert_eq!(serialized["nodes"][2]["respond"], json!(true));
}

#[test]
fn respond_conflicts_with_a_different_response_node() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "authoring", "response_node": "other", "entry": ["finish"] },
        "nodes": [
            { "id": "finish", "operation": "end", "respond": true, "input": {} }
        ]
    }"#;

    // Act
    let error = WorkflowDocument::from_json_str(json).unwrap_err();

    // Assert
    assert!(error.to_string().contains("response_node"), "{error}");
}

#[test]
fn multiple_respond_flags_are_rejected() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "authoring", "entry": ["a"] },
        "nodes": [
            { "id": "a", "operation": "end", "respond": true, "input": {} },
            { "id": "b", "operation": "end", "respond": true, "input": {} }
        ]
    }"#;

    // Act
    let result = WorkflowDocument::from_json_str(json);

    // Assert
    assert!(result.is_err());
}

#[test]
fn unknown_fields_are_rejected() {
    // Arrange
    let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test", "entry": ["step1"] },
        "nodes": [],
        "unknownField": "value"
    }"#;

    // Act
    let result = WorkflowDocument::from_json_str(json);

    // Assert
    assert!(result.is_err());
}
