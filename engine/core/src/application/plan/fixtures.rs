//! Small workflow fixtures shared by planner unit tests.

#![allow(clippy::unwrap_used, clippy::expect_used)]

pub(crate) use crate::domain::utils::JsonMap;
pub(crate) use crate::domain::workflow::WorkflowDocument;
pub(crate) use serde_json::{Value, json};

pub(crate) use crate::plan::Planner;
pub(crate) use crate::plan::types::ScheduledNode;
pub(crate) use crate::validate::ValidatedDocument;

pub(crate) fn ir(value: &Value) -> WorkflowDocument {
    let mut root = value
        .as_object()
        .cloned()
        .expect("workflow document object");
    root.entry("api_version")
        .or_insert_with(|| Value::String("1.0.0".into()));
    let workflow = root.entry("workflow").or_insert_with(|| json!({}));
    workflow
        .as_object_mut()
        .expect("workflow object")
        .entry("id")
        .or_insert_with(|| Value::String("test".into()));
    if let Some(event_schema) = root.remove("event_schema") {
        root.entry("workflow")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .expect("workflow object")
            .insert("event_schema".into(), event_schema);
    }
    serde_json::from_value(Value::Object(root)).expect("workflow document")
}

pub(crate) fn chain() -> WorkflowDocument {
    ir(&json!({
        "event_schema": {"type": "object"},
        "workflow": {"id": "chain", "entry": ["start"]},
            "nodes": [
            {"id": "start", "operation": "mapping", "input": {"values": {"ok": true}}},
            {"id": "middle", "operation": "mapping", "input": {"values": {}}},
            {"id": "End", "operation": "end", "input": {}}
        ],
        "edges": [
            {"from": "start", "to": "middle"},
            {"from": "middle", "to": "End"}
        ]
    }))
}

pub(crate) fn planner() -> Planner {
    let document = ValidatedDocument::try_from(chain()).expect("document");
    Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner")
}

pub(crate) fn names(scheduled: &[ScheduledNode]) -> Vec<String> {
    scheduled.iter().map(|item| item.spec.id.clone()).collect()
}
