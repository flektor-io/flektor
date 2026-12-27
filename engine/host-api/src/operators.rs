use crate::domain::utils::JsonMap;
use crate::domain::workflow::NodeStatus;
use serde_json::{Value, json};

pub fn task_rules(terminal: bool) -> JsonMap {
    let role = if terminal { "terminal" } else { "task" };
    let mut outputs = JsonMap::new();
    outputs.insert(NodeStatus::Succeeded.as_str().into(), json!({"max": 50}));
    if !terminal {
        outputs.insert(NodeStatus::Failed.as_str().into(), json!({"max": 50}));
    }
    let mut handles = JsonMap::new();
    handles.insert(NodeStatus::Succeeded.as_str().into(), json!({"max": 50}));
    if !terminal {
        handles.insert(NodeStatus::Failed.as_str().into(), json!({"max": 50}));
    }
    let mut rules = JsonMap::new();
    rules.insert("role".into(), Value::String(role.into()));
    rules.insert("inputs".into(), json!({"min": 1, "max": 50}));
    rules.insert("outputs".into(), Value::Object(outputs));
    rules.insert("allowedSources".into(), json!(["*"]));
    rules.insert("allowedTargets".into(), json!(["*"]));
    rules.insert("allowedEdgeKinds".into(), json!(["trigger"]));
    rules.insert("canBeStart".into(), Value::Bool(false));
    rules.insert("canBeTerminal".into(), Value::Bool(terminal));
    rules.insert("handles".into(), Value::Object(handles));
    rules
}
