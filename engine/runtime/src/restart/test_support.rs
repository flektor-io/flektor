#![cfg(test)]

use crate::domain::state::NORMALIZED_SCHEMA_VERSION;
use crate::domain::utils::EVENT_SCHEMA_VERSION;

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use serde_json::Value;

use crate::contracts::ports::ExecutionEvent;
use crate::domain::context::{DefinitionHash, ExecutionRef};
use crate::domain::state::{ExecutionView, NodeState};
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::{NodeStatus, WorkflowStatus};

pub fn execution() -> ExecutionRef {
    ExecutionRef::new("orders", "run-0").expect("valid execution reference")
}

pub fn view_with(status: WorkflowStatus, nodes: BTreeMap<String, NodeState>) -> ExecutionView {
    ExecutionView {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        engine_semantics: ENGINE_SEMANTICS_VERSION,
        pinned_protocol: None,
        program: None,
        random_seed: Some(7),
        generation: 0,
        execution: execution(),
        target: Default::default(),
        definition: Arc::new(WorkflowDocument::default()),
        definition_hash: DefinitionHash::new("hash").expect("definition hash"),
        event: Default::default(),
        context: Default::default(),
        config: Default::default(),
        runtime_config_revision: None,
        runtime_config_fingerprint: None,
        feature_decision_catalog_digest: Default::default(),
        feature_decision_snapshot: Default::default(),
        workflow_circuit_admission: None,
        extensions_state: Default::default(),
        workflow_extension_state: Default::default(),
        workflow_extension_journal_changes: Default::default(),
        extension_versions: Default::default(),
        variables: Default::default(),
        state: Default::default(),
        kv_state: Default::default(),
        status,
        revision: 1,
        pending_invocations: Default::default(),
        metadata: Default::default(),
        started_at: Some(Utc::now()),
        finished_at: None,
        termination_error: None,
        retention: None,
        timeline: Default::default(),
        timeline_boundary: None,
        incidents: Vec::new(),
        nodes: nodes.into(),
        hook_results: Vec::new(),
        control: Default::default(),
        pins: Default::default(),
    }
}

pub fn view() -> ExecutionView {
    view_with(WorkflowStatus::Succeeded, BTreeMap::new())
}

pub fn node(name: &str, status: NodeStatus, output: Value) -> (String, NodeState) {
    (
        name.into(),
        NodeState {
            name: name.into(),
            status,
            output: match output {
                Value::Object(output) => output.into(),
                _ => Default::default(),
            },
            ..Default::default()
        },
    )
}

pub fn event(after: ExecutionView, sequence: u64) -> ExecutionEvent {
    ExecutionEvent {
        event_schema_version: EVENT_SCHEMA_VERSION,
        sequence,
        transition_id: format!("transition-{sequence}"),
        execution: after.execution.clone(),
        generation: after.generation,
        revision: after.revision,
        kind: "node_finished".into(),
        at: Utc::now(),
        before: None,
        after: Arc::new(after),
        cause: None,
        error: None,
        migration: None,
    }
}
