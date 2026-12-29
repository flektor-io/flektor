use serde::Deserialize;
use serde::de::Error as DeError;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::domain::node::{LifecycleHooks, NodeDefinition, NodeTemplate};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    ConstEntry, DeferSpec, Edge, EventCatalogSnapshot, MessageHandlerDefinition, ToolPin, Workflow,
    WorkflowDocument, WorkflowFunction,
};

impl<'de> Deserialize<'de> for WorkflowDocument {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            api_version: Version,
            workflow: Workflow,
            #[serde(default)]
            event_catalog: Option<EventCatalogSnapshot>,
            #[serde(default)]
            tools: BTreeMap<String, ToolPin>,
            #[serde(default)]
            functions: Vec<WorkflowFunction>,
            #[serde(default)]
            consts: Vec<ConstEntry>,
            #[serde(default)]
            defers: Vec<DeferSpec>,
            #[serde(default)]
            handlers: Vec<MessageHandlerDefinition>,
            #[serde(default)]
            hooks: LifecycleHooks,
            #[serde(default)]
            node_templates: BTreeMap<String, NodeTemplate>,
            nodes: Vec<Value>,
            #[serde(default)]
            edges: Vec<Edge>,
            #[serde(default)]
            edges_exhaustive: Option<bool>,
        }
        let wire = Wire::deserialize(deserializer)?;
        for (index, node) in wire.nodes.iter().enumerate() {
            if node
                .as_object()
                .is_some_and(|object| object.contains_key("triggers"))
            {
                return Err(DeError::custom(format!(
                    "triggers_removed: nodes[{index}].triggers"
                )));
            }
        }
        let nodes = serde_json::from_value::<Vec<NodeDefinition>>(Value::Array(wire.nodes))
            .map_err(DeError::custom)?;
        let mut document = WorkflowDocument {
            api_version: wire.api_version,
            workflow: wire.workflow,
            event_catalog: wire.event_catalog,
            tools: wire.tools,
            functions: wire.functions,
            consts: wire.consts,
            defers: wire.defers,
            handlers: wire.handlers,
            hooks: wire.hooks,
            node_templates: wire.node_templates,
            nodes,
            edges: wire.edges,
            edges_exhaustive: wire.edges_exhaustive,
        };
        WorkflowDocument::canonicalize_document(&mut document).map_err(DeError::custom)?;
        Ok(document)
    }
}

#[cfg(test)]
mod tests {}
