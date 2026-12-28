use serde::de::Error as DeError;
use serde::ser::Error as SerError;
use serde::{Serialize, Serializer, ser::SerializeMap};
use serde_json::Error as SerdeJsonError;
#[cfg(feature = "yaml")]
use serde_norway::Error as SerdeNorwayError;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;

use crate::domain::error::CoreError;
use crate::domain::node::{LifecycleHooks, NodeDefinition, NodeTemplate, Operation};
use crate::domain::utils::{MAX_DOCUMENT_BYTES, MAX_EDGES, MAX_NODES, Version};
use crate::domain::workflow::{
    ConstEntry, DEFAULT_MAX_DEFER_FAN_OUT, DeferSpec, Edge, EventCatalogSnapshot,
    MAX_MESSAGE_HANDLERS, MessageHandlerDefinition, MessageHandlerKind, ToolPin, Workflow,
    WorkflowFunction,
};

#[derive(Debug, Clone, PartialEq)]
pub struct WorkflowDocument {
    pub api_version: Version,
    pub workflow: Workflow,
    pub event_catalog: Option<EventCatalogSnapshot>,
    pub tools: BTreeMap<String, ToolPin>,
    pub functions: Vec<WorkflowFunction>,
    pub consts: Vec<ConstEntry>,
    pub defers: Vec<DeferSpec>,
    pub handlers: Vec<MessageHandlerDefinition>,
    pub hooks: LifecycleHooks,
    pub node_templates: BTreeMap<String, NodeTemplate>,
    pub nodes: Vec<NodeDefinition>,
    pub edges: Vec<Edge>,
    pub edges_exhaustive: Option<bool>,
}

impl Default for WorkflowDocument {
    fn default() -> Self {
        Self {
            api_version: Version::new(1, 0, 0),
            workflow: Workflow::default(),
            event_catalog: None,
            tools: BTreeMap::new(),
            functions: Vec::new(),
            consts: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks::default(),
            node_templates: Default::default(),
            nodes: Vec::new(),
            edges: Vec::new(),
            edges_exhaustive: None,
        }
    }
}

impl WorkflowDocument {
    /// Returns every node and every step that runs inside a node, with its location.
    ///
    /// A step of a loop, batch, or `try` body needs the same operators, ports, and permissions as
    /// a node of the graph.
    pub fn located_nodes(&self) -> Vec<(String, Cow<'_, NodeDefinition>)> {
        let mut nodes = Vec::with_capacity(self.nodes.len());
        for (index, node) in self.nodes.iter().enumerate() {
            let location = format!("nodes[{index}]");
            let steps = node
                .body_nodes()
                .into_iter()
                .map(|(path, step)| (format!("{location}.{path}"), Cow::Owned(step)))
                .collect::<Vec<_>>();
            nodes.push((location, Cow::Borrowed(node)));
            nodes.extend(steps);
        }
        nodes
    }

    pub fn new(api_version: Version, workflow: Workflow, nodes: Vec<NodeDefinition>) -> Self {
        Self {
            api_version,
            workflow,
            event_catalog: None,
            tools: BTreeMap::new(),
            functions: Vec::new(),
            consts: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks::default(),
            node_templates: Default::default(),
            nodes,
            edges: Vec::new(),
            edges_exhaustive: None,
        }
    }

    pub fn canonicalize_authoring(&mut self) -> Result<(), String> {
        WorkflowDocument::canonicalize_document(self)
    }

    pub fn from_json_str(input: &str) -> Result<Self, serde_json::Error> {
        Self::guard_input_size(input).map_err(<SerdeJsonError as DeError>::custom)?;
        let document: Self = serde_json::from_str(input)?;
        document
            .guard_shape()
            .map_err(<SerdeJsonError as DeError>::custom)
            .map(|()| document)
    }

    #[cfg(feature = "yaml")]
    pub fn from_yaml_str(input: &str) -> Result<Self, serde_norway::Error> {
        Self::guard_input_size(input).map_err(<SerdeNorwayError as DeError>::custom)?;
        let document: Self = serde_norway::from_str(input)?;
        document
            .guard_shape()
            .map_err(<SerdeNorwayError as DeError>::custom)
            .map(|()| document)
    }

    fn guard_input_size(input: &str) -> Result<(), String> {
        if input.len() > MAX_DOCUMENT_BYTES {
            return Err(format!(
                "workflow document is {} bytes, over the {MAX_DOCUMENT_BYTES} byte limit",
                "<redacted>"
            ));
        }
        Ok(())
    }

    pub(crate) fn guard_canonical_shape(&self) -> Result<(), String> {
        self.guard_shape()
    }

    fn guard_shape(&self) -> Result<(), String> {
        for (name, pin) in &self.tools {
            if name != &pin.name {
                return Err(format!(
                    "tool declaration key \"{name}\" does not match pinned name \"{}\"",
                    pin.name
                ));
            }
        }
        if self.functions.len() > 256 {
            return Err("workflow declares more than 256 expression functions".to_string());
        }
        let mut function_names = CollectionsBTreeSet::new();
        for function in &self.functions {
            function.validate().map_err(str::to_string)?;
            if !function_names.insert(function.name.as_str()) {
                return Err(format!(
                    "expression function name \"{}\" is duplicated",
                    function.name
                ));
            }
        }
        if self.nodes.len() > MAX_NODES {
            return Err(format!(
                "workflow declares {} nodes, over the {MAX_NODES} limit",
                self.nodes.len()
            ));
        }
        let edges: usize = self
            .edges
            .iter()
            .map(|edge| edge.from.leaf_count() * edge.to.leaf_count())
            .sum();
        if edges > MAX_EDGES {
            return Err(format!(
                "workflow declares {edges} trigger edges, over the {MAX_EDGES} limit"
            ));
        }
        self.validate_defers().map_err(|error| error.to_string())?;
        self.validate_handlers()
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    fn validate_handlers(&self) -> Result<(), CoreError> {
        if self.handlers.len() > MAX_MESSAGE_HANDLERS {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "workflow declares more than {MAX_MESSAGE_HANDLERS} message handlers"
                ),
            });
        }
        let mut names = CollectionsBTreeSet::new();
        for handler in &self.handlers {
            handler.validate()?;
            if !names.insert(handler.name()) {
                return Err(CoreError::InvalidCommand {
                    reason: format!("message handler name \"{}\" is duplicated", handler.name()),
                });
            }
            if let MessageHandlerDefinition::Signal { name, node, .. } = handler
                && self
                    .node(node)
                    .is_none_or(|definition| definition.operation != Operation::WaitEvent)
            {
                return Err(CoreError::InvalidCommand {
                    reason: format!(
                        "signal handler \"{name}\" must reference a declared WAIT_EVENT node, got \"{node}\""
                    ),
                });
            }
        }
        Ok(())
    }

    pub fn validate_defers(&self) -> Result<(), CoreError> {
        let max_fan_out = self
            .workflow
            .max_fan_out
            .unwrap_or(DEFAULT_MAX_DEFER_FAN_OUT);
        if max_fan_out == 0 || max_fan_out > DEFAULT_MAX_DEFER_FAN_OUT {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "workflow maxFanOut must be between 1 and {}",
                    DEFAULT_MAX_DEFER_FAN_OUT
                ),
            });
        }
        if self.defers.len() > max_fan_out as usize {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "workflow declares {} defers, over the maxFanOut limit {max_fan_out}",
                    self.defers.len()
                ),
            });
        }
        let mut ids = CollectionsBTreeSet::new();
        for defer in &self.defers {
            defer.validate()?;
            if !ids.insert(&defer.id) {
                return Err(CoreError::InvalidCommand {
                    reason: format!("defer id \"{}\" is duplicated", defer.id),
                });
            }
        }
        Ok(())
    }

    pub fn node(&self, id: &str) -> Option<&NodeDefinition> {
        self.nodes.iter().find(|node| node.id == id)
    }

    pub fn handler(
        &self,
        name: &str,
        kind: MessageHandlerKind,
    ) -> Option<&MessageHandlerDefinition> {
        self.handlers
            .iter()
            .find(|handler| handler.name() == name && handler.kind() == kind)
    }
}

impl Serialize for WorkflowDocument {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("api_version", &self.api_version)?;
        map.serialize_entry("workflow", &self.workflow)?;
        if let Some(event_catalog) = &self.event_catalog {
            map.serialize_entry("event_catalog", event_catalog)?;
        }
        if !self.tools.is_empty() {
            map.serialize_entry("tools", &self.tools)?;
        }
        if !self.functions.is_empty() {
            map.serialize_entry("functions", &self.functions)?;
        }
        if !self.consts.is_empty() {
            map.serialize_entry("consts", &self.consts)?;
        }
        if !self.defers.is_empty() {
            map.serialize_entry("defers", &self.defers)?;
        }
        if !self.handlers.is_empty() {
            map.serialize_entry("handlers", &self.handlers)?;
        }
        if !self.hooks.is_empty() {
            map.serialize_entry("hooks", &self.hooks)?;
        }
        if !self.node_templates.is_empty() {
            map.serialize_entry("node_templates", &self.node_templates)?;
        }
        let nodes = self
            .nodes
            .iter()
            .map(|node| serde_json::to_value(node).map_err(SerError::custom))
            .collect::<Result<Vec<_>, _>>()?;
        map.serialize_entry("nodes", &nodes)?;
        if !self.edges.is_empty() {
            map.serialize_entry("edges", &self.edges)?;
        }
        if let Some(edges_exhaustive) = self.edges_exhaustive {
            map.serialize_entry("edges_exhaustive", &edges_exhaustive)?;
        }
        map.end()
    }
}

#[cfg(any(test, feature = "testing"))]
impl WorkflowDocument {
    #[doc(hidden)]
    pub fn from_test_value(value: &serde_json::Value) -> Self {
        let Some(mut root) = value.as_object().cloned() else {
            panic!("test document must be a JSON object");
        };
        root.entry("api_version")
            .or_insert(serde_json::json!("1.0.0"));
        let mut workflow = root
            .remove("workflow")
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        let event_catalog = root.remove("event_catalog");
        for field in [
            "event_schema",
            "event_mapping",
            "response_node",
            "input_schema",
            "sensitive_data",
            "output_mode",
            "metrics_policy",
            "completion_policy",
            "invocation_triggers",
            "max_fan_out",
        ] {
            if let Some(value) = root.remove(field) {
                workflow.insert(field.to_string(), value);
            }
        }
        workflow.entry("id").or_insert(serde_json::json!("test"));
        root.insert("workflow".into(), serde_json::Value::Object(workflow));
        if let Some(event_catalog) = event_catalog {
            root.insert("event_catalog".into(), event_catalog);
        }
        root.entry("nodes").or_insert(serde_json::json!([]));
        let document: WorkflowDocument = serde_json::from_value(serde_json::Value::Object(root))
            .unwrap_or_else(|error| {
                panic!("current test document must remain valid: {error}");
            });
        document
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::InvocationTarget;
    use std::collections::BTreeSet as CollectionsBTreeSet;

    use crate::domain::workflow::{
        DeferRunOn, DeferSpec, Edge, Endpoint, MessageHandlerDefinition, ValueExpression,
    };
    use crate::domain::workflow::{
        MAX_DOCUMENT_BYTES, MAX_EDGES, MAX_NODES, NodeDefinition, WorkflowDocument,
    };

    #[test]
    fn a_test_document_lifts_workflow_fields_from_its_root() {
        // Arrange
        let value = serde_json::json!({
            "response_node": "finish",
            "output_mode": "buffered",
            "nodes": [{"id": "finish", "operation": "mapping"}]
        });

        // Act
        let document = WorkflowDocument::from_test_value(&value);

        // Assert
        assert_eq!(document.workflow.response_node.as_deref(), Some("finish"));
    }

    #[test]
    fn a_workflow_with_too_many_trigger_edges_is_rejected() {
        // Arrange
        let leaves = (0..=MAX_EDGES)
            .map(|index| Endpoint::reference(format!("n{index}")))
            .collect::<Vec<_>>();
        let mut document = WorkflowDocument::default();
        document.edges.push(Edge {
            from: Endpoint::node("source"),
            to: Endpoint::any(leaves),
            on: None,
            when: None,
            error: None,
        });

        // Act
        let result = document.guard_shape();

        // Assert
        assert!(result.is_err_and(|error| error.contains("trigger edges")));
    }

    #[test]
    fn a_workflow_at_the_node_limit_is_accepted() {
        // Arrange
        let document = WorkflowDocument {
            nodes: (0..MAX_NODES)
                .map(|index| NodeDefinition {
                    id: format!("node-{index}"),
                    ..NodeDefinition::default()
                })
                .collect(),
            ..WorkflowDocument::default()
        };

        // Act
        let result = document.guard_shape();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_tool_declaration_key_must_match_its_pin_name() {
        let mut document = WorkflowDocument::default();
        document.tools.insert(
            "jq-alias".into(),
            "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                .parse()
                .expect("pin"),
        );

        let result = document.guard_shape();

        assert!(result.is_err_and(|error| error.contains("does not match pinned name")));
    }

    #[test]
    fn a_workflow_at_the_trigger_edge_limit_is_accepted() {
        // Arrange
        let leaves = (0..MAX_EDGES)
            .map(|index| Endpoint::reference(format!("n{index}")))
            .collect::<Vec<_>>();
        let mut document = WorkflowDocument::default();
        document.edges.push(Edge {
            from: Endpoint::node("source"),
            to: Endpoint::any(leaves),
            on: None,
            when: None,
            error: None,
        });

        // Act
        let result = document.guard_shape();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    #[cfg(feature = "yaml")]
    fn a_document_is_parsed_from_yaml() {
        // Arrange
        let yaml = "api_version: 1.0.0\nworkflow:\n  id: orders\nnodes: []\n";

        // Act
        let document = WorkflowDocument::from_yaml_str(yaml).expect("parses");

        // Assert
        assert_eq!(document.workflow.id, "orders");
        assert!(document.nodes.is_empty());
    }

    #[test]
    fn a_document_over_the_byte_limit_is_rejected_in_both_formats() {
        // Arrange
        let padding = "x".repeat(MAX_DOCUMENT_BYTES);
        let json = format!("{{\"api_version\":\"1.0.0\",\"note\":\"{padding}\"}}");
        // Act
        let json_result = WorkflowDocument::from_json_str(&json);

        // Assert
        assert!(json_result.is_err());
    }

    #[test]
    #[cfg(feature = "yaml")]
    fn a_yaml_document_over_the_byte_limit_is_rejected() {
        // Arrange
        let padding = "x".repeat(MAX_DOCUMENT_BYTES);
        let yaml = format!("api_version: 1.0.0\nnote: \"{padding}\"\n");

        // Act
        let yaml_result = WorkflowDocument::from_yaml_str(&yaml);

        // Assert
        assert!(yaml_result.is_err());
    }

    #[test]
    #[cfg(feature = "yaml")]
    fn a_malformed_yaml_document_is_rejected() {
        // Arrange
        let yaml = "api_version: 1.0.0\nnodes: [\n";

        // Act
        let result = WorkflowDocument::from_yaml_str(yaml);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn defer_declarations_are_checked_as_part_of_document_shape() {
        let mut document = WorkflowDocument::default();
        document.defers.push(DeferSpec {
            id: "notify".into(),
            target: InvocationTarget::default(),
            run_on: CollectionsBTreeSet::new(),
            input: ValueExpression::Literal(serde_json::json!({})),
            idempotency: ValueExpression::Literal(serde_json::json!("notify")),
            max_depth: 1,
        });

        let result = document.guard_shape();

        assert_eq!(result, Err("invalid durable command: <redacted>".into()));
    }

    #[test]
    fn defer_declarations_are_bounded_by_workflow_fan_out() {
        let mut document = WorkflowDocument::default();
        document.workflow.max_fan_out = Some(1);
        document.defers = (0..2)
            .map(|index| DeferSpec {
                id: format!("defer-{index}"),
                target: InvocationTarget::default(),
                run_on: CollectionsBTreeSet::from([DeferRunOn::Success]),
                input: ValueExpression::Literal(serde_json::json!({})),
                idempotency: ValueExpression::Literal(serde_json::json!("notify")),
                max_depth: 1,
            })
            .collect();

        let result = document.guard_shape();

        assert_eq!(result, Err("invalid durable command: <redacted>".into()));
    }

    #[test]
    fn message_handlers_round_trip_as_part_of_the_workflow_document() {
        // Arrange
        let source = serde_json::json!({
            "api_version": "1.0.0",
            "workflow": {"id": "orders", "entry": ["wait"]},
            "nodes": [{"id": "wait", "operation": "wait_event"}],
            "handlers": [
                {"kind": "signal", "name": "refresh", "node": "wait", "payload": {"expression": "path", "value": "$.payload"}},
                {"kind": "query", "name": "status", "result": {"expression": "path", "value": "$.snapshot.variables.status"}},
                {"kind": "update", "name": "setStatus", "result": {"expression": "path", "value": "$.payload.status"}, "variables": {"expression": "path", "value": "$.payload"}}
            ]
        });

        // Act
        let document = WorkflowDocument::from_json_str(&source.to_string()).expect("parses");
        let encoded = serde_json::to_string(&document).expect("serializes");
        let decoded = WorkflowDocument::from_json_str(&encoded).expect("round trips");

        // Assert
        assert_eq!(decoded.handlers, document.handlers);
        assert_eq!(decoded.handlers.len(), 3);
    }

    #[test]
    fn signal_handlers_must_reference_a_wait_event_node() {
        // Arrange
        let mut document = WorkflowDocument::default();
        document.handlers.push(MessageHandlerDefinition::Signal {
            name: "refresh".into(),
            node: "missing".into(),
            payload: ValueExpression::Path("$.payload".into()),
        });

        // Act
        let result = document.guard_shape();

        // Assert
        assert_eq!(result, Err("invalid durable command: <redacted>".into()));
    }

    #[test]
    fn message_handler_names_must_be_unique() {
        // Arrange
        let document = WorkflowDocument {
            handlers: vec![
                MessageHandlerDefinition::Query {
                    name: "status".into(),
                    result: ValueExpression::Path("$.snapshot.event".into()),
                },
                MessageHandlerDefinition::Update {
                    name: "status".into(),
                    result: ValueExpression::Path("$.payload".into()),
                    event: None,
                    context: None,
                    variables: None,
                    metadata: None,
                },
            ],
            ..WorkflowDocument::default()
        };

        // Act
        let result = document.guard_shape();

        // Assert
        assert_eq!(result, Err("invalid durable command: <redacted>".into()));
    }
}
