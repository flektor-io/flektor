use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeMap;

use crate::domain::node::{NodeDefinition, NodePolicies, Precondition, RetryPolicy};
use crate::domain::utils::Version;
use crate::domain::workflow::{ConstEntry, Edge, EventCatalogSnapshot, Workflow, WorkflowDocument};
use crate::semantic::authoring::{
    AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow, RetryPolicyOverrides,
};
use serde_json::Value;

pub struct AuthoringConverter;

struct EdgeRewriteFailure {
    index: usize,
}

impl EdgeRewriteFailure {
    fn into_diagnostic(self) -> AuthoringDiagnostic {
        AuthoringDiagnostic::new(
            "invalid_let_edge_expansion",
            format!("edges[{}]", self.index),
        )
    }
}

impl AuthoringConverter {
    pub fn convert(
        document: &AuthoringWorkflow,
    ) -> Result<WorkflowDocument, Vec<AuthoringDiagnostic>> {
        let expanded_document = document.expand_fragments()?;
        let document = &expanded_document;
        let workflow = Workflow {
            id: document.workflow.id.clone(),
            name: document
                .workflow
                .name
                .clone()
                .unwrap_or_else(|| document.workflow.id.clone()),
            entry: document.workflow.entry.clone(),
            input_schema: document
                .workflow
                .input_schema
                .as_ref()
                .and_then(Value::as_object)
                .cloned(),
            output_schema: document
                .workflow
                .output_schema
                .as_ref()
                .and_then(Value::as_object)
                .cloned(),
            sensitive_data: document.workflow.sensitive_data.clone().unwrap_or_default(),
            completion_policy: document.workflow.completion_policy.unwrap_or_default(),
            response_node: document.workflow.response_node.clone(),
            output_mode: document.workflow.output_mode.clone(),
            metrics_policy: document.workflow.metrics_policy.clone(),
            policies: document.workflow.policies.clone(),
            trace: document.workflow.trace.clone(),
            runtime_profile: document.workflow.runtime_profile.clone(),
            placement: document.workflow.placement.clone(),
            guardrails: document.workflow.guardrails.clone(),
            null_comparison_mode: document.workflow.null_comparison_mode,
            decision_contract: document.workflow.decision_contract.clone(),
            queue: document.workflow.queue.clone(),
            decision_budget_ms: document.workflow.decision_budget_ms,
            timeout_ms: document.workflow.timeout_ms,
            on_budget_exhausted: document.workflow.on_budget_exhausted.clone(),
            invocation_triggers: document.workflow.invocation_triggers.clone(),
            max_fan_out: document.workflow.max_fan_out,
            ..Workflow::default()
        };
        let lets = resolve_lets(&document.lets);
        let mut converted = WorkflowDocument::new(
            Version::new(1, 0, 0),
            workflow,
            document
                .nodes
                .iter()
                .enumerate()
                .map(|(index, node)| {
                    Self::node_to_engine(
                        node,
                        &format!("nodes[{index}]"),
                        &document.retry_profiles,
                        &lets,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|diagnostic| vec![*diagnostic])?,
        );
        converted.tools = document.tools.clone();
        converted.functions.clone_from(&document.functions);
        converted.workflow.retry_profiles = document
            .retry_profiles
            .iter()
            .map(|(name, policy)| (name.clone(), policy.clone()))
            .collect();
        converted.edges = document
            .edges
            .iter()
            .enumerate()
            .map(|(index, edge)| Self::rewrite_edge(edge, &lets, index))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|failure| vec![failure.into_diagnostic()])?;
        converted.edges_exhaustive = document.edges_exhaustive;
        converted.defers.clone_from(&document.defers);
        converted.handlers.clone_from(&document.handlers);
        converted.event_catalog =
            document
                .event_catalog
                .as_ref()
                .map(|catalog| EventCatalogSnapshot {
                    catalog: catalog.clone(),
                    digest: catalog.digest(),
                });
        converted.consts = document
            .consts
            .as_ref()
            .map(|entries| {
                entries
                    .iter()
                    .map(|entry| ConstEntry(entry.clone().into_iter().collect()))
                    .collect()
            })
            .unwrap_or_default();
        Ok(converted)
    }

    fn rewrite_edge(
        edge: &Edge,
        resolved: &BTreeMap<String, Value>,
        index: usize,
    ) -> Result<Edge, EdgeRewriteFailure> {
        let value = serde_json::to_value(edge).map_err(|_| EdgeRewriteFailure { index })?;
        serde_json::from_value(rewrite_lets(&value, resolved))
            .map_err(|_| EdgeRewriteFailure { index })
    }

    fn node_to_engine(
        node: &AuthoringNode,
        path: &str,
        retry_profiles: &CollectionsBTreeMap<String, RetryPolicy>,
        lets: &CollectionsBTreeMap<String, Value>,
    ) -> Result<NodeDefinition, Box<AuthoringDiagnostic>> {
        let retries = node.retries.clone().or_else(|| {
            node.retry.as_ref().and_then(|selection| {
                retry_profiles.get(&selection.profile).map(|profile| {
                    let mut policy = profile.clone();
                    if let Some(overrides) = &selection.overrides {
                        Self::apply_retry_overrides(&mut policy, overrides);
                    }
                    policy
                })
            })
        });
        let operation = node.engine_operation();
        let mut input = rewrite_lets(&rewrite_export(&node.input), lets)
            .as_object()
            .cloned()
            .unwrap_or_default();
        operation.rewrite_nested_steps(&mut input, |step_path, step| {
            let step_path = format!("{path}.{step_path}");
            let step = AuthoringNode::from_body_step(step, &step_path)?;
            let step = Self::node_to_engine(&step, &step_path, retry_profiles, lets)?;
            serde_json::to_value(step)
                .map_err(|_| Box::new(AuthoringDiagnostic::new("invalid_body_step", step_path)))
        })?;
        Ok(NodeDefinition {
            id: node.id.clone(),
            operation,
            hermetic: node.hermetic,
            cancel_on: node.cancel_on.clone(),
            flow_control: node.flow_control.clone(),
            breakpoint: node.breakpoint,
            acknowledge_duplicate_effects: node.acknowledge_duplicate_effects,
            input,
            preconditions: node
                .precondition
                .as_ref()
                .map(|condition| {
                    vec![Precondition {
                        condition: rewrite_lets(condition, lets)
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                        negate: false,
                        id: None,
                    }]
                })
                .unwrap_or_default(),
            policies: NodePolicies {
                timeout: node.timeout,
                retries,
                simulation: node.simulation.clone(),
                compensate_with: node.compensate_with.clone(),
                cache: node.cache.clone(),
                circuit_breaker: node.circuit_breaker.clone(),
                on_failure: node.on_failure,
                on_skip: node.on_skip,
                repeat: node.repeat.clone(),
                ..NodePolicies::default()
            },
            output_schema: node
                .output_schema
                .as_ref()
                .and_then(Value::as_object)
                .cloned(),
            placement: node.placement.clone(),
            dispatch: node.dispatch.clone(),
            trace: node.trace.clone(),
            metrics: node.metrics.clone(),
            ..NodeDefinition::default()
        })
    }

    fn apply_retry_overrides(policy: &mut RetryPolicy, overrides: &RetryPolicyOverrides) {
        if let Some(value) = overrides.max_attempts {
            policy.max_attempts = value;
        }
        if let Some(value) = overrides.backoff_ms {
            policy.backoff_ms = value;
        }
        if let Some(value) = overrides.max_backoff_ms {
            policy.max_backoff_ms = Some(value);
        }
        if let Some(value) = overrides.backoff_multiplier {
            policy.backoff_multiplier = Some(value);
        }
        if let Some(value) = overrides.on_max_attempts {
            policy.on_max_attempts = value;
        }
    }
}

fn let_name(value: &str) -> Option<&str> {
    value
        .strip_prefix("@let.")
        .or_else(|| value.strip_prefix("@lets."))
        .filter(|name| !name.is_empty())
}

fn rewrite_lets(value: &Value, resolved: &CollectionsBTreeMap<String, Value>) -> Value {
    match value {
        Value::String(reference) => let_name(reference)
            .and_then(|name| resolved.get(name).cloned())
            .unwrap_or_else(|| value.clone()),
        Value::Array(values) => Value::Array(
            values
                .iter()
                .map(|value| rewrite_lets(value, resolved))
                .collect(),
        ),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, value)| (key.clone(), rewrite_lets(value, resolved)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

fn resolve_lets(lets: &[CollectionsBTreeMap<String, Value>]) -> CollectionsBTreeMap<String, Value> {
    let mut resolved = CollectionsBTreeMap::new();
    for entry in lets {
        if let Some((name, value)) = entry.iter().next()
            && entry.len() == 1
        {
            let value = rewrite_lets(value, &resolved);
            resolved.insert(name.clone(), value);
        }
    }
    resolved
}

fn rewrite_export(input: &Value) -> Value {
    let Some(object) = input.as_object() else {
        return input.clone();
    };
    let Some(export) = object.get("export").and_then(Value::as_object) else {
        return input.clone();
    };
    let default_source = export
        .get("from")
        .and_then(Value::as_str)
        .unwrap_or("local");
    let Some(entries) = export.get("nodes").and_then(Value::as_array) else {
        return input.clone();
    };
    let mut exported = object
        .get("nodes")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for entry in entries {
        let (Some(id), source) = (match entry {
            Value::String(id) => (Some(id.as_str()), default_source),
            Value::Object(entry) => (
                entry.get("id").and_then(Value::as_str),
                entry
                    .get("from")
                    .and_then(Value::as_str)
                    .unwrap_or(default_source),
            ),
            _ => (None, default_source),
        }) else {
            continue;
        };
        let prefix = match source {
            "event" => format!("@event.input.nodes.{id}"),
            _ => format!("@node.{id}"),
        };
        exported.insert(
            id.to_string(),
            serde_json::json!({
                "output": format!("{prefix}.output"),
                "status": format!("{prefix}.status"),
                "error": format!("{prefix}.error")
            }),
        );
    }
    let mut rewritten = object.clone();
    rewritten.remove("export");
    rewritten.insert("nodes".into(), Value::Object(exported));
    Value::Object(rewritten)
}

#[cfg(test)]
mod tests {
    use crate::semantic::from_authoring::{AuthoringConverter, AuthoringNode, AuthoringWorkflow};

    use crate::domain::context::InvocationTarget;
    use crate::domain::workflow::{
        CancelPrevious, InvocationTrigger, MessageHandlerDefinition, TriggerSource, ValueExpression,
    };

    use super::super::authoring::{AUTHORING_API_VERSION, WorkflowMetadata};
    use crate::domain::workflow::{Edge, Endpoint};
    use std::collections::BTreeMap;

    #[test]
    fn authoring_conversion_maps_workflow_nodes_policies_and_nested_edges() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                entry: vec!["start".into()],
                name: Some("Example".into()),
                input_schema: Some(serde_json::json!({"type": "object"})),
                sensitive_data: Some(vec!["token".into()]),
                response_node: Some("finish".into()),
                output_mode: Some("none".into()),
                metrics_policy: Some(Default::default()),
                queue: Some("queue".into()),
                decision_budget_ms: Some(42),
                invocation_triggers: vec![InvocationTrigger {
                    id: "order-created".into(),
                    source: TriggerSource::Event {
                        name: "order.created".into(),
                        predicate: None,
                    },
                    target: InvocationTarget::default(),
                    key: None,
                    input: ValueExpression::Literal(serde_json::json!({"kind": "order"})),
                    idempotency: ValueExpression::Literal(serde_json::json!("order-1")),
                    cancel_on: None,
                    cancel_previous: Some(CancelPrevious {
                        scope: Some("orders".into()),
                        grace_ms: 100,
                    }),
                    flow_control: None,
                    batch: None,
                }],
                ..Default::default()
            },
            event_catalog: None,
            consts: Some(vec![BTreeMap::from([(
                "name".into(),
                serde_json::json!("value"),
            )])]),
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: BTreeMap::new(),
            tools: BTreeMap::from([(
                "jq".into(),
                "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                    .parse()
                    .expect("tool pin"),
            )]),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: BTreeMap::new(),
            edges: vec![Edge {
                from: Endpoint::all(vec![
                    Endpoint::node("other"),
                    Endpoint::any(vec![Endpoint::reference("third")]),
                ]),
                to: Endpoint::node("start"),
                on: None,
                when: None,
                error: None,
            }],
            edges_exhaustive: None,
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                hermetic: true,
                input: serde_json::json!({"values": {"ok": true}}),
                precondition: Some(serde_json::json!({"$eq": [1, 1]})),
                output_schema: Some(serde_json::json!({"type": "object"})),
                ..Default::default()
            }],
        };

        // Act
        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");

        // Assert
        assert_eq!(converted.workflow.id, "workflow");
        assert_eq!(converted.workflow.name, "Example");
        assert_eq!(converted.workflow.entry, vec!["start"]);
        assert_eq!(converted.workflow.sensitive_data, vec!["token"]);
        assert_eq!(converted.workflow.queue, Some("queue".into()));
        assert!(converted.nodes[0].hermetic);
        assert_eq!(converted.workflow.decision_budget_ms, Some(42));
        assert_eq!(converted.workflow.invocation_triggers.len(), 1);
        assert_eq!(
            converted.workflow.invocation_triggers[0]
                .cancel_previous
                .as_ref()
                .and_then(|policy| policy.scope.as_deref()),
            Some("orders")
        );
        assert_eq!(converted.consts.len(), 1);
        assert_eq!(
            converted.tools["jq"].digest,
            "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        assert_eq!(converted.nodes[0].id, "start");
        assert_eq!(converted.nodes[0].input["values"]["ok"], true);
        assert_eq!(converted.nodes[0].preconditions.len(), 1);
        assert!(converted.nodes[0].output_schema.is_some());
        assert_eq!(converted.edges.len(), 1);
        assert!(matches!(converted.edges[0].from, Endpoint::All(_)));
        assert_eq!(converted.edges[0].to, Endpoint::node("start"));
    }

    #[test]
    fn authoring_conversion_preserves_declarative_message_handlers() {
        let handler = MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$.snapshot.variables.status".into()),
        };
        let document = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            handlers: vec![handler.clone()],
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");

        assert_eq!(converted.handlers, vec![handler]);
    }

    #[test]
    fn authoring_conversion_uses_safe_defaults_for_missing_values_and_invalid_on() {
        // Arrange
        let document = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                ..Default::default()
            },
            nodes: vec![AuthoringNode {
                id: "node".into(),
                operation: "vendor.operation".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Act
        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");

        // Assert
        assert_eq!(converted.workflow.name, "workflow");
        assert_eq!(converted.nodes[0].operation.kind(), "vendor.operation");
        assert!(converted.edges.is_empty());
        assert!(
            serde_json::to_value(&converted.nodes[0])
                .expect("serialized node")
                .get("triggers")
                .is_none()
        );
    }

    #[test]
    fn authoring_conversion_expands_ordered_lets_without_runtime_nodes() {
        // Arrange
        let document = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                entry: vec!["run".into()],
                ..Default::default()
            },
            lets: vec![
                BTreeMap::from([("status".into(), serde_json::json!("@event.status"))]),
                BTreeMap::from([(
                    "is_ok".into(),
                    serde_json::json!({"$eq": ["@let.status", "ok"]}),
                )]),
            ],
            nodes: vec![AuthoringNode {
                id: "run".into(),
                operation: "core.mapping".into(),
                input: serde_json::json!({"status": "@let.status", "ok": "@lets.is_ok"}),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Act
        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");

        // Assert
        assert_eq!(converted.nodes[0].input["status"], "@event.status");
        assert_eq!(
            converted.nodes[0].input["ok"],
            serde_json::json!({"$eq": ["@event.status", "ok"]})
        );
    }

    #[test]
    fn authoring_conversion_desugars_slim_export_to_node_bag() {
        // Arrange
        let document = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                entry: vec!["finish".into()],
                ..Default::default()
            },
            nodes: vec![
                AuthoringNode {
                    id: "normalize".into(),
                    operation: "core.mapping".into(),
                    ..Default::default()
                },
                AuthoringNode {
                    id: "finish".into(),
                    operation: "core.end".into(),
                    input: serde_json::json!({
                        "export": {
                            "from": "mixed",
                            "nodes": [
                                {"id": "normalize", "from": "event"},
                                {"id": "finish", "from": "local"}
                            ]
                        }
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // Act
        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");
        let input = &converted.nodes[1].input;

        // Assert
        assert_eq!(
            input["nodes"]["normalize"]["output"],
            "@event.input.nodes.normalize.output"
        );
        assert_eq!(input["nodes"]["finish"]["status"], "@node.finish.status");
        assert!(input.get("export").is_none());
    }

    #[test]
    fn authoring_conversion_returns_a_diagnostic_for_invalid_let_edge_expansion() {
        // Arrange
        let document = AuthoringWorkflow {
            lets: vec![BTreeMap::from([("endpoint".into(), serde_json::json!(42))])],
            edges: vec![Edge {
                from: Endpoint::node("@let.endpoint"),
                to: Endpoint::node("finish"),
                on: None,
                when: None,
                error: None,
            }],
            ..Default::default()
        };

        // Act
        let result = AuthoringConverter::convert(&document);

        // Assert
        let diagnostics = result.expect_err("invalid external expansion must be typed");
        assert_eq!(diagnostics[0].code, "invalid_let_edge_expansion");
        assert_eq!(diagnostics[0].path, "edges[0]");
    }
}
