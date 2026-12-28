use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::contracts::ports::EffectClass;
use crate::domain::workflow::{Edge, Endpoint};
use crate::expressions::{ExprPlan, GENERAL};
use crate::semantic::authoring::{
    AuthoringDiagnostic, AuthoringDiagnosticSeverity, AuthoringNode, AuthoringWorkflow,
};
use crate::semantic::catalog::{OperationCatalog, OperationEntry};
use crate::semantic::contracts::ResourceLimits;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u32);

impl NodeId {
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

#[derive(Clone, Debug)]
pub struct CompiledNode {
    pub id: NodeId,
    pub name: String,
    pub operation: OperationEntry,
    pub effect_class: Option<EffectClass>,
    pub input_plan: Arc<ExprPlan>,
    pub dependencies: Vec<NodeId>,
}

#[derive(Clone, Debug)]
pub struct CompiledWorkflow {
    pub semantic_version: &'static str,
    pub digest: String,
    pub catalog_digest: String,
    pub nodes: Vec<CompiledNode>,
    pub entry: Vec<NodeId>,
    pub by_name: BTreeMap<String, NodeId>,
    pub successors: Vec<Vec<NodeId>>,
}

pub struct SemanticCompiler;

impl SemanticCompiler {
    pub fn compile(
        document: AuthoringWorkflow,
        catalog: &OperationCatalog,
    ) -> Result<CompiledWorkflow, Vec<AuthoringDiagnostic>> {
        Self::compile_with_limits(document, catalog, ResourceLimits::default())
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn compile_with_limits(
        document: AuthoringWorkflow,
        catalog: &OperationCatalog,
        limits: ResourceLimits,
    ) -> Result<CompiledWorkflow, Vec<AuthoringDiagnostic>> {
        let document = document.expand_fragments()?;
        let mut diagnostics = document.validate(limits);
        let by_name = document
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| !node.id.trim().is_empty())
            .map(|(index, node)| (node.id.clone(), NodeId(index as u32)))
            .collect::<BTreeMap<_, _>>();
        let edge_dependencies = Self::edge_dependencies(&document.edges, &by_name);
        for (index, node) in document.nodes.iter().enumerate() {
            let path = format!("nodes[{index}]");
            diagnostics.extend(Self::check_operation(&document, node, &path, catalog));
            for (step_path, step) in node.body_steps() {
                let step_path = format!("{path}.{step_path}");
                diagnostics.extend(Self::check_operation(&document, &step, &step_path, catalog));
            }
            if let Err(error) = GENERAL.check(&node.input, &format!("nodes[{index}].input")) {
                diagnostics.push(AuthoringDiagnostic {
                    code: error.code.to_string(),
                    path: error.path.to_string(),
                    subject: error.operator.map(|value| value.to_string()),
                    expected: error.expected_type.map(|value| value.to_string()),
                    actual: error.actual_type.map(|value| value.to_string()),
                    reference: error.reference.map(|value| value.to_string()),
                    severity: None,
                });
            }
        }
        diagnostics
            .sort_by(|left, right| left.path.cmp(&right.path).then(left.code.cmp(&right.code)));
        diagnostics.truncate(limits.max_diagnostics);
        if diagnostics.iter().any(|diagnostic| {
            !matches!(
                diagnostic.severity,
                Some(AuthoringDiagnosticSeverity::Advisory | AuthoringDiagnosticSeverity::Warning)
            )
        }) {
            return Err(diagnostics);
        }

        let nodes = document
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| {
                Self::compile_node(index, node, catalog, &by_name, &edge_dependencies)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let successors = Self::successors(&nodes);
        let edge_count = nodes
            .iter()
            .map(|node| node.dependencies.len())
            .sum::<usize>();
        let mut limit_diagnostics = Vec::new();
        if edge_count > limits.max_edges {
            limit_diagnostics.push(Self::limit_diagnostic(
                "too_many_edges",
                "workflow",
                edge_count,
                limits.max_edges,
            ));
        }
        for (index, outgoing) in successors.iter().enumerate() {
            if outgoing.len() > limits.max_fan_out {
                limit_diagnostics.push(Self::limit_diagnostic(
                    "fan_out_limit_exceeded",
                    format!("nodes[{index}]"),
                    outgoing.len(),
                    limits.max_fan_out,
                ));
            }
        }
        if !limit_diagnostics.is_empty() {
            limit_diagnostics
                .sort_by(|left, right| left.path.cmp(&right.path).then(left.code.cmp(&right.code)));
            limit_diagnostics.truncate(limits.max_diagnostics);
            return Err(limit_diagnostics);
        }
        let entry = document
            .workflow
            .entry
            .iter()
            .filter_map(|name| by_name.get(name).copied())
            .collect();
        Ok(CompiledWorkflow {
            semantic_version: "1.0.0",
            digest: document.digest(),
            catalog_digest: catalog.digest.clone(),
            nodes,
            entry,
            by_name,
            successors,
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: validated catalog."
    )]
    fn compile_node(
        index: usize,
        node: &AuthoringNode,
        catalog: &OperationCatalog,
        by_name: &BTreeMap<String, NodeId>,
        edge_dependencies: &BTreeMap<String, BTreeSet<NodeId>>,
    ) -> Result<CompiledNode, Vec<AuthoringDiagnostic>> {
        let input_plan = ExprPlan::compile(&node.input).map_err(|error| {
            vec![AuthoringDiagnostic {
                code: error.code().as_str().into(),
                path: format!("nodes[{index}].input"),
                subject: error.operator().map(ToString::to_string),
                expected: None,
                actual: None,
                reference: None,
                severity: None,
            }]
        })?;
        let mut dependencies = input_plan
            .dependencies()
            .into_iter()
            .filter_map(|dependency| by_name.get(&dependency.node).copied())
            .collect::<BTreeSet<_>>();
        if let Some(edge_dependencies) = edge_dependencies.get(&node.id) {
            dependencies.extend(edge_dependencies.iter().copied());
        }
        Ok(CompiledNode {
            id: NodeId(index as u32),
            name: node.id.clone(),
            operation: catalog
                .find(&node.operation)
                .expect("validated catalog")
                .clone(),
            effect_class: catalog
                .find(&node.operation)
                .and_then(|operation| operation.effect_class(&node.input)),
            input_plan: Arc::new(input_plan),
            dependencies: dependencies.into_iter().collect(),
        })
    }

    fn check_operation(
        document: &AuthoringWorkflow,
        node: &AuthoringNode,
        path: &str,
        catalog: &OperationCatalog,
    ) -> Option<AuthoringDiagnostic> {
        let Some(operation) = catalog.find(&node.operation) else {
            return Some(AuthoringDiagnostic {
                subject: Some(node.operation.clone()),
                expected: Some("operation in catalog".into()),
                ..AuthoringDiagnostic::new("unknown_operation", format!("{path}.operation"))
            });
        };
        let retries_effect = operation.effect_class(&node.input) == Some(EffectClass::AtLeastOnce)
            && Self::retry_max_attempts(document, node).is_some_and(|attempts| attempts > 1);
        (retries_effect && !node.acknowledge_duplicate_effects).then(|| AuthoringDiagnostic {
            subject: Some(node.id.clone()),
            expected: Some("acknowledgeDuplicateEffects: true".into()),
            actual: Some("at_least_once effect with retry policy".into()),
            ..AuthoringDiagnostic::new("EFFECT_RETRY_UNSAFE", format!("{path}.retries"))
        })
    }

    fn retry_max_attempts(document: &AuthoringWorkflow, node: &AuthoringNode) -> Option<u32> {
        node.retries
            .as_ref()
            .map(|policy| policy.max_attempts)
            .or_else(|| {
                let selection = node.retry.as_ref()?;
                let policy = document.retry_profiles.get(&selection.profile)?;
                Some(
                    selection
                        .overrides
                        .as_ref()
                        .and_then(|overrides| overrides.max_attempts)
                        .unwrap_or(policy.max_attempts),
                )
            })
    }

    fn edge_dependencies(
        edges: &[Edge],
        by_name: &BTreeMap<String, NodeId>,
    ) -> BTreeMap<String, BTreeSet<NodeId>> {
        let mut dependencies = BTreeMap::new();
        for edge in edges {
            let mut sources = Vec::new();
            let mut targets = Vec::new();
            Self::collect_endpoint_nodes(&edge.from, &mut sources);
            Self::collect_endpoint_nodes(&edge.to, &mut targets);
            for target in targets {
                let target_dependencies = dependencies.entry(target).or_insert_with(BTreeSet::new);
                for source in &sources {
                    if let Some(node_id) = by_name.get(source) {
                        target_dependencies.insert(*node_id);
                    }
                }
            }
        }
        dependencies
    }

    fn collect_endpoint_nodes(endpoint: &Endpoint, output: &mut Vec<String>) {
        match endpoint {
            Endpoint::Node(node) => output.push(node.clone()),
            Endpoint::Reference(reference) => output.push(reference.node.clone()),
            Endpoint::All(group) => group
                .all
                .iter()
                .for_each(|endpoint| Self::collect_endpoint_nodes(endpoint, output)),
            Endpoint::Any(group) => group
                .any
                .iter()
                .for_each(|endpoint| Self::collect_endpoint_nodes(endpoint, output)),
        }
    }

    fn successors(nodes: &[CompiledNode]) -> Vec<Vec<NodeId>> {
        let mut successors = vec![Vec::new(); nodes.len()];
        for node in nodes {
            for dependency in &node.dependencies {
                successors[dependency.index()].push(node.id);
            }
        }
        for outgoing in &mut successors {
            outgoing.sort();
            outgoing.dedup();
        }
        successors
    }

    fn limit_diagnostic(
        code: &str,
        path: impl Into<String>,
        measured: usize,
        maximum: usize,
    ) -> AuthoringDiagnostic {
        AuthoringDiagnostic {
            code: code.into(),
            path: path.into(),
            subject: None,
            expected: Some(maximum.to_string()),
            actual: Some(measured.to_string()),
            reference: None,
            severity: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use std::collections::BTreeSet;

    use serde_json::json;

    use crate::contracts::ports::{EffectClass, EffectDeclaration};
    use crate::domain::workflow::{Edge, Endpoint};
    use crate::semantic::authoring::AuthoringNode;
    use crate::semantic::authoring::AuthoringWorkflow;
    use crate::semantic::authoring::{
        AUTHORING_API_VERSION, AuthoringDiagnosticSeverity, WorkflowMetadata,
    };
    use crate::semantic::catalog::OperationCatalog;
    use crate::semantic::catalog::OperationEntry;
    use crate::semantic::catalog::OperationLimits;
    use crate::semantic::compiler::NodeId;
    use crate::semantic::compiler::SemanticCompiler;
    use crate::semantic::contracts::ResourceLimits;

    fn catalog() -> OperationCatalog {
        OperationCatalog::new(
            "1.0.0",
            vec![OperationEntry {
                name: "core.mapping".into(),
                input_schema: json!({"type": "object"}),
                output_schema: json!({"type": "object"}),
                capabilities: BTreeSet::new(),
                effect: None,
                effect_variants: Default::default(),
                limits: OperationLimits::engine_defaults(),
            }],
        )
    }

    #[test]
    fn compilation_is_deterministic_and_keeps_compiled_dependencies() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["first".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: Default::default(),
            tools: Default::default(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: Default::default(),
            edges: vec![Edge {
                from: Endpoint::node("first"),
                to: Endpoint::node("second"),
                on: None,
                when: None,
                error: None,
            }],
            edges_exhaustive: None,
            nodes: vec![
                AuthoringNode {
                    id: "first".into(),
                    operation: "core.mapping".into(),
                    input: json!({"value": 1}),
                    ..Default::default()
                },
                AuthoringNode {
                    id: "second".into(),
                    operation: "core.mapping".into(),
                    input: json!({"value": "@node.first.output.value"}),
                    ..Default::default()
                },
            ],
        };
        let first = SemanticCompiler::compile(document.clone(), &catalog()).expect("compile");
        // Act
        let second = SemanticCompiler::compile(document, &catalog()).expect("compile");
        // Assert
        assert_eq!(first.digest, second.digest);
        assert_eq!(first.nodes[1].dependencies, [NodeId(0)]);
        assert_eq!(first.entry, [NodeId(0)]);
        assert_eq!(first.nodes[1].id.index(), 1);
    }

    #[test]
    fn guarded_fail_open_errors_block_registration_but_safe_routes_compile() {
        let entry = |name: &str| OperationEntry {
            name: name.into(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            capabilities: BTreeSet::new(),
            effect: None,
            effect_variants: Default::default(),
            limits: OperationLimits::engine_defaults(),
        };
        let catalog = OperationCatalog::new("1.0.0", vec![entry("sql.query"), entry("core.end")]);
        let workflow = |with_failure_route| {
            serde_json::from_value(json!({
                "apiVersion": "1.0.0",
                "workflow": {
                    "id": "risk",
                    "entry": ["query"],
                    "guardrails": {"ruleSet": "decision-strict/v1"},
                    "decisionContract": {
                        "outputPath": "decision",
                        "favorableValues": ["approved"]
                    }
                },
                "nodes": [
                    {"id": "query", "operation": "sql.query", "input": {}},
                    {"id": "approval", "operation": "core.end", "input": {"decision": "approved"}},
                    {"id": "reject", "operation": "core.end", "input": {"decision": "declined"}}
                ],
                "edges": if with_failure_route {
                    json!([
                        {"from": "query", "to": "approval", "on": "succeeded"},
                        {"from": "query", "to": "reject", "on": "failed"}
                    ])
                } else {
                    json!([{"from": "query", "to": "approval", "on": "succeeded"}])
                }
            }))
            .expect("workflow deserializes")
        };

        let rejected = SemanticCompiler::compile(workflow(false), &catalog)
            .expect_err("fail-open external route blocks registration");
        let compiled = SemanticCompiler::compile(workflow(true), &catalog)
            .expect("an explicit safe failure route compiles");

        let diagnostic = rejected
            .iter()
            .find(|diagnostic| diagnostic.code == "favorable_route_without_failure_path")
            .expect("blocking decision lint");
        assert_eq!(
            diagnostic.severity,
            Some(AuthoringDiagnosticSeverity::Error)
        );
        assert_eq!(compiled.nodes.len(), 3);
    }

    #[test]
    fn advisory_guardrail_diagnostics_do_not_block_registration() {
        let document = serde_json::from_value(json!({
            "apiVersion": "1.0.0",
            "workflow": {
                "id": "compaction",
                "entry": ["map"],
                "guardrails": {"ruleSet": "decision-strict/v1"}
            },
            "nodes": [
                {"id": "map", "operation": "core.mapping", "input": {"normalized": "@event.value"}},
                {"id": "consume", "operation": "core.mapping", "input": {"value": "@node.map.output.value"}}
            ],
            "edges": [{"from": "map", "to": "consume"}]
        }))
        .expect("workflow deserializes");

        let compiled = SemanticCompiler::compile(document, &catalog())
            .expect("advisory diagnostics do not block registration");

        assert_eq!(compiled.nodes.len(), 2);
    }

    #[test]
    fn semantic_preflight_rejects_unsafe_effect_retries_and_reports_class() {
        // Arrange
        let catalog = OperationCatalog::new(
            "1.0.0",
            vec![OperationEntry {
                name: "acme.payment.charge".into(),
                input_schema: json!({"type": "object"}),
                output_schema: json!({"type": "object"}),
                capabilities: BTreeSet::new(),
                effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
                effect_variants: Default::default(),
                limits: OperationLimits::engine_defaults(),
            }],
        );
        let workflow = |acknowledged| {
            serde_json::from_value(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "payment", "entry": ["charge"]},
                "nodes": [{
                    "id": "charge",
                    "operation": "acme.payment.charge",
                    "acknowledgeDuplicateEffects": acknowledged,
                    "retries": {"maxAttempts": 2, "backoffMs": 1},
                    "input": {}
                }]
            }))
            .expect("workflow")
        };

        // Act
        let rejected = SemanticCompiler::compile(workflow(false), &catalog)
            .expect_err("unsafe effect retries need acknowledgement");
        let accepted = SemanticCompiler::compile(workflow(true), &catalog)
            .expect("acknowledgement allows at-least-once retries");

        // Assert
        assert!(
            rejected
                .iter()
                .any(|item| item.code == "EFFECT_RETRY_UNSAFE")
        );
        assert_eq!(
            accepted.nodes[0].effect_class,
            Some(EffectClass::AtLeastOnce)
        );
    }

    #[test]
    fn event_predicates_reject_non_event_references() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["first".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: Default::default(),
            tools: Default::default(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: Default::default(),
            edges: vec![Edge {
                from: Endpoint::node("first"),
                to: Endpoint::node("first"),
                on: None,
                when: Some(serde_json::Map::from_iter([(
                    "$eq".into(),
                    json!(["@secret.key", "x"]),
                )])),
                error: None,
            }],
            edges_exhaustive: None,
            nodes: vec![AuthoringNode {
                id: "first".into(),
                operation: "core.mapping".into(),
                input: json!({}),
                ..Default::default()
            }],
        };
        let diagnostics =
        // Act
            SemanticCompiler::compile(document, &catalog()).expect_err("invalid predicate");
        // Assert
        assert_eq!(diagnostics[0].code, "forbidden_reference");
        assert_eq!(
            diagnostics[0].reference.as_deref(),
            Some("@secret.<redacted>")
        );
    }

    #[test]
    fn compilation_bounds_fan_out_and_resolves_event_adjacency() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["first".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: Default::default(),
            tools: Default::default(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: Default::default(),
            edges: vec![
                Edge {
                    from: Endpoint::node("first"),
                    to: Endpoint::node("second"),
                    on: None,
                    when: None,
                    error: None,
                },
                Edge {
                    from: Endpoint::node("first"),
                    to: Endpoint::node("third"),
                    on: None,
                    when: None,
                    error: None,
                },
            ],
            edges_exhaustive: None,
            nodes: vec![
                AuthoringNode {
                    id: "first".into(),
                    operation: "core.mapping".into(),
                    input: json!({}),
                    ..Default::default()
                },
                AuthoringNode {
                    id: "second".into(),
                    operation: "core.mapping".into(),
                    input: json!({}),
                    ..Default::default()
                },
                AuthoringNode {
                    id: "third".into(),
                    operation: "core.mapping".into(),
                    input: json!({"value": "@node.first.output.value"}),
                    ..Default::default()
                },
            ],
        };
        // Act
        let diagnostics = SemanticCompiler::compile_with_limits(
            document.clone(),
            &catalog(),
            ResourceLimits {
                max_fan_out: 1,
                ..ResourceLimits::default()
            },
        )
        .expect_err("fan out must be limited");
        // Assert
        assert_eq!(diagnostics[0].code, "fan_out_limit_exceeded");
        let compiled = SemanticCompiler::compile(document, &catalog()).expect("compile");
        assert_eq!(
            compiled.successors[NodeId(0).index()],
            [NodeId(1), NodeId(2)]
        );
    }

    #[test]
    fn unknown_event_node_is_a_compile_diagnostic() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["first".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: Default::default(),
            tools: Default::default(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: Default::default(),
            edges: vec![Edge {
                from: Endpoint::node("missing"),
                to: Endpoint::node("first"),
                on: None,
                when: None,
                error: None,
            }],
            edges_exhaustive: None,
            nodes: vec![AuthoringNode {
                id: "first".into(),
                operation: "core.mapping".into(),
                input: json!({}),
                ..Default::default()
            }],
        };
        let diagnostics =
        // Act
            SemanticCompiler::compile(document, &catalog()).expect_err("unknown event node");
        // Assert
        assert_eq!(diagnostics[0].code, "unknown_edge_endpoint");
    }

    #[test]
    fn catalog_digest_uses_canonical_schema_order() {
        // Arrange
        let entry = |input_schema: Value| OperationEntry {
            name: "core.mapping".into(),
            input_schema,
            output_schema: json!({}),
            capabilities: BTreeSet::new(),
            effect: None,
            effect_variants: Default::default(),
            limits: OperationLimits::engine_defaults(),
        };
        let first = OperationCatalog::new(
            "1.0.0",
            vec![entry(
                serde_json::from_str(r#"{"z":1,"a":{"y":2,"x":3}}"#).expect("schema"),
            )],
        );
        let second =
        // Act
            OperationCatalog::new("1.0.0", vec![entry(json!({"a": {"x": 3, "y": 2}, "z": 1}))]);
        // Assert
        assert_eq!(first.digest, second.digest);
    }
}
