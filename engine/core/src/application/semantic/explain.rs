use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use crate::domain::workflow::{Edge, Endpoint};
use crate::expressions::ExprPlan;
use crate::semantic::authoring::{AuthoringDiagnostic, AuthoringWorkflow};
use crate::semantic::catalog::OperationCatalog;
use crate::semantic::compiler::{NodeId, SemanticCompiler};
use crate::semantic::contracts::ResourceLimits;
use serde::{Deserialize, Serialize};

pub const EXPLAIN_SCHEMA_VERSION: u64 = 1;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Explain {
    pub schema_version: u64,
    pub valid: bool,
    pub level: ExplainLevel,
    pub digest: String,
    pub diagnostics: Vec<AuthoringDiagnostic>,
    pub nodes: Vec<ExplainNode>,
    pub entry: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ExplainLevel {
    Structural,
    Semantic,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExplainNode {
    pub id: String,
    pub operation: String,
    pub effect_class: String,
    pub depends_on: Vec<String>,
}

pub struct ExplainService;

impl ExplainService {
    pub fn explain(
        document: &AuthoringWorkflow,
        catalog: Option<&OperationCatalog>,
        limits: ResourceLimits,
    ) -> Explain {
        let by_name = document
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| !node.id.trim().is_empty())
            .map(|(index, node)| (node.id.clone(), NodeId(index as u32)))
            .collect::<BTreeMap<_, _>>();
        let id_to_name = by_name
            .iter()
            .map(|(name, id)| (*id, name.clone()))
            .collect::<BTreeMap<_, _>>();
        let (diagnostics, nodes) = match catalog {
            Some(catalog) => {
                match SemanticCompiler::compile_with_limits(document.clone(), catalog, limits) {
                    Ok(compiled) => (
                        Vec::new(),
                        compiled
                            .nodes
                            .iter()
                            .map(|node| ExplainNode {
                                id: node.name.clone(),
                                operation: node.operation.name.clone(),
                                effect_class: node
                                    .effect_class
                                    .map(|class| class.as_str().to_owned())
                                    .unwrap_or_else(|| "unknown".into()),
                                depends_on: node
                                    .dependencies
                                    .iter()
                                    .filter_map(|dependency| id_to_name.get(dependency))
                                    .cloned()
                                    .collect(),
                            })
                            .collect(),
                    ),
                    Err(diagnostics) => (diagnostics, Vec::new()),
                }
            }
            None => {
                let mut diagnostics = document.validate(limits);
                Self::sort_diagnostics(&mut diagnostics);
                let nodes =
                    document
                        .nodes
                        .iter()
                        .map(|node| {
                            let mut depends_on = BTreeSet::new();
                            if let Ok(plan) = ExprPlan::compile(&node.input) {
                                depends_on.extend(plan.dependencies().into_iter().filter_map(
                                    |dependency| by_name.get(&dependency.node).copied(),
                                ));
                            }
                            Self::collect_edge_dependencies(
                                &document.edges,
                                &node.id,
                                &by_name,
                                &mut depends_on,
                            );
                            ExplainNode {
                                id: node.id.clone(),
                                operation: node.operation.clone(),
                                effect_class: Self::builtin_catalog()
                                    .and_then(|catalog| catalog.find(&node.operation))
                                    .and_then(|operation| operation.effect_class(&node.input))
                                    .map(|class| class.as_str().to_owned())
                                    .unwrap_or_else(|| "unknown".into()),
                                depends_on: depends_on
                                    .into_iter()
                                    .filter_map(|dependency| id_to_name.get(&dependency))
                                    .cloned()
                                    .collect(),
                            }
                        })
                        .collect();
                (diagnostics, nodes)
            }
        };
        let level = if catalog.is_some() {
            ExplainLevel::Semantic
        } else {
            ExplainLevel::Structural
        };
        Explain {
            schema_version: EXPLAIN_SCHEMA_VERSION,
            valid: diagnostics.is_empty(),
            level,
            digest: Self::canonical_digest(document),
            diagnostics,
            nodes,
            entry: document.workflow.entry.clone(),
        }
    }

    fn collect_edge_dependencies(
        edges: &[Edge],
        target: &str,
        by_name: &BTreeMap<String, NodeId>,
        dependencies: &mut BTreeSet<NodeId>,
    ) {
        for edge in edges {
            if !Self::endpoint_contains(&edge.to, target) {
                continue;
            }
            let mut sources = Vec::new();
            Self::collect_endpoint_nodes(&edge.from, &mut sources);
            for source in sources {
                if let Some(node_id) = by_name.get(&source) {
                    dependencies.insert(*node_id);
                }
            }
        }
    }

    fn endpoint_contains(endpoint: &Endpoint, target: &str) -> bool {
        match endpoint {
            Endpoint::Node(node) => node == target,
            Endpoint::Reference(reference) => reference.node == target,
            Endpoint::All(group) => group
                .all
                .iter()
                .any(|endpoint| Self::endpoint_contains(endpoint, target)),
            Endpoint::Any(group) => group
                .any
                .iter()
                .any(|endpoint| Self::endpoint_contains(endpoint, target)),
        }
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

    fn canonical_digest(document: &AuthoringWorkflow) -> String {
        document.digest()
    }

    fn builtin_catalog() -> Option<&'static OperationCatalog> {
        static CATALOG: OnceLock<Option<OperationCatalog>> = OnceLock::new();
        CATALOG
            .get_or_init(|| OperationCatalog::from_generated().ok())
            .as_ref()
    }

    fn sort_diagnostics(diagnostics: &mut [AuthoringDiagnostic]) {
        diagnostics.sort_by(|left, right| {
            left.path
                .cmp(&right.path)
                .then_with(|| left.code.cmp(&right.code))
        });
    }
}

#[cfg(test)]
mod tests {
    use crate::operators::BuiltinOperators;
    use crate::semantic::catalog::OperationCatalog;
    use crate::semantic::explain::{
        AuthoringWorkflow, EXPLAIN_SCHEMA_VERSION, ExplainLevel, ExplainService, ResourceLimits,
    };

    fn document() -> AuthoringWorkflow {
        let bytes = br#"{
            "apiVersion": "1.0.0",
            "workflow": {"id": "etl", "entry": ["cargar"]},
            "nodes": [
                {"id": "cargar", "operation": "acme.orders.fetch", "input": {"date": "@event.date"}},
                {"id": "validar", "operation": "core.mapping", "input": {"value": "@node.cargar.output.rows"}}
            ],
            "edges": [{"from": "cargar", "to": "validar", "on": "succeeded"}]
        }"#;
        AuthoringWorkflow::parse(bytes, ResourceLimits::default()).expect("valid document")
    }

    #[test]
    fn structural_explain_derives_depends_on_without_a_catalog() {
        // Arrange
        let document = document();
        // Act
        let result = ExplainService::explain(&document, None, ResourceLimits::default());
        // Assert
        assert_eq!(result.level, ExplainLevel::Structural);
        assert!(result.valid);
        assert_eq!(result.entry, vec!["cargar"]);
        let validar = result
            .nodes
            .iter()
            .find(|node| node.id == "validar")
            .expect("validar");
        assert_eq!(validar.depends_on, vec!["cargar"]);
        assert!(
            result
                .nodes
                .iter()
                .all(|node| node.operation == "acme.orders.fetch"
                    || node.operation == "core.mapping")
        );
    }

    #[test]
    fn semantic_explain_reports_unknown_operations() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("registry");
        let catalog = OperationCatalog::from_registry(&registry, |_| None);
        let document = document();
        // Act
        let result = ExplainService::explain(&document, Some(&catalog), ResourceLimits::default());
        // Assert
        assert_eq!(result.level, ExplainLevel::Semantic);
        assert!(!result.valid);
        assert!(
            result
                .diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "unknown_operation")
        );
    }

    #[test]
    fn structural_explain_reads_connector_effects_from_the_shared_catalog() {
        let document = AuthoringWorkflow::parse(
            br#"{
                "apiVersion": "1.0.0",
                "workflow": {"id": "query", "entry": ["query"]},
                "nodes": [{"id": "query", "operation": "FLEKTOR.SQL:QUERY", "input": {}}]
            }"#,
            ResourceLimits::default(),
        )
        .expect("query document");

        let result = ExplainService::explain(&document, None, ResourceLimits::default());
        let query = result
            .nodes
            .iter()
            .find(|node| node.id == "query")
            .expect("query node");

        assert_eq!(query.effect_class, "idempotent");
    }

    #[test]
    fn the_digest_matches_the_canonical_document_digest() {
        // Arrange
        let document = document();
        // Act
        let result = ExplainService::explain(&document, None, ResourceLimits::default());
        // Assert
        assert!(result.digest.starts_with("sha256:"));
        assert_eq!(result.digest, document.digest());
        assert_eq!(result.schema_version, EXPLAIN_SCHEMA_VERSION);
    }
}
