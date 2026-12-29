use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::workflow::graph::ReadinessGraph;
use crate::expressions::ExprPlan;
use crate::validate::ValidatedDocument;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::contracts::ports::RuntimePortSet;
use crate::domain::error::CoreError;
use crate::plan::control_flow::FlowControlPlan;
use crate::plan::deferred_input::{DeferredInput, InputDependencies};
use crate::plan::types::{DependencyGraph, Node, NodeFlags, NodeId, PlanGraph};

mod cache;
#[cfg(test)]
use cache::CompilationWaiters;
pub use cache::WorkflowCompiler;

impl WorkflowCompiler {
    pub(super) fn build_plan_graph(document: &ValidatedDocument) -> Result<PlanGraph, CoreError> {
        let mut nodes = Vec::with_capacity(document.nodes.len());
        let mut by_name = HashMap::with_capacity(document.nodes.len());
        let readiness = ReadinessGraph::index(&document.nodes, &document.edges);
        for node in &document.nodes {
            if let Some(policy) = &node.flow_control {
                FlowControlPlan::compile(policy)?;
            }
            let mut input = node.input.clone();
            let deferred = DeferredInput::take(&node.operation, &mut input);
            let dependencies = InputDependencies::of(&input, &deferred);
            for value in deferred.values() {
                ExprPlan::compile(value).map_err(|error| CoreError::Message {
                    message: error.detail(),
                })?;
            }
            let input_plan =
                ExprPlan::compile(&Value::Object(input)).map_err(|error| CoreError::Message {
                    message: error.detail(),
                })?;
            let node = Node {
                spec: Arc::new(node.clone()),
                readiness: readiness.get(&node.id).cloned(),
                input_dependencies: Arc::new(dependencies),
                input_plan: Arc::new(input_plan),
            };
            by_name.insert(node.spec.id.clone(), NodeId::from_index(nodes.len()));
            nodes.push(node);
        }
        Metrics::definitions_shared(nodes.len());
        let entry_nodes = Self::entry_indices(document, &by_name);
        let mut flags = Self::node_flags(&nodes);
        for &id in &entry_nodes {
            flags.set_entry(id);
        }
        Ok(PlanGraph {
            flags,
            dependents: Self::dependency_graph(&nodes, &by_name),
            entry_nodes,
            nodes,
            by_name,
        })
    }

    fn node_flags(nodes: &[Node]) -> NodeFlags {
        let compensation_targets: HashSet<&str> = nodes
            .iter()
            .filter_map(|node| node.spec.compensate_with())
            .collect();
        let mut flags = NodeFlags::new(nodes.len());
        for (index, node) in nodes.iter().enumerate() {
            let id = NodeId::from_index(index);
            if compensation_targets.contains(node.spec.id.as_str()) {
                flags.set_compensation_only(id);
            }
            if RuntimePortSet::effective_kind(&node.spec).eq_ignore_ascii_case("END") {
                flags.set_terminal(id);
            }
        }
        flags
    }

    fn dependency_graph(nodes: &[Node], by_name: &HashMap<String, NodeId>) -> DependencyGraph {
        let mut counts = vec![0; nodes.len()];
        Self::for_each_dependency(nodes, by_name, |source, _| {
            counts[source.index()] += 1;
        });

        let mut offsets = Vec::with_capacity(nodes.len() + 1);
        offsets.push(0);
        for count in counts {
            offsets.push(offsets.last().copied().unwrap_or_default() + count);
        }

        let mut targets = vec![NodeId::default(); offsets.last().copied().unwrap_or_default()];
        let mut cursors = offsets[..nodes.len()].to_vec();
        Self::for_each_dependency(nodes, by_name, |source, dependent| {
            let cursor = &mut cursors[source.index()];
            targets[*cursor] = dependent;
            *cursor += 1;
        });

        DependencyGraph::from_parts(offsets, targets)
    }

    fn for_each_dependency(
        nodes: &[Node],
        by_name: &HashMap<String, NodeId>,
        mut visit: impl FnMut(NodeId, NodeId),
    ) {
        for (dependent, node) in nodes.iter().enumerate() {
            if let Some(formula) = node.readiness.as_ref() {
                formula.for_each_leaf(&mut |event, _| {
                    let Some((source, _)) = event
                        .strip_prefix("node.")
                        .and_then(|rest| rest.rsplit_once('.'))
                    else {
                        return;
                    };
                    if let Some(&source_index) = by_name.get(source) {
                        visit(source_index, NodeId::from_index(dependent));
                    }
                });
            }
            if let Some(step) = ReadinessGraph::post_gate_step(&node.spec)
                && let Some(&source_index) = by_name.get(step)
            {
                visit(source_index, NodeId::from_index(dependent));
            }
        }
    }

    fn entry_indices(
        document: &ValidatedDocument,
        by_name: &HashMap<String, NodeId>,
    ) -> Vec<NodeId> {
        document
            .workflow
            .entry
            .iter()
            .filter_map(|id| by_name.get(id).copied())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::CoreError;
    use crate::domain::utils::JsonMap;
    use crate::domain::utils::MAX_NODES;
    use crate::domain::workflow::NodeStatus;
    use crate::plan::Planner;
    use crate::plan::compiler::{CompilationWaiters, WorkflowCompiler};
    use crate::plan::fixtures::{ValidatedDocument, chain, ir, json};
    use crate::plan::types::NodeId;
    use std::collections::HashMap;
    use std::iter::once;
    use std::sync::Arc;
    use std::thread::{scope, spawn};

    #[test]
    fn compiled_workflow_cache_reuses_and_bounds_immutable_graphs() {
        // Arrange
        let compiler = WorkflowCompiler::new(1);
        let first_document = ValidatedDocument::try_from(chain()).expect("document");
        let first = compiler
            .get_or_compile(&first_document)
            .expect("compile first");
        // Act
        let second = compiler.get_or_compile(&first_document).expect("hit first");
        // Assert
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            first.key.definition_hash,
            first_document.definition_hash().to_string()
        );
        assert_eq!(compiler.stats().hits, 1);

        let second_document = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "other",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "workflow": {
                "entry": [
                    "other"
                ]
            }
        })))
        .expect("second document");
        compiler
            .get_or_compile(&second_document)
            .expect("compile second");
        let stats = compiler.stats();
        assert_eq!(stats.misses, 2);
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.entries, 1);
    }

    #[test]
    fn compiled_workflow_cache_is_single_flight_and_invalidates_cleanly() {
        // Arrange
        let compiler = Arc::new(WorkflowCompiler::new(4));
        let document = Arc::new(ValidatedDocument::try_from(chain()).expect("document"));
        // Act
        let results = scope(|scope| {
            #[expect(
                clippy::needless_collect,
                reason = "Spawn every thread before joining any so they run concurrently"
            )]
            let handles = (0..8)
                .map(|_| {
                    let compiler = Arc::clone(&compiler);
                    let document = Arc::clone(&document);
                    scope.spawn(move || compiler.get_or_compile(&document).expect("compile"))
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("thread"))
                .collect::<Vec<_>>()
        });
        // Assert
        assert!(
            results
                .windows(2)
                .all(|pair| Arc::ptr_eq(&pair[0], &pair[1]))
        );
        assert_eq!(compiler.stats().misses, 1);
        assert_eq!(compiler.stats().hits, 7);

        let first_key = results[0].key.clone();
        compiler.clear();
        let rebuilt = compiler.get_or_compile(&document).expect("rebuild");
        assert!(!Arc::ptr_eq(&results[0], &rebuilt));
        assert_eq!(rebuilt.key, first_key);
        assert_eq!(compiler.stats().misses, 2);
    }

    #[test]
    fn cached_key_does_not_wait_for_an_unrelated_compilation() {
        // Arrange
        let compiler = WorkflowCompiler::new(2);
        let cached_document = ValidatedDocument::try_from(chain()).expect("cached document");
        let cached = compiler
            .get_or_compile(&cached_document)
            .expect("warm cached document");
        let compiling_document = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "other",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "workflow": {
                "entry": [
                    "other"
                ]
            }
        })))
        .expect("compiling document");
        let compiling_key = WorkflowCompiler::compiled_workflow_key(&compiling_document);
        let waiter = Arc::new(CompilationWaiters::default());
        compiler
            .state
            .lock()
            .expect("compiler state")
            .compiling
            .insert(compiling_key.clone(), Arc::clone(&waiter));

        // Act
        let hit = compiler
            .get_or_compile(&cached_document)
            .expect("unrelated cache hit");
        // Assert
        assert!(Arc::ptr_eq(&cached, &hit));

        compiler
            .state
            .lock()
            .expect("compiler state")
            .compiling
            .remove(&compiling_key);
        waiter.publish(Err("synthetic compilation failure".into()));
    }

    #[test]
    fn waiter_failure_is_visible_and_a_later_compile_is_not_poisoned() {
        // Arrange
        let waiter = Arc::new(CompilationWaiters::default());
        let waiting = Arc::clone(&waiter);
        let handle = spawn(move || match waiting.wait() {
            Ok(_) => panic!("failure wakes waiter"),
            Err(error) => error,
        });
        // Act
        waiter.publish(Err("synthetic compilation failure".into()));
        // Assert
        let error = handle.join().expect("waiter thread");
        assert!(matches!(error, CoreError::Message { .. }));
        assert_eq!(error.to_string(), "<redacted>");

        let compiler = WorkflowCompiler::new(1);
        let document = ValidatedDocument::try_from(chain()).expect("document");
        compiler
            .get_or_compile(&document)
            .expect("a later attempt can compile");
    }

    #[test]
    fn lru_promotion_and_capacity_reduction_evict_the_oldest_entry() {
        // Arrange
        let compiler = WorkflowCompiler::new(2);
        let first = ValidatedDocument::try_from(chain()).expect("first document");
        let second = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "second",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "workflow": {
                "entry": [
                    "second"
                ]
            }
        })))
        .expect("second document");
        let third = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "third",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "workflow": {
                "entry": [
                    "third"
                ]
            }
        })))
        .expect("third document");
        compiler.get_or_compile(&first).expect("first compile");
        compiler.get_or_compile(&second).expect("second compile");
        compiler.get_or_compile(&first).expect("promote first");
        compiler.get_or_compile(&third).expect("third compile");
        // Act
        compiler
            .get_or_compile(&second)
            .expect("second recompiled after LRU");
        // Assert
        assert_eq!(compiler.stats().misses, 4);

        compiler.set_capacity(1);
        let stats = compiler.stats();
        assert_eq!(stats.entries, 1);
        assert!(stats.evictions >= 3);
    }

    #[test]
    fn compiled_graph_matches_the_uncached_reference_graph() {
        // Arrange
        let document = ValidatedDocument::try_from(chain()).expect("document");
        let reference = WorkflowCompiler::build_plan_graph(&document).expect("reference graph");
        // Act
        let cached = WorkflowCompiler::new(1)
            .get_or_compile(&document)
            .expect("cached graph");
        // Assert
        assert_eq!(cached.graph.nodes.len(), reference.nodes.len());
        assert_eq!(cached.graph.by_name, reference.by_name);
        assert_eq!(
            cached.graph.flags.compensation_only_ids(),
            reference.flags.compensation_only_ids()
        );
        assert_eq!(
            cached.graph.flags.terminal_ids(),
            reference.flags.terminal_ids()
        );
        assert_eq!(cached.graph.dependents, reference.dependents);
        assert_eq!(cached.graph.entry_nodes, reference.entry_nodes);
    }

    #[test]
    fn csr_dependency_graph_preserves_dependent_order_and_duplicate_edges() {
        // Arrange
        let document = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {"type": "object"},
            "workflow": {"entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping", "input": {}},
                {
                    "id": "first",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "second",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "third",
                    "operation": "mapping",
                    "input": {}
                }
            ],
            "edges": [
                {"from": "start", "to": "first"},
                {"from": "start", "to": "second"},
                {"from": "start", "to": "second"},
                {"from": "start", "to": "third"}
            ]
        })))
        .expect("document");

        // Act
        let graph = WorkflowCompiler::build_plan_graph(&document).expect("graph");
        let start = graph.id_of("start").expect("start id");

        // Assert
        assert_eq!(
            graph.dependents_of(start),
            [
                NodeId::from_index(1),
                NodeId::from_index(2),
                NodeId::from_index(2),
                NodeId::from_index(3),
            ]
        );
    }

    #[test]
    fn csr_graph_compiles_a_document_at_the_node_limit() {
        // Arrange
        let nodes = (0..MAX_NODES)
            .map(|index| {
                json!({
                    "id": format!("node-{index}"),
                    "operation": "mapping",
                    "input": {}
                })
            })
            .collect::<Vec<_>>();
        let document = ValidatedDocument::try_from(ir(&json!({
            "event_schema": {"type": "object"},
            "workflow": {"entry": ["node-0"]},
            "nodes": nodes
        })))
        .expect("document");

        // Act
        let graph = WorkflowCompiler::build_plan_graph(&document).expect("graph");

        // Assert
        assert_eq!(graph.nodes.len(), MAX_NODES);
        assert_eq!(
            graph
                .node(NodeId::from_index(MAX_NODES - 1))
                .map(|node| node.spec.id.as_str()),
            Some("node-8191")
        );
        assert!(
            graph
                .dependents_of(NodeId::from_index(MAX_NODES - 1))
                .is_empty()
        );
    }

    #[test]
    fn a_node_id_survives_compilation_restore_and_replay() {
        // Arrange
        let document = ValidatedDocument::try_from(chain()).expect("document");
        let compiler = WorkflowCompiler::new(4);

        let first = compiler.get_or_compile(&document).expect("compilar");
        let ids: Vec<_> = ["start", "middle", "End"]
            .iter()
            .map(|name| first.graph.id_of(name))
            .collect();

        let reference = WorkflowCompiler::build_plan_graph(&document).expect("reference graph");
        // Act
        let recompiled: Vec<_> = ["start", "middle", "End"]
            .iter()
            .map(|name| reference.id_of(name))
            .collect();
        // Assert
        assert_eq!(ids, recompiled);

        let mut planner =
            Planner::new_with_compiled(first, JsonMap::new(), JsonMap::new(), Default::default())
                .expect("planner");
        planner.initial_scheduled();
        planner.restore(
            &[("start".into(), NodeStatus::Succeeded)]
                .into_iter()
                .collect(),
            HashMap::new(),
        );
        let after_restore: Vec<_> = ["start", "middle", "End"]
            .iter()
            .map(|name| planner.graph.id_of(name))
            .collect();
        assert_eq!(ids, after_restore);
    }

    #[test]
    fn a_node_id_means_nothing_against_another_definition() {
        // Arrange
        let one = WorkflowCompiler::build_plan_graph(
            &ValidatedDocument::try_from(chain()).expect("document"),
        )
        .expect("grafo");
        let other = WorkflowCompiler::build_plan_graph(
            &ValidatedDocument::try_from(ir(&json!({
                "event_schema": {
                    "type": "object"
                },
                "nodes": [
                    {
                        "id": "otra",
                        "operation": "mapping",
                        "input": {
                            "values": {}
                        }
                    }
                ],
                "workflow": {
                    "entry": [
                        "otra"
                    ]
                }
            })))
            .expect("document"),
        )
        .expect("grafo");

        // Act
        let id = one.id_of("start").expect("start exists in the first graph");
        // Assert
        assert_eq!(
            other.node(id).map(|node| node.spec.id.as_str()),
            Some("otra"),
            "the same index resolves to a different activity; IDs are not portable"
        );

        let tail = one
            .id_of("End")
            .expect("End node exists in the first graph");
        assert!(other.node(tail).is_none());
    }

    #[test]
    fn graph_indexes_entry_candidates_without_scanning_unrelated_nodes() {
        // Arrange
        let nodes = once(json!({
            "id": "start",
            "operation": "mapping",
            "input": {}
        }))
        .chain((0..128).map(|index| {
            json!({
                "id": format!("wait-{index}"),
                "operation": "mapping",
                "input": {}
            })
        }))
        .collect::<Vec<_>>();
        let edges = (0..128)
            .map(|index| json!({"from": "start", "to": format!("wait-{index}")}))
            .collect::<Vec<_>>();
        let document = ir(&json!({
            "event_schema": {"type": "object"},
            "workflow": {"id": "fanout", "entry": ["start"]},
            "nodes": nodes,
            "edges": edges
        }));
        let document = ValidatedDocument::try_from(document).expect("document");
        // Act
        let planner = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");

        // Assert
        assert_eq!(planner.graph.entry_nodes, [NodeId::from_index(0)]);
        assert_eq!(planner.graph.entry_nodes.len(), 1);
    }
}
