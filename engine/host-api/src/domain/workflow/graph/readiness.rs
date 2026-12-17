#[cfg(test)]
use serde_json::Map;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use crate::domain::node::{NodeDefinition, Operation, ReadinessFormula};
use crate::domain::workflow::{Edge, desugar};

#[cfg(test)]
pub(crate) type ReadinessLeaf = (String, String, Option<Map<String, Value>>);
pub type ReadinessIndex = BTreeMap<String, ReadinessFormula>;

pub struct ReadinessGraph;

impl ReadinessGraph {
    pub fn post_gate_step(node: &NodeDefinition) -> Option<&str> {
        (node.operation == Operation::HumanTask
            && node.input.get("mode").and_then(Value::as_str) == Some("post"))
        .then(|| {
            node.input
                .get("step")
                .and_then(Value::as_object)
                .and_then(|step| step.get("node_id"))
                .and_then(Value::as_str)
        })
        .flatten()
    }

    pub fn count_trigger_events(expression: &ReadinessFormula) -> usize {
        expression.leaf_count()
    }

    #[cfg(test)]
    pub(crate) fn collect_trigger_events(
        expression: &ReadinessFormula,
        out: &mut Vec<ReadinessLeaf>,
    ) {
        expression.for_each_leaf_with_id(&mut |id, event, predicate| {
            out.push((id.to_string(), event.to_string(), predicate.cloned()));
        });
    }

    pub fn node_refs(expression: &ReadinessFormula) -> Vec<String> {
        let mut refs = Vec::new();
        expression.for_each_leaf(&mut |event, _| {
            if let Some((name, _)) = event
                .strip_prefix("node.")
                .and_then(|rest| rest.rsplit_once('.'))
            {
                refs.push(name.to_string());
            }
        });
        refs
    }

    pub fn index(nodes: &[NodeDefinition], edges: &[Edge]) -> ReadinessIndex {
        let _ = nodes;
        desugar(edges)
    }

    pub fn adjacency(
        nodes: &[NodeDefinition],
        readiness: &ReadinessIndex,
    ) -> HashMap<String, Vec<String>> {
        Self::adjacency_from(nodes.iter(), readiness)
    }

    pub fn adjacency_of_refs(
        nodes: &[&NodeDefinition],
        readiness: &ReadinessIndex,
    ) -> HashMap<String, Vec<String>> {
        Self::adjacency_from(nodes.iter().copied(), readiness)
    }

    fn adjacency_from<'node>(
        nodes: impl IntoIterator<Item = &'node NodeDefinition>,
        readiness: &ReadinessIndex,
    ) -> HashMap<String, Vec<String>> {
        #[cfg(test)]
        instrumentation::record_build();

        let nodes = nodes.into_iter();
        let mut result: HashMap<String, Vec<String>> = HashMap::with_capacity(nodes.size_hint().0);

        for node in nodes {
            if let Some(formula) = readiness.get(&node.id) {
                for source in ReadinessGraph::node_refs(formula) {
                    result.entry(source).or_default().push(node.id.clone());
                }
            }
            if let Some(step) = Self::post_gate_step(node) {
                result
                    .entry(step.to_string())
                    .or_default()
                    .push(node.id.clone());
            }
        }

        result
    }
}

impl ReadinessGraph {
    pub fn reachable_from_entry(
        nodes: &[&NodeDefinition],
        readiness: &ReadinessIndex,
        entry: &[String],
    ) -> BTreeSet<String> {
        let graph = ReadinessGraph::adjacency_of_refs(nodes, readiness);
        ReadinessGraph::reachable_from_node_refs(nodes.iter().copied(), &graph, entry)
            .into_iter()
            .collect()
    }

    pub fn reachable_from_adjacency(
        nodes: &[NodeDefinition],
        graph: &HashMap<String, Vec<String>>,
        entry: &[String],
    ) -> HashSet<String> {
        Self::reachable_from_node_refs(nodes.iter(), graph, entry)
    }

    fn reachable_from_node_refs<'node>(
        nodes: impl IntoIterator<Item = &'node NodeDefinition>,
        graph: &HashMap<String, Vec<String>>,
        entry: &[String],
    ) -> HashSet<String> {
        let known: HashSet<&str> = nodes.into_iter().map(|node| node.id.as_str()).collect();
        let mut queue: VecDeque<&str> = entry
            .iter()
            .filter(|id| known.contains(id.as_str()))
            .map(String::as_str)
            .collect();

        let mut visited = HashSet::with_capacity(known.len());

        while let Some(current) = queue.pop_front() {
            if !visited.insert(current) {
                continue;
            }

            if let Some(neighbors) = graph.get(current) {
                queue.extend(neighbors.iter().map(String::as_str));
            }
        }

        visited.into_iter().map(str::to_owned).collect()
    }

    pub fn detect_cycle(nodes: &[&NodeDefinition], readiness: &ReadinessIndex) -> Option<String> {
        ReadinessGraph::detect_cycle_in_adjacency(&ReadinessGraph::adjacency_of_refs(
            nodes, readiness,
        ))
    }

    pub fn detect_cycle_in_adjacency(graph: &HashMap<String, Vec<String>>) -> Option<String> {
        let mut roots = graph.keys().map(String::as_str).collect::<Vec<_>>();
        roots.sort_unstable();
        let mut state: HashMap<&str, u8> = HashMap::with_capacity(graph.len());
        let mut stack = Vec::with_capacity(graph.len());

        for root in roots {
            if state.get(root).copied().unwrap_or(0) != 0 {
                continue;
            }
            state.insert(root, 1);
            stack.push((root, 0));

            while let Some(&(node, next_child)) = stack.last() {
                let children = graph.get(node).map(Vec::as_slice).unwrap_or(&[]);
                let Some(child) = children.get(next_child) else {
                    state.insert(node, 2);
                    stack.pop();
                    continue;
                };
                let child = child.as_str();
                if let Some(frame) = stack.last_mut() {
                    frame.1 += 1;
                }

                match state.get(child).copied().unwrap_or(0) {
                    1 => return Some(child.to_owned()),
                    2 => {}
                    _ => {
                        state.insert(child, 1);
                        stack.push((child, 0));
                    }
                }
            }
        }

        None
    }
}

#[cfg(test)]
pub(crate) mod instrumentation {
    use std::cell::Cell;

    thread_local! {
        static BUILDS: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn record_build() {
        BUILDS.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn count_builds<T>(body: impl FnOnce() -> T) -> (T, usize) {
        BUILDS.with(|count| count.set(0));
        let value = body();
        (value, BUILDS.with(Cell::get))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::graph::readiness::instrumentation;
    use crate::domain::workflow::{BTreeMap, BTreeSet, HashMap, ReadinessFormula, ReadinessGraph};
    use serde_json::json;

    use crate::domain::node::NodeDefinition;

    fn node(id: &str) -> NodeDefinition {
        NodeDefinition {
            id: id.into(),
            ..NodeDefinition::default()
        }
    }

    fn finished(source: &str) -> ReadinessFormula {
        ReadinessFormula::event_with_id(format!("t-{source}"), format!("node.{source}.finished"))
    }

    #[test]
    fn count_trigger_events_counts_every_leaf_of_the_expression() {
        // Arrange
        let expression = ReadinessFormula::All(vec![
            finished("a"),
            ReadinessFormula::Any(vec![finished("b"), finished("c")]),
        ]);

        // Act
        let count = ReadinessGraph::count_trigger_events(&expression);

        // Assert
        assert_eq!(count, 3);
    }

    #[test]
    fn collect_trigger_events_reports_each_leaf_with_its_id_and_predicate() {
        // Arrange
        let expression = ReadinessFormula::All(vec![
            finished("a").with_match(JsonMap::from_iter([("k".to_string(), json!(1))])),
            finished("b"),
        ]);
        let mut leaves = Vec::new();

        // Act
        ReadinessGraph::collect_trigger_events(&expression, &mut leaves);

        // Assert
        assert_eq!(leaves.len(), 2);
        assert_eq!(leaves[0].0, "t-a");
        assert_eq!(leaves[0].1, "node.a.finished");
        assert!(leaves[0].2.is_some());
        assert!(leaves[1].2.is_none());
    }

    #[test]
    fn node_refs_reads_the_source_node_out_of_every_node_event() {
        // Arrange
        let expression = ReadinessFormula::Any(vec![
            finished("a"),
            ReadinessFormula::event_with_id("t-x", "workflow.started"),
        ]);

        // Act
        let refs = ReadinessGraph::node_refs(&expression);

        // Assert
        assert_eq!(refs, vec!["a".to_string()]);
    }

    #[test]
    fn adjacency_links_every_source_node_to_the_nodes_it_triggers() {
        // Arrange
        let nodes = vec![node("a"), node("b"), node("c")];
        let readiness = BTreeMap::from([
            ("b".to_string(), finished("a")),
            ("c".to_string(), finished("a")),
        ]);

        // Act
        let graph = ReadinessGraph::adjacency(&nodes, &readiness);

        // Assert
        let mut targets = graph.get("a").cloned().unwrap_or_default();
        targets.sort();
        assert_eq!(targets, vec!["b".to_string(), "c".to_string()]);
        assert!(!graph.contains_key("b"));
    }

    #[test]
    fn adjacency_is_built_once_per_call() {
        // Arrange
        let nodes = vec![node("a"), node("b")];
        let readiness = BTreeMap::from([("b".to_string(), finished("a"))]);

        // Act
        let (graph, builds) =
            instrumentation::count_builds(|| ReadinessGraph::adjacency(&nodes, &readiness));

        // Assert
        assert_eq!(builds, 1);
        assert_eq!(graph.len(), 1);
    }

    #[test]
    fn reachable_from_entry_walks_the_graph_from_the_declared_entries() {
        // Arrange
        let a = node("a");
        let b = node("b");
        let c = node("c");
        let orphan = node("orphan");
        let nodes = vec![&a, &b, &c, &orphan];
        let readiness = BTreeMap::from([
            ("b".to_string(), finished("a")),
            ("c".to_string(), finished("b")),
        ]);

        // Act
        let reachable =
            ReadinessGraph::reachable_from_entry(&nodes, &readiness, &["a".to_string()]);

        // Assert
        assert_eq!(
            reachable,
            BTreeSet::from(["a".to_string(), "b".to_string(), "c".to_string()])
        );
    }

    #[test]
    fn reachable_from_entry_ignores_entries_that_are_not_declared_nodes() {
        // Arrange
        let a = node("a");
        let nodes = vec![&a];
        let readiness = BTreeMap::new();

        // Act
        let reachable =
            ReadinessGraph::reachable_from_entry(&nodes, &readiness, &["missing".to_string()]);

        // Assert
        assert!(reachable.is_empty());
    }

    #[test]
    fn reachable_from_adjacency_visits_each_node_once_even_with_a_cycle() {
        // Arrange
        let nodes = vec![node("a"), node("b")];
        let readiness = BTreeMap::from([
            ("a".to_string(), finished("b")),
            ("b".to_string(), finished("a")),
        ]);
        let graph = ReadinessGraph::adjacency(&nodes, &readiness);

        // Act
        let reachable =
            ReadinessGraph::reachable_from_adjacency(&nodes, &graph, &["a".to_string()]);

        // Assert
        assert_eq!(reachable.len(), 2);
    }

    #[test]
    fn detect_cycle_reports_a_node_that_takes_part_in_a_loop() {
        // Arrange
        let a = node("a");
        let b = node("b");
        let nodes = vec![&a, &b];
        let readiness = BTreeMap::from([
            ("a".to_string(), finished("b")),
            ("b".to_string(), finished("a")),
        ]);

        // Act
        let cycle = ReadinessGraph::detect_cycle(&nodes, &readiness);

        // Assert
        assert!(cycle.is_some());
    }

    #[test]
    fn detect_cycle_returns_none_for_an_acyclic_graph() {
        // Arrange
        let a = node("a");
        let b = node("b");
        let nodes = vec![&a, &b];
        let readiness = BTreeMap::from([("b".to_string(), finished("a"))]);

        // Act
        let cycle = ReadinessGraph::detect_cycle(&nodes, &readiness);

        // Assert
        assert!(cycle.is_none());
    }

    #[test]
    fn detect_cycle_in_adjacency_skips_nodes_that_were_already_settled() {
        // Arrange
        let graph = HashMap::from([
            ("a".to_string(), vec!["shared".to_string()]),
            ("b".to_string(), vec!["shared".to_string()]),
            ("shared".to_string(), Vec::new()),
        ]);

        // Act
        let cycle = ReadinessGraph::detect_cycle_in_adjacency(&graph);

        // Assert
        assert!(cycle.is_none());
    }

    #[test]
    fn detect_cycle_in_adjacency_finds_a_self_loop() {
        // Arrange
        let graph = HashMap::from([("a".to_string(), vec!["a".to_string()])]);

        // Act
        let cycle = ReadinessGraph::detect_cycle_in_adjacency(&graph);

        // Assert
        assert_eq!(cycle, Some("a".to_string()));
    }

    #[test]
    fn adjacency_of_refs_matches_owned_adjacency() {
        // Arrange
        let a = node("a");
        let b = node("b");
        let nodes = vec![a.clone(), b.clone()];
        let node_refs = vec![&a, &b];
        let readiness = BTreeMap::from([("b".to_string(), finished("a"))]);

        // Act
        let owned = ReadinessGraph::adjacency(&nodes, &readiness);
        let borrowed = ReadinessGraph::adjacency_of_refs(&node_refs, &readiness);

        // Assert
        assert_eq!(borrowed, owned);
    }

    #[test]
    fn iterative_cycle_detection_matches_the_recursive_reference() {
        // Arrange
        fn legacy_visit(
            node: &str,
            graph: &HashMap<String, Vec<String>>,
            state: &mut HashMap<String, u8>,
        ) -> Option<String> {
            match state.get(node).copied().unwrap_or(0) {
                1 => return Some(node.to_string()),
                2 => return None,
                _ => {}
            }
            state.insert(node.to_string(), 1);
            for child in graph.get(node).into_iter().flatten() {
                if let Some(found) = legacy_visit(child, graph, state) {
                    return Some(found);
                }
            }
            state.insert(node.to_string(), 2);
            None
        }

        fn legacy_detect_cycle(graph: &HashMap<String, Vec<String>>) -> Option<String> {
            let mut state = HashMap::new();
            for node in graph.keys() {
                if state.get(node).copied().unwrap_or(0) == 0
                    && let Some(found) = legacy_visit(node, graph, &mut state)
                {
                    return Some(found);
                }
            }
            None
        }

        let mut random = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next_random = || {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            random
        };

        // Act
        for case in 0..180 {
            let mut graph = (0..12)
                .map(|index| (format!("n{index:02}"), Vec::new()))
                .collect::<HashMap<_, _>>();
            for source in 0..12 {
                for target in (source + 1)..12 {
                    if next_random() % 7 == 0 {
                        graph
                            .get_mut(&format!("n{source:02}"))
                            .expect("source node exists")
                            .push(format!("n{target:02}"));
                    }
                }
            }

            let unique_cycle = case % 3 == 0;
            if unique_cycle {
                let node = format!("n{:02}", next_random() as usize % 12);
                graph.get_mut(&node).expect("cycle node exists").push(node);
            } else if case % 3 == 2 {
                let first = next_random() as usize % 12;
                let mut second = next_random() as usize % 12;
                while second == first {
                    second = next_random() as usize % 12;
                }
                for index in [first, second] {
                    let node = format!("n{index:02}");
                    graph
                        .get_mut(&node)
                        .expect("cycle node exists")
                        .push(node.clone());
                }
            }

            let expected = legacy_detect_cycle(&graph);
            let actual = ReadinessGraph::detect_cycle_in_adjacency(&graph);

            // Assert
            assert_eq!(actual.is_some(), expected.is_some(), "case {case}");
            if unique_cycle {
                assert_eq!(actual, expected, "case {case}");
            }
        }
    }

    #[test]
    fn iterative_cycle_detection_handles_the_maximum_node_depth() {
        // Arrange
        let graph = (0..8_192)
            .map(|index| {
                let children = if index + 1 < 8_192 {
                    vec![format!("n{:04}", index + 1)]
                } else {
                    Vec::new()
                };
                (format!("n{index:04}"), children)
            })
            .collect::<HashMap<_, _>>();

        // Act
        let cycle = ReadinessGraph::detect_cycle_in_adjacency(&graph);

        // Assert
        assert!(cycle.is_none());
    }

    #[test]
    fn cycle_detection_selects_the_lexicographically_first_cycle() {
        // Arrange
        let graph = HashMap::from([
            ("z".to_string(), vec!["z".to_string()]),
            ("a".to_string(), vec!["a".to_string()]),
        ]);

        // Act
        let cycle = ReadinessGraph::detect_cycle_in_adjacency(&graph);

        // Assert
        assert_eq!(cycle, Some("a".to_string()));
    }
}
