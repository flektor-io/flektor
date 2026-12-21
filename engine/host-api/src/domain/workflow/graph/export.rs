use std::collections::BTreeMap;
use std::fmt::{Result as FmtResult, Write};

use crate::domain::node::{NodeDefinition, ReadinessFormula};
use crate::domain::workflow::graph::ROOT_NODE;
use crate::domain::workflow::{WorkflowDocument, desugar};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Direction {
    #[default]
    TopDown,
    LeftRight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExportOptions {
    pub show_retries: bool,
    pub show_compensation: bool,
    pub show_timeouts: bool,
    pub direction: Direction,
}

impl Default for ExportOptions {
    fn default() -> Self {
        Self {
            show_retries: true,
            show_compensation: true,
            show_timeouts: false,
            direction: Direction::TopDown,
        }
    }
}

impl WorkflowDocument {
    pub fn to_mermaid(&self) -> String {
        self.to_mermaid_with(&ExportOptions::default())
    }

    pub fn to_dot(&self) -> String {
        self.to_dot_with(&ExportOptions::default())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: String never rejects writes."
    )]
    pub fn to_mermaid_with(&self, options: &ExportOptions) -> String {
        let mut output = String::new();
        self.write_mermaid_with(&mut output, options)
            .expect("String never rejects writes");
        output
    }

    pub fn write_mermaid_with<W: Write>(
        &self,
        output: &mut W,
        options: &ExportOptions,
    ) -> FmtResult {
        let graph = ExportGraph::new(self, *options);
        write!(output, "flowchart ")?;
        write!(
            output,
            "{}",
            match options.direction {
                Direction::TopDown => "TD\n",
                Direction::LeftRight => "LR\n",
            }
        )?;

        writeln!(output, "  entry((workflow.entry))")?;
        for node in &graph.nodes {
            let shape = if node.response {
                format!("[[{}]]", ExportOptions::mermaid_label(&node.label))
            } else if node.compensation {
                format!("[/{}/]", ExportOptions::mermaid_label(&node.label))
            } else {
                format!("[{}]", ExportOptions::mermaid_label(&node.label))
            };
            writeln!(output, "  {}{}", node.id, shape)?;
        }
        for join in &graph.joins {
            writeln!(
                output,
                "  {}{{{{{}}}}}",
                join.id,
                ExportOptions::mermaid_label(&join.label)
            )?;
        }
        for edge in &graph.edges {
            let arrow = if edge.dashed { "-.->" } else { "-->" };
            if edge.label.is_empty() {
                writeln!(output, "  {} {} {}", edge.source, arrow, edge.target)?;
            } else {
                writeln!(
                    output,
                    "  {} {}|{}| {}",
                    edge.source,
                    arrow,
                    ExportOptions::mermaid_label(&edge.label),
                    edge.target
                )?;
            }
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: String never rejects writes."
    )]
    pub fn to_dot_with(&self, options: &ExportOptions) -> String {
        let mut output = String::new();
        self.write_dot_with(&mut output, options)
            .expect("String never rejects writes");
        output
    }

    pub fn write_dot_with<W: Write>(&self, output: &mut W, options: &ExportOptions) -> FmtResult {
        let graph = ExportGraph::new(self, *options);
        writeln!(output, "digraph workflow {{")?;
        writeln!(
            output,
            "  rankdir={};",
            match options.direction {
                Direction::TopDown => "TB",
                Direction::LeftRight => "LR",
            }
        )?;
        writeln!(output, "  entry [shape=circle, label=\"workflow.entry\"];")?;
        for node in &graph.nodes {
            writeln!(
                output,
                "  {} [{}];",
                node.id,
                ExportOptions::node_attributes(node).join(", ")
            )?;
        }
        for join in &graph.joins {
            writeln!(
                output,
                "  {} [shape=diamond, label=\"{}\"];",
                join.id,
                ExportOptions::dot_escape(&join.label)
            )?;
        }
        for edge in &graph.edges {
            let attributes = ExportOptions::edge_attributes(edge);
            if attributes.is_empty() {
                writeln!(output, "  {} -> {};", edge.source, edge.target)?;
            } else {
                writeln!(
                    output,
                    "  {} -> {} [{}];",
                    edge.source,
                    edge.target,
                    attributes.join(", ")
                )?;
            }
        }
        writeln!(output, "}}")
    }
}

#[derive(Debug)]
struct Node {
    id: String,
    label: String,
    response: bool,
    compensation: bool,
}

#[derive(Debug)]
struct Join {
    id: String,
    label: String,
}

#[derive(Debug)]
struct Edge {
    source: String,
    target: String,
    label: String,
    dashed: bool,
    red: bool,
    dotted: bool,
}

struct ExportGraph {
    nodes: Vec<Node>,
    joins: Vec<Join>,
    edges: Vec<Edge>,
    ids: BTreeMap<String, String>,
    next_join: usize,
}

impl ExportGraph {
    fn new(document: &WorkflowDocument, options: ExportOptions) -> Self {
        let mut graph = Self {
            nodes: Vec::new(),
            joins: Vec::new(),
            edges: Vec::new(),
            ids: BTreeMap::new(),
            next_join: 0,
        };
        let readiness = desugar(&document.edges);
        for (index, node) in document.nodes.iter().enumerate() {
            let id = format!("a{index}");
            graph.ids.insert(node.id.clone(), id.clone());
            graph.nodes.push(Node {
                id,
                label: ExportOptions::node_label(node, options),
                response: document.workflow.response_node.as_deref() == Some(&node.id),
                compensation: false,
            });
        }

        for node in &document.nodes {
            if let Some(formula) = readiness.get(&node.id) {
                graph.render_trigger(formula, &node.id, 0, None);
            }
            if options.show_compensation
                && let Some(compensation) = node.policies.compensate_with.as_deref()
                && graph.ids.contains_key(compensation)
            {
                if let Some(node) = graph
                    .nodes
                    .iter_mut()
                    .find(|node| node.id == graph.ids[compensation])
                {
                    node.compensation = true;
                }
                graph.edges.push(Edge {
                    source: graph.ids[&node.id].clone(),
                    target: graph.ids[compensation].clone(),
                    label: "compensate_with".into(),
                    dashed: true,
                    red: false,
                    dotted: false,
                });
            }
        }
        graph
    }

    fn render_trigger(
        &mut self,
        expression: &ReadinessFormula,
        target: &str,
        depth: usize,
        inherited_label: Option<&str>,
    ) -> String {
        match expression {
            ReadinessFormula::Event { event, .. } => {
                let (source, status) = ExportOptions::event_source(event);
                let source = source
                    .strip_prefix("a:")
                    .and_then(|name| self.ids.get(name))
                    .cloned()
                    .unwrap_or(source);
                let mut label = inherited_label.unwrap_or_default().to_string();
                if !label.is_empty() {
                    label.push(':');
                }
                if !(source == "start" && event.starts_with("node..")) {
                    label.push_str(event);
                }
                self.edges.push(Edge {
                    source,
                    target: self
                        .ids
                        .get(target)
                        .cloned()
                        .unwrap_or_else(|| target.into()),
                    label,
                    dashed: false,
                    red: status == "failed",
                    dotted: inherited_label == Some("any"),
                });
                target.into()
            }
            ReadinessFormula::All(children) => self.render_boolean(children, target, depth, "all"),
            ReadinessFormula::Any(children) => self.render_boolean(children, target, depth, "any"),
        }
    }

    fn render_boolean(
        &mut self,
        children: &[ReadinessFormula],
        target: &str,
        depth: usize,
        operator: &str,
    ) -> String {
        if depth == 0 {
            for child in children {
                self.render_trigger(child, target, depth + 1, Some(operator));
            }
            return target.into();
        }
        self.render_nested_slice(children, target, operator)
    }

    fn render_nested_slice(
        &mut self,
        children: &[ReadinessFormula],
        target: &str,
        operator: &str,
    ) -> String {
        let id = self.new_join(operator);
        for child in children {
            self.render_trigger(child, &id, 2, Some(operator));
        }
        self.edges.push(Edge {
            source: id.clone(),
            target: self
                .ids
                .get(target)
                .cloned()
                .unwrap_or_else(|| target.into()),
            label: operator.into(),
            dashed: false,
            red: false,
            dotted: operator == "any",
        });
        id
    }

    fn new_join(&mut self, operator: &str) -> String {
        let id = format!("join{}", self.next_join);
        self.next_join += 1;
        self.joins.push(Join {
            id: id.clone(),
            label: operator.into(),
        });
        id
    }
}

impl ExportOptions {
    fn node_attributes(node: &Node) -> Vec<String> {
        let mut attributes = vec![format!(
            "label=\"{}\"",
            ExportOptions::dot_escape(&node.label)
        )];
        if node.response {
            attributes.push("peripheries=2".into());
        }
        if node.compensation {
            attributes.push("style=dashed".into());
        }
        attributes.push("shape=box".into());
        attributes
    }

    fn edge_attributes(edge: &Edge) -> Vec<String> {
        let mut attributes = Vec::new();
        if !edge.label.is_empty() {
            attributes.push(format!(
                "label=\"{}\"",
                ExportOptions::dot_escape(&edge.label)
            ));
        }
        if edge.dashed {
            attributes.push("style=dashed".into());
            attributes.push("color=orange".into());
        } else if edge.red {
            attributes.push("color=red".into());
        } else if edge.dotted {
            attributes.push("style=dotted".into());
        }
        attributes
    }

    fn node_label(node: &NodeDefinition, options: ExportOptions) -> String {
        let mut label = format!("{}\\n{}", node.id, node.operation);
        if options.show_retries
            && let Some(retries) = &node.policies.retries
            && retries.max_attempts > 1
        {
            let _ = write!(label, "\\n⟳{}", retries.max_attempts);
        }
        if options.show_timeouts
            && let Some(timeout) = node.policies.timeout
        {
            let _ = write!(label, "\\n⏱{timeout}ms");
        }
        label
    }

    fn event_source(event: &str) -> (String, String) {
        if event == ROOT_NODE {
            return ("entry".into(), "started".into());
        }
        let mut parts = event.split('.');
        if parts.next() == Some("node") {
            let node = parts.next().unwrap_or_default();
            let status = parts.next().unwrap_or_default();
            if node.is_empty() {
                return ("start".into(), String::new());
            }
            if node == ROOT_NODE {
                return ("entry".into(), status.into());
            }
            return (format!("a:{node}"), status.into());
        }
        ("start".into(), String::new())
    }

    fn mermaid_label(value: &str) -> String {
        value.replace('"', "&quot;").replace('|', "&#124;")
    }

    fn dot_escape(value: &str) -> String {
        value.replace('\\', "\\\\").replace('"', "\\\"")
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::Endpoint;
    use crate::domain::workflow::{Direction, ExportOptions, ROOT_NODE, WorkflowDocument, Write};
    use std::fmt::Error as FmtError;
    use std::fmt::Result as FmtResult;

    fn document(json: &str) -> WorkflowDocument {
        WorkflowDocument::from_test_value(&serde_json::from_str(json).expect("json"))
    }

    fn linear() -> WorkflowDocument {
        document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING"},
                    {"id": "finish", "operation": "END"}
                ],
                "edges": [{"from": "start", "to": "finish"}]
            }"#,
        )
    }

    struct LimitedWriter {
        remaining: usize,
    }

    impl Write for LimitedWriter {
        fn write_str(&mut self, _text: &str) -> FmtResult {
            if self.remaining == 0 {
                return Err(FmtError);
            }
            self.remaining -= 1;
            Ok(())
        }
    }

    fn joined() -> WorkflowDocument {
        document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING"},
                    {"id": "other", "operation": "MAPPING"},
                    {"id": "finish", "operation": "END"}
                ],
                "edges": [{"from": {"all": [{"any": ["start", "other"]}, "start"]}, "to": "finish"}]
            }"#,
        )
    }

    #[test]
    fn a_join_that_gathers_another_join_points_at_it_directly() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING"},
                    {"id": "other", "operation": "MAPPING"},
                    {"id": "finish", "operation": "END"}
                ],
                "edges": [{"from": {"all": [{"any": [{"all": ["start", "other"]}, {"node": "start", "on": "failed"}]}, "other"]}, "to": "finish"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();

        // Assert
        assert!(mermaid.contains("join1 -->|all| join0"));
    }

    #[test]
    fn an_edge_without_a_status_is_drawn_without_a_label() {
        // Arrange
        let mut document = linear();
        document.edges[0].from = Endpoint::node("");

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("start --> a1"));
        assert!(dot.contains("start -> a1;"));
    }

    #[test]
    fn a_writer_that_refuses_a_write_stops_both_exports() {
        // Arrange
        let document = joined();
        let options = ExportOptions::default();
        let budgets = 0..64;

        // Act
        let mermaid_failures = budgets
            .clone()
            .filter(|remaining| {
                document
                    .write_mermaid_with(
                        &mut LimitedWriter {
                            remaining: *remaining,
                        },
                        &options,
                    )
                    .is_err()
            })
            .count();
        let dot_failures = budgets
            .filter(|remaining| {
                document
                    .write_dot_with(
                        &mut LimitedWriter {
                            remaining: *remaining,
                        },
                        &options,
                    )
                    .is_err()
            })
            .count();

        // Assert
        assert!((1..64).contains(&mermaid_failures));
        assert!((1..64).contains(&dot_failures));
    }

    #[test]
    fn a_join_is_drawn_between_the_nodes_it_gathers() {
        // Arrange
        let document = joined();

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("join0{{any}}"));
        assert!(dot.contains("join0 [shape=diamond, label=\"any\"];"));
    }

    #[test]
    fn a_trigger_on_the_graph_root_is_drawn_from_the_entry_node() {
        // Arrange
        let mut document = linear();
        document.edges[0].from = Endpoint::node(ROOT_NODE);

        // Act
        let mermaid = document.to_mermaid();

        // Assert
        assert!(mermaid.contains("entry -->"));
    }

    #[test]
    fn the_default_export_options_show_retries_and_compensation() {
        // Arrange
        let options = ExportOptions::default();

        // Act
        let direction = options.direction;

        // Assert
        assert!(options.show_retries);
        assert!(options.show_compensation);
        assert!(!options.show_timeouts);
        assert_eq!(direction, Direction::TopDown);
        assert_eq!(Direction::default(), Direction::TopDown);
    }

    #[test]
    fn the_default_exports_render_a_top_down_flowchart_and_a_digraph() {
        // Arrange
        let document = linear();

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.starts_with("flowchart TD"));
        assert!(mermaid.contains("entry((workflow.entry))"));
        assert!(dot.starts_with("digraph workflow {"));
        assert!(dot.contains("rankdir="));
    }

    #[test]
    fn a_response_node_is_drawn_with_its_own_shape_in_both_formats() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "response_node": "finish", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING"},
                    {"id": "finish", "operation": "END"}
                ],
                "edges": [{"from": "start", "to": "finish"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("[["));
        assert!(dot.contains("peripheries=2"));
    }

    #[test]
    fn a_compensation_edge_is_drawn_when_the_option_is_on() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING", "policies": {"compensate_with": "undo"}},
                    {"id": "undo", "operation": "MAPPING"}
                ]
            }"#,
        );
        let hidden = ExportOptions {
            show_compensation: false,
            ..ExportOptions::default()
        };

        // Act
        let with_compensation = document.to_mermaid();
        let without = document.to_mermaid_with(&hidden);
        let dot = document.to_dot();

        // Assert
        assert!(with_compensation.contains("compensate_with"));
        assert!(!without.contains("compensate_with"));
        assert!(dot.contains("style=dashed"));
        assert!(dot.contains("color=orange"));
    }

    #[test]
    fn a_compensation_target_that_is_not_declared_is_ignored() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING", "policies": {"compensate_with": "missing"}}
                ]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();

        // Assert
        assert!(!mermaid.contains("compensate_with"));
    }

    #[test]
    fn a_boolean_trigger_at_the_root_fans_its_children_into_the_target() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["a"]},
                "nodes": [
                    {"id": "a", "operation": "MAPPING"},
                    {"id": "b", "operation": "MAPPING"},
                    {"id": "c", "operation": "MAPPING"}
                ],
                "edges": [{"from": {"all": ["a", "b"]}, "to": "c"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();

        // Assert
        assert!(mermaid.contains("all:node.a.succeeded"));
        assert!(mermaid.contains("all:node.b.succeeded"));
        assert!(!mermaid.contains("join0"));
    }

    #[test]
    fn a_nested_boolean_trigger_creates_a_join_node() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["a"]},
                "nodes": [
                    {"id": "a", "operation": "MAPPING"},
                    {"id": "b", "operation": "MAPPING"},
                    {"id": "c", "operation": "MAPPING"}
                ],
                "edges": [{"from": {"all": [{"any": ["a", "b"]}]}, "to": "c"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("join0"));
        assert!(mermaid.contains("|any|"));
        assert!(dot.contains("style=dotted"));
    }

    #[test]
    fn a_failure_edge_is_drawn_in_red_in_the_dot_export() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["a"]},
                "nodes": [
                    {"id": "a", "operation": "MAPPING"},
                    {"id": "b", "operation": "MAPPING"}
                ],
                "edges": [{"from": "a", "to": "b", "on": "failed"}]
            }"#,
        );

        // Act
        let dot = document.to_dot();

        // Assert
        assert!(dot.contains("color=red"));
    }

    #[test]
    fn a_root_edge_is_drawn_from_the_entry_source() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["a"]},
                "nodes": [{"id": "a", "operation": "MAPPING"}],
                "edges": [{"from": "__root__", "to": "a"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();

        // Assert
        assert!(mermaid.contains("entry -->"));
    }

    #[test]
    fn the_node_label_shows_the_retry_and_timeout_annotations_when_enabled() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["a"]},
                "nodes": [
                    {
                        "id": "a",
                        "operation": "MAPPING",
                        "policies": {"timeout": 500, "retries": {"max_attempts": 3, "backoff_ms": 10}}
                    }
                ]
            }"#,
        );
        let annotated = ExportOptions {
            show_timeouts: true,
            ..ExportOptions::default()
        };
        let plain = ExportOptions {
            show_retries: false,
            ..ExportOptions::default()
        };

        // Act
        let with_annotations = document.to_mermaid_with(&annotated);
        let without = document.to_mermaid_with(&plain);

        // Assert
        assert!(with_annotations.contains("⟳3"));
        assert!(with_annotations.contains("⏱500ms"));
        assert!(!without.contains("⟳"));
    }

    #[test]
    fn labels_are_escaped_for_each_format() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&serde_json::json!({
            "workflow": {"id": "orders", "entry": ["quote\"pipe|node"]},
            "nodes": [{"id": "quote\"pipe|node", "operation": "mapping"}]
        }));

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("&quot;"));
        assert!(mermaid.contains("&#124;"));
        assert!(dot.contains("\\\""));
    }

    #[test]
    fn writing_into_a_buffer_produces_the_same_output_as_the_string_helpers() {
        // Arrange
        let document = linear();
        let options = ExportOptions::default();
        let mut mermaid = String::new();
        let mut dot = String::new();

        // Act
        document
            .write_mermaid_with(&mut mermaid, &options)
            .expect("writes");
        document.write_dot_with(&mut dot, &options).expect("writes");

        // Assert
        assert_eq!(mermaid, document.to_mermaid());
        assert_eq!(dot, document.to_dot());
    }

    #[test]
    fn workflow_exports_include_direction_nodes_edges_and_escaped_labels() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "name": "Orders", "response_node": "finish", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "MAPPING"},
                    {"id": "finish", "operation": "END", "respond": true}
                ],
                "edges": [{"from": "start", "to": "finish"}]
            }"#,
        );
        let options = ExportOptions {
            direction: Direction::LeftRight,
            show_retries: false,
            show_compensation: false,
            show_timeouts: false,
        };

        // Act
        let mermaid = document.to_mermaid_with(&options);
        let dot = document.to_dot_with(&options);

        // Assert
        assert!(mermaid.starts_with("flowchart LR"));
        assert!(mermaid.contains("entry((workflow.entry))"));
        assert!(mermaid.contains("a0["));
        assert!(mermaid.contains("a0 -->|node.start.succeeded| a1"));
        assert!(dot.contains("rankdir=LR;"));
        assert!(dot.contains("a1 ["));
        assert!(dot.contains("peripheries=2"));
        assert!(dot.contains("a0 -> a1 [label=\"node.start.succeeded\"]"));
    }

    #[test]
    fn workflow_exports_render_boolean_triggers_and_compensation_edges() {
        // Arrange
        let document = document(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "name": "Orders", "entry": ["first"]},
                "nodes": [
                    {"id": "first", "operation": "MAPPING", "policies": {"compensate_with": "other"}},
                    {"id": "other", "operation": "END"}
                ],
                "edges": [{"from": "other", "to": "first", "on": "failed"}]
            }"#,
        );

        // Act
        let mermaid = document.to_mermaid();
        let dot = document.to_dot();

        // Assert
        assert!(mermaid.contains("compensate_with"));
        assert!(mermaid.contains("-.->"));
        assert!(dot.contains("style=dashed"));
    }
}
