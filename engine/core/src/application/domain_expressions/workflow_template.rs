use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::mem::take as MemTake;

use super::consts::WorkflowConstResolution;
use super::node_template::NodeTemplateExpressionExpansion;
use crate::domain::error::ValidationIssue;
use crate::domain::node::{NodeDefinition, NodeTemplate};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    DepthError, LimitMode, LimitSet, SchemaLimits, SchemaValidator, WorkflowDocument,
};

const MAX_NODE_TEMPLATES: usize = 256;

pub trait WorkflowTemplateExpansion {
    fn expand_templates(&self, limits: &LimitSet)
    -> Result<WorkflowDocument, Vec<ValidationIssue>>;
}

impl WorkflowTemplateExpansion for WorkflowDocument {
    fn expand_templates(
        &self,
        limits: &LimitSet,
    ) -> Result<WorkflowDocument, Vec<ValidationIssue>> {
        NodeTemplateExpander::expand_templates(self.clone(), limits)
    }
}

struct NodeTemplateExpander;

impl NodeTemplateExpander {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: template schema compiled."
    )]
    fn expand_node_template(
        node: &mut NodeDefinition,
        index: usize,
        templates: &BTreeMap<String, NodeTemplate>,
        compiled: &HashMap<&str, SchemaValidator>,
        consts: &JsonMap,
    ) -> Result<(), ValidationIssue> {
        let Some(template_name) = node.template.as_deref() else {
            return Ok(());
        };

        let Some(template) = templates.get(template_name) else {
            return Err(ValidationIssue::error(
                format!("nodes[{index}].template"),
                "unknown_node_template",
                format!("node template {template_name:?} is not declared"),
            ));
        };

        if node.type_declared {
            return Err(ValidationIssue::error(
                format!("nodes[{index}].type"),
                "template_type_conflict",
                "an node instance cannot declare `type` together with `template`",
            ));
        }

        if !node.input.is_empty() {
            return Err(ValidationIssue::error(
                format!("nodes[{index}].input"),
                "template_input_must_use_with",
                "an node instance passes template parameters through `with`, not `input`",
            ));
        }

        let with_val = Value::Object(MemTake(&mut node.with));
        let canonical = match compiled
            .get(template_name)
            .expect("template schema compiled")
            .coerce_and_validate(&with_val)
        {
            Ok(value) => value,
            Err(violation) => {
                return Err(ValidationIssue::error(
                    format!("nodes[{index}].with{}", violation.pointer),
                    "node_template_input_invalid",
                    format!("template {template_name:?}: {}", violation.detail),
                ));
            }
        };

        let mut result = match template
            .template
            .expand(node.id.clone(), &canonical, consts)
        {
            Ok(result) => result,
            Err(error) => {
                return Err(ValidationIssue::error(
                    format!("nodes[{index}]"),
                    "node_template_expansion_failed",
                    format!("template {template_name:?}: {error}"),
                ));
            }
        };

        result.output_schema = node
            .output_schema
            .take()
            .or_else(|| template.output_schema.clone());
        result.cache = node.cache.take();

        *node = result;
        Ok(())
    }

    fn expand_templates(
        mut document: WorkflowDocument,
        limits: &LimitSet,
    ) -> Result<WorkflowDocument, Vec<ValidationIssue>> {
        if document.node_templates.is_empty() {
            return Ok(document);
        }

        let mut issues = Vec::new();

        NodeTemplateExpander::check_template_count(&document, &mut issues);

        let consts = match document.resolve_consts(limits) {
            Ok(consts) => consts,
            Err(const_issues) => {
                issues.extend(const_issues);
                return Err(issues);
            }
        };

        let compiled =
            NodeTemplateExpander::compile_templates(&document.node_templates, &mut issues);

        if !issues.is_empty() {
            return Err(issues);
        }

        for (index, node) in document.nodes.iter_mut().enumerate() {
            if let Err(issue) = NodeTemplateExpander::expand_node_template(
                node,
                index,
                &document.node_templates,
                &compiled,
                consts.as_map(),
            ) {
                issues.push(issue);
            }
        }

        if !issues.is_empty() {
            return Err(issues);
        }

        document.node_templates.clear();

        if limits.mode == LimitMode::Enforce {
            NodeTemplateExpander::enforce_document_limits(&document, limits)?;
        }

        Ok(document)
    }

    fn check_template_count(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        if document.node_templates.len() > MAX_NODE_TEMPLATES {
            issues.push(ValidationIssue::error(
                "node_templates",
                "too_many_node_templates",
                format!(
                    "document declares {} templates, over the {MAX_NODE_TEMPLATES} limit",
                    document.node_templates.len()
                ),
            ));
        }
    }

    fn compile_templates<'a>(
        templates: &'a BTreeMap<String, NodeTemplate>,
        issues: &mut Vec<ValidationIssue>,
    ) -> HashMap<&'a str, SchemaValidator> {
        let mut compiled = HashMap::with_capacity(templates.len());
        for (name, template) in templates {
            match SchemaValidator::compile(&template.input_schema, SchemaLimits::default()) {
                Ok(validator) => {
                    compiled.insert(name.as_str(), validator);
                }
                Err(schema_issues) => {
                    issues.extend(schema_issues.into_iter().map(|mut issue| {
                        issue.path = format!("node_templates.{name}.{}", issue.path);
                        issue
                    }));
                }
            }
        }
        compiled
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: documents are serializable; JSON values are serializable."
    )]
    fn enforce_document_limits(
        document: &WorkflowDocument,
        limits: &LimitSet,
    ) -> Result<(), Vec<ValidationIssue>> {
        let value = serde_json::to_value(document).expect("documents are serializable");
        let bytes = serde_json::to_vec(&value).expect("JSON values are serializable");

        if bytes.len() > limits.document_bytes {
            return Err(vec![ValidationIssue::error(
                "nodes",
                "expanded_document_too_large",
                format!("expanded document exceeds {} bytes", limits.document_bytes),
            )]);
        }

        if let Err(error) = DepthError::guard_depth_with(&value, limits.max_depth) {
            return Err(vec![ValidationIssue::error(
                "nodes",
                "expanded_document_too_deep",
                error.to_string(),
            )]);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_NODE_TEMPLATES, WorkflowTemplateExpansion};
    use crate::domain::node::{NodeDefinition, NodeTemplate, Operation, TemplateBody};
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::{ConstEntry, Edge, Endpoint};
    use crate::domain::workflow::{LimitMode, LimitSet, WorkflowDocument};

    fn template(input: JsonMap) -> NodeTemplate {
        NodeTemplate {
            description: String::new(),
            template: TemplateBody {
                operation: Operation::Mapping,
                input,
                policies: Default::default(),
                preconditions: Vec::new(),
            },
            input_schema: JsonMap::from_iter([(String::from("type"), serde_json::json!("object"))]),
            output_schema: None,
        }
    }

    fn document_with(node: NodeDefinition) -> WorkflowDocument {
        let mut document = WorkflowDocument::default();
        document
            .node_templates
            .insert("mapping".into(), template(JsonMap::new()));
        document.nodes.push(node);
        document
    }

    #[test]
    fn an_expanded_document_within_the_limits_is_accepted() {
        // Arrange
        let document = document_with(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        let limits = LimitSet::default().with_mode(LimitMode::Enforce);

        // Act
        let expanded = document.expand_templates(&limits).expect("expands");

        // Assert
        assert!(expanded.node_templates.is_empty());
        assert_eq!(expanded.nodes[0].operation, Operation::Mapping);
    }

    #[test]
    fn template_parameters_that_break_the_schema_are_reported() {
        // Arrange
        let mut document = document_with(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            with: JsonMap::from_iter([(String::from("count"), serde_json::json!("many"))]),
            ..NodeDefinition::default()
        });
        document.node_templates.insert(
            "mapping".into(),
            NodeTemplate {
                input_schema: JsonMap::from_iter([
                    (String::from("type"), serde_json::json!("object")),
                    (
                        String::from("properties"),
                        serde_json::json!({"count": {"type": "integer"}}),
                    ),
                ]),
                ..template(JsonMap::new())
            },
        );

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("invalid parameters");

        // Assert
        assert_eq!(issues[0].code, "node_template_input_invalid");
    }

    #[test]
    fn a_document_without_templates_is_returned_untouched() {
        // Arrange
        let document = WorkflowDocument::default();

        // Act
        let expanded = document
            .clone()
            .expand_templates(&LimitSet::default())
            .expect("expands");

        // Assert
        assert_eq!(expanded, document);
    }

    #[test]
    fn a_node_without_a_template_reference_is_left_alone() {
        // Arrange
        let document = document_with(NodeDefinition {
            id: "plain".into(),
            ..NodeDefinition::default()
        });

        // Act
        let expanded = document
            .expand_templates(&LimitSet::default())
            .expect("expands");

        // Assert
        assert_eq!(expanded.nodes[0].id, "plain");
        assert!(expanded.node_templates.is_empty());
    }

    #[test]
    fn a_node_that_declares_a_type_together_with_a_template_is_rejected() {
        // Arrange
        let mut document = document_with(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        document.nodes[0].type_declared = true;

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("conflict");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "template_type_conflict")
        );
    }

    #[test]
    fn a_node_that_passes_input_instead_of_with_is_rejected() {
        // Arrange
        let document = document_with(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            input: JsonMap::from_iter([(String::from("a"), serde_json::json!(1))]),
            ..NodeDefinition::default()
        });

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("conflict");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "template_input_must_use_with")
        );
    }

    #[test]
    fn a_template_whose_input_schema_does_not_compile_is_reported_with_its_path() {
        // Arrange
        let mut document = WorkflowDocument::default();
        let mut broken = template(JsonMap::new());
        broken.input_schema =
            JsonMap::from_iter([(String::from("type"), serde_json::json!("nope"))]);
        document.node_templates.insert("mapping".into(), broken);
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("invalid schema");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.path.starts_with("node_templates.mapping."))
        );
    }

    #[test]
    fn a_document_over_the_template_limit_is_rejected() {
        // Arrange
        let mut document = WorkflowDocument::default();
        for index in 0..=MAX_NODE_TEMPLATES {
            document
                .node_templates
                .insert(format!("t{index}"), template(JsonMap::new()));
        }

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("over the limit");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "too_many_node_templates")
        );
    }

    #[test]
    fn constants_that_do_not_resolve_stop_the_expansion() {
        // Arrange
        let mut document = document_with(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        document
            .consts
            .push(ConstEntry(serde_json::Map::from_iter([(
                String::from("bad"),
                serde_json::json!("@consts.nope"),
            )])));

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("bad constants");

        // Assert
        assert!(!issues.is_empty());
    }

    #[test]
    fn a_template_body_that_references_an_unknown_parameter_is_reported() {
        // Arrange
        let mut document = WorkflowDocument::default();
        document.node_templates.insert(
            "mapping".into(),
            template(JsonMap::from_iter([(
                String::from("region"),
                serde_json::json!("@with.missing"),
            )])),
        );
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });

        // Act
        let issues = document
            .expand_templates(&LimitSet::default())
            .expect_err("expansion fails");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "node_template_expansion_failed")
        );
    }

    #[test]
    fn an_expanded_document_over_the_byte_limit_is_rejected_when_enforcing() {
        // Arrange
        let mut document = WorkflowDocument::default();
        document.node_templates.insert(
            "mapping".into(),
            template(JsonMap::from_iter([(
                String::from("padding"),
                serde_json::json!("x".repeat(4_096)),
            )])),
        );
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        let limits = LimitSet {
            document_bytes: 64,
            mode: LimitMode::Enforce,
            ..LimitSet::default()
        };

        // Act
        let issues = document.expand_templates(&limits).expect_err("too large");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "expanded_document_too_large")
        );
    }

    #[test]
    fn an_expanded_document_deeper_than_the_limit_is_rejected_when_enforcing() {
        // Arrange
        let mut document = WorkflowDocument::default();
        document.node_templates.insert(
            "mapping".into(),
            template(JsonMap::from_iter([(
                String::from("nested"),
                serde_json::json!({"a": {"b": {"c": 1}}}),
            )])),
        );
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        let limits = LimitSet {
            max_depth: 2,
            mode: LimitMode::Enforce,
            ..LimitSet::default()
        };

        // Act
        let issues = document.expand_templates(&limits).expect_err("too deep");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "expanded_document_too_deep")
        );
    }

    #[test]
    fn the_expanded_node_keeps_the_authored_edges_schema_and_cache() {
        // Arrange
        let mut document = WorkflowDocument::default();
        let mut with_schema = template(JsonMap::new());
        with_schema.output_schema = Some(JsonMap::from_iter([(
            String::from("type"),
            serde_json::json!("object"),
        )]));
        document
            .node_templates
            .insert("mapping".into(), with_schema);
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            ..NodeDefinition::default()
        });
        document.edges.push(Edge {
            from: Endpoint::node("source"),
            to: Endpoint::node("mapped"),
            on: None,
            when: None,
            error: None,
        });

        // Act
        let expanded = document
            .expand_templates(&LimitSet::default())
            .expect("expands");

        // Assert
        assert_eq!(expanded.edges.len(), 1);
        assert!(expanded.nodes[0].output_schema.is_some());
    }

    #[test]
    fn workflow_template_expansion_replaces_instances_and_clears_templates() {
        // Arrange
        let template = NodeTemplate {
            description: String::new(),
            template: TemplateBody {
                operation: Operation::Mapping,
                input: JsonMap::from_iter([(
                    String::from("region"),
                    serde_json::json!("@with.region"),
                )]),
                policies: Default::default(),
                preconditions: Vec::new(),
            },
            input_schema: JsonMap::from_iter([(String::from("type"), serde_json::json!("object"))]),
            output_schema: None,
        };
        let mut document = WorkflowDocument::default();
        document.node_templates.insert("mapping".into(), template);
        document.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            with: JsonMap::from_iter([(String::from("region"), serde_json::json!("ar"))]),
            ..NodeDefinition::default()
        });

        // Act
        let expanded = document.expand_templates(&LimitSet::default()).unwrap();

        // Assert
        assert!(expanded.node_templates.is_empty());
        assert_eq!(expanded.nodes[0].operation, Operation::Mapping);
        assert_eq!(expanded.nodes[0].input["region"], "ar");
    }

    #[test]
    fn workflow_template_expansion_reports_unknown_templates_and_invalid_inputs() {
        // Arrange
        let mut unknown = WorkflowDocument::default();
        unknown.node_templates.insert(
            "declared".into(),
            NodeTemplate {
                description: String::new(),
                template: TemplateBody {
                    operation: Operation::Mapping,
                    input: JsonMap::new(),
                    policies: Default::default(),
                    preconditions: Vec::new(),
                },
                input_schema: JsonMap::from_iter([(
                    String::from("type"),
                    serde_json::json!("object"),
                )]),
                output_schema: None,
            },
        );
        unknown.nodes.push(NodeDefinition {
            id: "missing".into(),
            template: Some("missing".into()),
            ..NodeDefinition::default()
        });
        let mut invalid = WorkflowDocument::default();
        invalid.node_templates.insert(
            "mapping".into(),
            NodeTemplate {
                description: String::new(),
                template: TemplateBody {
                    operation: Operation::Mapping,
                    input: JsonMap::new(),
                    policies: Default::default(),
                    preconditions: Vec::new(),
                },
                input_schema: JsonMap::from_iter([(
                    String::from("type"),
                    serde_json::json!("object"),
                )]),
                output_schema: None,
            },
        );
        invalid.nodes.push(NodeDefinition {
            id: "mapped".into(),
            template: Some("mapping".into()),
            input: JsonMap::from_iter([(String::from("invalid"), serde_json::json!(true))]),
            ..NodeDefinition::default()
        });

        // Act
        let unknown_issues = unknown.expand_templates(&LimitSet::default()).unwrap_err();
        let invalid_issues = invalid.expand_templates(&LimitSet::default()).unwrap_err();

        // Assert
        assert!(
            unknown_issues
                .iter()
                .any(|issue| issue.code == "unknown_node_template")
        );
        assert!(
            invalid_issues
                .iter()
                .any(|issue| issue.code == "template_input_must_use_with")
        );
    }
}
