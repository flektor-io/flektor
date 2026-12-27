use serde_json::Value;

use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeCacheContract, NodeDefinition};

use std::collections::{BTreeSet, HashMap};

pub struct CacheContractValidator;

impl CacheContractValidator {
    pub fn collect(out: &mut IssueCollector, nodes: &[NodeDefinition]) {
        let mut generation_keys: HashMap<&str, Vec<&str>> = HashMap::new();

        for (index, node) in nodes.iter().enumerate() {
            Self::collect_cache_contract_node_issues(out, index, node, &mut generation_keys);
        }

        for (key, names) in generation_keys {
            if names.len() > 1 {
                let names_formatted = names.join(", ");
                out.warning(
                "cache.generationKey",
                "shared_generation_key",
                format!(
                    "generationKey \"{key}\" is shared by nodes [{names_formatted}]: invalidating one soft target will affect the others"
                ),
            );
            }
        }
    }

    fn collect_cache_contract_node_issues<'a>(
        out: &mut IssueCollector,
        index: usize,
        node: &'a NodeDefinition,
        generation_keys: &mut HashMap<&'a str, Vec<&'a str>>,
    ) {
        let Some(contract) = &node.cache else {
            return;
        };

        if contract.has_mode("generation") {
            Self::collect_generation_issues(out, index, node, contract, generation_keys);
        }

        if !contract.default_effect.is_empty()
            && !matches!(
                contract.default_effect.trim(),
                s if s.eq_ignore_ascii_case("soft")
                   || s.eq_ignore_ascii_case("hard")
                   || s.eq_ignore_ascii_case("both")
            )
        {
            out.error(
                format!("nodes[{index}].cache.defaultEffect"),
                "invalid_default_effect",
                "defaultEffect must be soft, hard or both",
            );
        }
    }

    fn collect_generation_issues<'a>(
        out: &mut IssueCollector,
        index: usize,
        node: &'a NodeDefinition,
        contract: &'a NodeCacheContract,
        generation_keys: &mut HashMap<&'a str, Vec<&'a str>>,
    ) {
        if contract.generation_key.is_empty() {
            out.error(
                format!("nodes[{index}].cache.generationKey"),
                "required",
                "generationKey is required when modes includes \"generation\"",
            );
        } else {
            generation_keys
                .entry(contract.generation_key.as_str())
                .or_default()
                .push(node.id.as_str());
        }

        let raw_op = node
            .input
            .get("operation")
            .and_then(Value::as_str)
            .map_or("", str::trim);

        let is_get_or_set = raw_op.is_empty()
            || raw_op.eq_ignore_ascii_case("GET")
            || raw_op.eq_ignore_ascii_case("SET");

        let effective_key = contract.identity.as_ref().or_else(|| node.input.get("key"));

        if is_get_or_set
            && !Self::expression_contains_ref(
                effective_key.unwrap_or(&Value::Null),
                "@execution.cache_generation",
            )
        {
            let key_path = if contract.identity.is_some() {
                format!("nodes[{index}].cache.identity")
            } else {
                format!("nodes[{index}].input.key")
            };

            let op_label = if raw_op.is_empty() { "GET" } else { raw_op };
            out.error(
            key_path,
            "cache_generation_required",
            format!(
                "cache {op_label} key must include @execution.cache_generation when modes includes \"generation\""
            ),
        );
        }
    }

    pub(super) fn collect_scoped_cache_input_issues(
        out: &mut IssueCollector,
        nodes: &[NodeDefinition],
        selected: &BTreeSet<String>,
    ) {
        for (index, node) in nodes.iter().enumerate() {
            if !selected.contains(&node.id) {
                continue;
            }
            Self::collect_scoped_generation_issue(out, index, node);
        }
    }

    fn collect_scoped_generation_issue(
        out: &mut IssueCollector,
        index: usize,
        node: &NodeDefinition,
    ) {
        let Some(contract) = &node.cache else {
            return;
        };
        if !contract.has_mode("generation") {
            return;
        }
        let operation = node
            .input
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        let operation = if operation.is_empty() {
            "GET".to_string()
        } else {
            operation
        };
        let effective_key = contract.identity.as_ref().or_else(|| node.input.get("key"));
        let key_path = if contract.identity.is_some() {
            format!("nodes[{index}].cache.identity")
        } else {
            format!("nodes[{index}].input.key")
        };
        if (operation == "GET" || operation == "SET")
            && !Self::expression_contains_ref(
                effective_key.unwrap_or(&Value::Null),
                "@execution.cache_generation",
            )
        {
            out.error(
            key_path,
            "cache_generation_required",
            format!(
                "cache {operation} key must include @execution.cache_generation when modes includes \"generation\""
            ),
        );
        }
    }

    fn expression_contains_ref(value: &Value, needle: &str) -> bool {
        match value {
            Value::String(text) => text.contains(needle),
            Value::Object(object) => object
                .values()
                .any(|child| Self::expression_contains_ref(child, needle)),
            Value::Array(items) => items
                .iter()
                .any(|child| Self::expression_contains_ref(child, needle)),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{Severity, ValidationIssue};
    use crate::domain::node::NodeCacheContract;
    use crate::domain::node::NodeDefinition;
    use crate::domain::workflow::WorkflowDocument;
    use crate::validate::cache_contract::{CacheContractValidator, IssueCollector};

    use serde_json::json;

    fn cache_node(name: &str, cache: NodeCacheContract) -> NodeDefinition {
        NodeDefinition {
            id: name.into(),
            cache: Some(cache),
            ..Default::default()
        }
    }

    fn collect(nodes: &[NodeDefinition]) -> Vec<ValidationIssue> {
        let mut out = IssueCollector::new();
        CacheContractValidator::collect(&mut out, nodes);
        out.into_issues()
    }

    fn codes(issues: &[ValidationIssue]) -> Vec<&str> {
        issues.iter().map(|issue| issue.code.as_str()).collect()
    }

    #[test]
    fn cache_block_round_trips_through_the_ast() {
        // Arrange
        let json = r#"{
            "api_version": "1.0.0",
            "workflow": { "id": "cache-wf", "entry": ["WriteCache"] },
            "nodes": [{
                "id": "WriteCache",
                "operation": "mapping",
                "input": { "operation": "SET", "key": "demo:user:@context.userId" },
                "cache": {
                    "label": "user-cache",
                    "store": "redis",
                    "identity": { "$concat": ["user:", "@context.userId"] },
                    "prefix": "user:",
                    "hashFrom": "key",
                    "inputFields": ["userId"],
                    "generationKey": "users",
                    "modes": ["generation"],
                    "defaultEffect": "hard",
                    "indexMembers": true
                }
            }]
        }"#;
        let document = WorkflowDocument::from_json_str(json).expect("parse");
        let serialized = serde_json::to_string(&document).expect("serialize");
        // Act
        let re_parsed = WorkflowDocument::from_json_str(&serialized).expect("re-parse");
        // Assert
        assert_eq!(document, re_parsed);
    }

    #[test]
    fn generation_mode_requires_key_and_reference() {
        // Arrange
        let node = cache_node(
            "Cache",
            NodeCacheContract {
                modes: vec!["generation".into()],
                input_fields: vec![],
                ..Default::default()
            },
        );
        let mut node = node;
        node.input = json!({"operation": "GET", "key": "static-key"})
            .as_object()
            .cloned()
            .unwrap_or_default();
        let issues = collect(&[node]);
        let mut found = codes(&issues);
        // Act
        found.sort_unstable();
        // Assert
        assert!(found.contains(&"required"));
        assert!(found.contains(&"cache_generation_required"));
    }

    #[test]
    fn valid_generation_contract_passes() {
        // Arrange
        let mut node = cache_node(
            "Cache",
            NodeCacheContract {
                generation_key: "users".into(),
                modes: vec!["generation".into()],
                ..Default::default()
            },
        );
        // Act
        node.input = json!({
            "operation": "SET",
            "key": { "$concat": ["users:", "@execution.cache_generation", ":", "@event.id"] }
        })
        .as_object()
        .cloned()
        .unwrap_or_default();
        // Assert
        assert!(collect(&[node]).is_empty());
    }

    #[test]
    fn generation_reference_in_identity_passes() {
        // Arrange
        let node = cache_node(
            "Cache",
            NodeCacheContract {
                identity: Some(json!({
                    "$concat": ["users:", "@execution.cache_generation", ":", "@event.id"]
                })),
                generation_key: "users".into(),
                modes: vec!["generation".into()],
                ..Default::default()
            },
        );
        // Act
        let issues = collect(&[node]);
        // Assert
        assert!(issues.is_empty());
    }

    #[test]
    fn shared_generation_key_is_a_warning() {
        // Arrange
        let cache = |name: &str, input: serde_json::Value| {
            let mut node = cache_node(
                name,
                NodeCacheContract {
                    generation_key: "shared".into(),
                    modes: vec!["generation".into()],
                    ..Default::default()
                },
            );
            node.input = input.as_object().cloned().unwrap_or_default();
            node
        };
        // Act
        let issues = collect(&[
            cache(
                "A",
                json!({"operation": "GET", "key": "@execution.cache_generation"}),
            ),
            cache(
                "B",
                json!({"operation": "GET", "key": "@execution.cache_generation"}),
            ),
        ]);
        // Assert
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, "shared_generation_key");
        assert_eq!(issues[0].severity, Severity::Warning);
    }

    #[test]
    fn invalid_default_effect_is_flagged() {
        // Arrange
        let node = cache_node(
            "Cache",
            NodeCacheContract {
                default_effect: "sideways".into(),
                ..Default::default()
            },
        );
        // Act
        let issues = collect(&[node]);
        // Assert
        assert_eq!(issues[0].code, "invalid_default_effect");
    }

    #[test]
    fn nodes_without_a_cache_contract_are_ignored() {
        // Arrange
        let node = NodeDefinition {
            id: "NoCache".into(),
            ..Default::default()
        };
        // Act
        // Assert
        assert!(collect(&[node]).is_empty());
    }

    #[test]
    fn a_valid_generation_pipeline_has_no_contract_issues() {
        // Arrange
        let node = cache_node(
            "cache",
            NodeCacheContract {
                identity: Some(json!(["orders:", "@execution.cache_generation"])),
                generation_key: "orders".into(),
                modes: vec!["generation".into()],
                ..Default::default()
            },
        );
        // Act
        let issues = collect(&[node]);
        // Assert
        assert!(issues.is_empty(), "unexpected contract issues: {issues:?}");
    }
}
