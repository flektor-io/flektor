use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::domain::node::NodeDefinition;
use crate::domain::workflow::WorkflowDocument;

const NON_SEMANTIC_WORKFLOW_FIELDS: [&str; 1] = ["name"];

pub struct DocumentHash;

impl DocumentHash {
    pub fn definition_hash(document: &WorkflowDocument) -> Result<String, serde_json::Error> {
        Ok(hex::encode(Sha256::digest(
            DocumentHash::canonical_definition_bytes(document)?,
        )))
    }

    pub fn canonical_definition_bytes(
        document: &WorkflowDocument,
    ) -> Result<Vec<u8>, serde_json::Error> {
        // Definition bytes retain authoring identity, while semantic
        // fingerprints below deliberately remove descriptive and derived
        // fields. Any change here can invalidate artifact and registry hashes.
        let value = DocumentHash::canonical_document_value(document, false)?;
        serde_json::to_vec(&value)
    }

    pub fn semantic_fingerprint(document: &WorkflowDocument) -> Result<String, serde_json::Error> {
        DocumentHash::canonical_digest(&DocumentHash::canonical_document_value(document, true)?)
    }

    pub fn node_fingerprint(node: &NodeDefinition) -> Result<String, serde_json::Error> {
        let mut value = serde_json::to_value(node)?;
        DocumentHash::remove_trigger_ids(&mut value);
        if let Some(node) = value.as_object_mut() {
            node.remove("metrics");
        }
        DocumentHash::canonical_digest(&DocumentHash::canonicalize_semantic_value(
            DocumentHash::canonicalize_value(value),
        ))
    }

    pub(crate) fn canonical_document_value(
        document: &WorkflowDocument,
        semantic: bool,
    ) -> Result<Value, serde_json::Error> {
        let mut value = serde_json::to_value(document)?;
        DocumentHash::remove_trigger_ids(&mut value);
        if semantic && let Some(workflow) = value.get_mut("workflow").and_then(Value::as_object_mut)
        {
            for field in NON_SEMANTIC_WORKFLOW_FIELDS {
                workflow.remove(field);
            }
            workflow.remove("store_policy");
            // The canonical representation historically includes an absent policy as null.
            workflow.insert("metrics_policy".into(), Value::Null);
        }
        if semantic && let Some(nodes) = value.get_mut("nodes").and_then(Value::as_array_mut) {
            for node in nodes {
                if let Some(node) = node.as_object_mut() {
                    node.remove("metrics");
                }
            }
        }
        let value = DocumentHash::canonicalize_value(value);
        if semantic {
            Ok(DocumentHash::canonicalize_semantic_value(value))
        } else {
            Ok(value)
        }
    }

    pub(crate) fn canonicalize_value(value: Value) -> Value {
        match value {
            Value::Object(object) => {
                // serde_json preserves insertion order, so sort object keys
                // before recursion to make equivalent maps hash identically.
                let mut entries = object.into_iter().collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.cmp(&right.0));
                let mut canonical = serde_json::Map::new();
                for (key, child) in entries {
                    canonical.insert(key, DocumentHash::canonicalize_value(child));
                }
                Value::Object(canonical)
            }
            Value::Array(values) => Value::Array(
                values
                    .into_iter()
                    .map(DocumentHash::canonicalize_value)
                    .collect(),
            ),
            primitive => primitive,
        }
    }

    fn canonicalize_semantic_value(value: Value) -> Value {
        match value {
            Value::Object(object) => {
                let mut canonical = serde_json::Map::new();
                for (key, child) in object {
                    let child = DocumentHash::canonicalize_semantic_value(child);
                    let child = if matches!(key.as_str(), "required" | "enum") {
                        DocumentHash::canonicalize_set(child)
                    } else {
                        child
                    };
                    canonical.insert(key, child);
                }
                Value::Object(canonical)
            }
            Value::Array(values) => Value::Array(
                values
                    .into_iter()
                    .map(DocumentHash::canonicalize_semantic_value)
                    .collect(),
            ),
            primitive => primitive,
        }
    }

    fn canonicalize_set(value: Value) -> Value {
        let Value::Array(mut values) = value else {
            return value;
        };
        values.sort_by_cached_key(|value| serde_json::to_string(value).unwrap_or_default());
        Value::Array(values)
    }

    fn canonical_digest(value: &Value) -> Result<String, serde_json::Error> {
        let encoded = serde_json::to_vec(value)?;
        Ok(hex::encode(Sha256::digest(encoded)))
    }

    fn remove_trigger_ids(value: &mut Value) {
        match value {
            Value::Object(map) => {
                if map.contains_key("event") {
                    map.remove("id");
                }
                for child in map.values_mut() {
                    DocumentHash::remove_trigger_ids(child);
                }
            }
            Value::Array(items) => {
                for item in items {
                    DocumentHash::remove_trigger_ids(item);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{DocumentHash, Value, WorkflowDocument};
    use proptest::prelude::{any, prop_assert_eq, proptest};
    use proptest::test_runner::Config as ProptestConfig;
    use serde_json::{json, to_string};

    fn document(name: &str, input: &Value) -> WorkflowDocument {
        WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "reuse", "name": name, "event_schema": {"type": "object"}, "entry": ["Work"]},
            "nodes": [{
                "id": "Work",
                "operation": "mapping",
                "input": input
            }]
        }))
    }

    fn document_with_raw_input(input: &str) -> WorkflowDocument {
        let source = format!(
            r#"{{"api_version":"1.0.0","workflow":{{"id":"reuse","name":"stable","event_schema":{{"type":"object"}},"entry":["Work"]}},"nodes":[{{"id":"Work","operation":"mapping","input":{input}}}]}}"#
        );
        WorkflowDocument::from_json_str(&source).expect("ordered workflow JSON parses")
    }

    #[test]
    fn canonicalize_set_cached_keys_match_the_reference_order() {
        let values = json!([
            {"b": [2, 1], "a": true},
            "text",
            {"a": true, "b": [2, 1]},
            1,
            1.0,
            null,
            "text"
        ]);
        let Value::Array(mut expected) = values.clone() else {
            panic!("fixture is an array");
        };
        expected.sort_by_key(|value| to_string(value).unwrap_or_default());

        let actual = DocumentHash::canonicalize_set(values);

        assert_eq!(actual, Value::Array(expected));
    }

    #[test]
    fn the_semantic_fingerprint_ignores_names_and_derived_readiness_ids() {
        // Arrange
        let first = document("first", &json!({"a": 1}));
        let second = document("second", &json!({"a": 1}));

        // Act
        let left = DocumentHash::semantic_fingerprint(&first).expect("fingerprint");
        let right = DocumentHash::semantic_fingerprint(&second).expect("fingerprint");

        // Assert
        assert_eq!(left, right);
    }

    #[test]
    fn the_semantic_fingerprint_ignores_the_descriptive_title() {
        // Arrange
        let before = document("Invoice collection", &json!({"values": {"ok": true}}));
        let after = document("Invoice collection (v2)", &json!({"values": {"ok": true}}));

        // Act

        assert_eq!(
            DocumentHash::semantic_fingerprint(&before).unwrap(),
            DocumentHash::semantic_fingerprint(&after).unwrap(),
            "title is not executable and cannot invalidate a result"
        );

        // Assert
        assert_ne!(
            DocumentHash::definition_hash(&before).unwrap(),
            DocumentHash::definition_hash(&after).unwrap(),
            "the document hash distinguishes the revision"
        );
    }

    #[test]
    fn empty_workflow_policies_keep_legacy_definition_hashes() {
        let legacy = document("stable", &json!({"value": 1}));
        let mut explicit_empty = serde_json::to_value(&legacy).expect("legacy document serializes");
        explicit_empty["workflow"]["policies"] = json!({});
        let explicit_empty = WorkflowDocument::from_test_value(&explicit_empty);

        assert_eq!(
            DocumentHash::definition_hash(&legacy).expect("legacy hash"),
            DocumentHash::definition_hash(&explicit_empty).expect("empty policy hash")
        );
        assert!(
            serde_json::to_value(&legacy).expect("legacy document serializes")["workflow"]
                .get("policies")
                .is_none()
        );
    }

    #[test]
    fn the_semantic_fingerprint_changes_with_an_executable_field() {
        // Arrange
        let before = document("Cobro", &json!({"values": {"ok": true}}));
        let after = document("Cobro", &json!({"values": {"ok": false}}));

        // Act
        let before_fingerprint = DocumentHash::semantic_fingerprint(&before).expect("fingerprint");
        let after_fingerprint = DocumentHash::semantic_fingerprint(&after).expect("fingerprint");

        // Assert
        assert_ne!(before_fingerprint, after_fingerprint);
    }

    #[test]
    fn the_node_fingerprint_separates_input_from_identity() {
        // Arrange
        let before = document("Cobro", &json!({"values": {"ok": true}}));
        let after = document("Cobro", &json!({"values": {"ok": false}}));

        let first = DocumentHash::node_fingerprint(&before.nodes[0]).unwrap();

        // Act
        let second = DocumentHash::node_fingerprint(&after.nodes[0]).unwrap();

        // Assert
        assert_ne!(first, second);
        assert_eq!(
            first,
            DocumentHash::node_fingerprint(&before.nodes[0]).unwrap()
        );
    }

    #[test]
    fn metric_policy_changes_definition_but_not_execution_fingerprints() {
        let before = document_with_raw_input(r#"{"value":1}"#);
        let mut after = before.clone();
        after.workflow.metrics_policy = Some(Default::default());
        after.nodes[0].metrics = Some(Default::default());
        assert_ne!(
            DocumentHash::definition_hash(&before).unwrap(),
            DocumentHash::definition_hash(&after).unwrap()
        );
        assert_eq!(
            DocumentHash::semantic_fingerprint(&before).unwrap(),
            DocumentHash::semantic_fingerprint(&after).unwrap()
        );
        assert_eq!(
            DocumentHash::node_fingerprint(&before.nodes[0]).unwrap(),
            DocumentHash::node_fingerprint(&after.nodes[0]).unwrap()
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn canonical_digests_ignore_object_key_order_and_whitespace(
            number in any::<i64>(),
            enabled in any::<bool>(),
        ) {
            let first = document_with_raw_input(&format!(
                r#"{{"number":{number},"enabled":{enabled}}}"#
            ));
            let reordered = document_with_raw_input(&format!(
                r#"{{ "enabled" : {enabled}, "number" : {number} }}"#
            ));

            prop_assert_eq!(
                DocumentHash::definition_hash(&first).expect("first definition hash"),
                DocumentHash::definition_hash(&reordered).expect("reordered definition hash")
            );
            prop_assert_eq!(
                DocumentHash::semantic_fingerprint(&first).expect("first semantic fingerprint"),
                DocumentHash::semantic_fingerprint(&reordered)
                    .expect("reordered semantic fingerprint")
            );
        }
    }
}
