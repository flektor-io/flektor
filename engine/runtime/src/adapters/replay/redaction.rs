use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::adapters::replay::{JsonPatch, PatchOperation, ReplayEvent, ReplayState};
use crate::domain::utils::JsonMap;

pub(super) const DEFAULT_REDACTED_VALUE: &str = "••••";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayRedactionPolicy {
    #[serde(default)]
    pub field_names: BTreeSet<String>,
    #[serde(default)]
    pub paths: BTreeSet<String>,
    #[serde(default = "default_redacted_value")]
    pub replacement: String,
}

fn default_redacted_value() -> String {
    DEFAULT_REDACTED_VALUE.into()
}

impl Default for ReplayRedactionPolicy {
    fn default() -> Self {
        Self {
            field_names: [
                "authorization",
                "access_token",
                "refresh_token",
                "token",
                "id_token",
                "client_secret",
                "secret",
                "password",
                "api_key",
                "x-api-key",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
            paths: BTreeSet::new(),
            replacement: default_redacted_value(),
        }
    }
}

impl ReplayRedactionPolicy {
    pub fn with_field_name(mut self, field: impl Into<String>) -> Self {
        self.field_names.insert(field.into().to_ascii_lowercase());
        self
    }

    pub fn with_path(mut self, path: impl Into<String>) -> Self {
        self.paths.insert(path.into());
        self
    }

    pub fn redact_state(&self, state: &ReplayState) -> ReplayState {
        ReplayState {
            status: state.status.clone(),
            variables: self.redact_object(&state.variables, ""),
            state: self.redact_object(&state.state, ""),
            nodes: state
                .nodes
                .iter()
                .map(|(name, value)| (name.clone(), self.redact_value(value, name)))
                .collect(),
            metadata: self.redact_object(&state.metadata, ""),
        }
    }

    pub fn redact_event(&self, event: &ReplayEvent) -> ReplayEvent {
        let mut redacted = event.clone();
        // Replay consumers can inspect either patch direction, so scrub both
        // old and new values as well as the event result.
        redacted.forward = self.redact_patch(&event.forward);
        redacted.inverse = self.redact_patch(&event.inverse);
        redacted.result = self.redact_value(&event.result, "result");
        redacted
    }

    pub fn redact_patch(&self, patch: &JsonPatch) -> JsonPatch {
        JsonPatch {
            operations: patch
                .operations
                .iter()
                .map(|operation| match operation {
                    PatchOperation::Add { path, value } => PatchOperation::Add {
                        path: path.clone(),
                        value: self.redact_patch_value(path, value),
                    },
                    PatchOperation::Remove { path, value } => PatchOperation::Remove {
                        path: path.clone(),
                        value: self.redact_patch_value(path, value),
                    },
                    PatchOperation::Replace { path, old, value } => PatchOperation::Replace {
                        path: path.clone(),
                        old: self.redact_patch_value(path, old),
                        value: self.redact_patch_value(path, value),
                    },
                })
                .collect(),
        }
    }

    fn redact_patch_value(&self, path: &str, value: &Value) -> Value {
        let field = path
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .replace("~1", "/")
            .replace("~0", "~");
        if self.is_sensitive(&field, path) {
            Value::String(self.replacement.clone())
        } else {
            self.redact_value(value, path)
        }
    }

    fn redact_object(&self, object: &JsonMap, path: &str) -> JsonMap {
        object
            .iter()
            .map(|(key, value)| {
                let child_path = join_dot_path(path, key);
                let value = if self.is_sensitive(key, &child_path) {
                    Value::String(self.replacement.clone())
                } else {
                    self.redact_value(value, &child_path)
                };
                (key.clone(), value)
            })
            .collect()
    }

    fn redact_value(&self, value: &Value, path: &str) -> Value {
        if let Some(blob) = sanitized_blob_metadata(value) {
            return blob;
        }
        match value {
            Value::Object(object) => Value::Object(self.redact_object(object, path)),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        self.redact_value(item, &join_dot_path(path, &index.to_string()))
                    })
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    fn is_sensitive(&self, field: &str, path: &str) -> bool {
        self.field_names
            .iter()
            .any(|name| name.eq_ignore_ascii_case(field))
            || self.paths.iter().any(|candidate| candidate == path)
    }
}

fn join_dot_path(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.into()
    } else {
        format!("{parent}.{child}")
    }
}

fn sanitized_blob_metadata(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    if object.get("__flektor_blob__") != Some(&Value::Bool(true)) {
        return None;
    }
    let mut metadata = JsonMap::new();
    metadata.insert("__flektor_blob__".into(), Value::Bool(true));
    for key in [
        "hash",
        "size",
        "content_type",
        "contentType",
        "schema_version",
    ] {
        if let Some(value) = object.get(key) {
            let output_key = match key {
                "content_type" => "contentType",
                "schema_version" => "schemaVersion",
                other => other,
            };
            metadata.insert(output_key.into(), value.clone());
        }
    }
    metadata.insert("redacted".into(), Value::Bool(true));
    Some(Value::Object(metadata))
}

#[cfg(test)]
mod tests {
    use crate::adapters::replay::redaction::ReplayRedactionPolicy;
    use crate::adapters::replay::{
        JsonPatch, PatchOperation, ReplayEvent, ReplayExecutionRef, ReplayState,
    };
    use std::collections::BTreeSet;

    fn event_with_patch(patch: JsonPatch) -> ReplayEvent {
        ReplayEvent {
            event_schema_version: 1,
            sequence: 0,
            transition_id: "transition".into(),
            execution: ReplayExecutionRef {
                execution_id: "execution".into(),
                run_id: "run".into(),
            },
            generation: 1,
            node: None,
            kind: "test".into(),
            at: "now".into(),
            before_hash: "before".into(),
            after_hash: "after".into(),
            forward: patch.clone(),
            inverse: patch,
            result: serde_json::json!({"token": "result-secret"}),
            diagnostics: Vec::new(),
            cause: None,
            error: None,
        }
    }

    #[test]
    fn redaction_builders_cover_fields_paths_arrays_and_blob_metadata() {
        // Arrange
        let policy = ReplayRedactionPolicy::default()
            .with_field_name("CustomSecret")
            .with_path("exact");
        let state = ReplayState {
            variables: serde_json::json!({
                "CUSTOMSECRET": "custom-secret",
                "items": [{"token": "array-secret"}],
                "blob": {
                    "__flektor_blob__": true,
                    "hash": "sha256:test",
                    "size": 42,
                    "content_type": "application/json",
                    "schema_version": 1,
                    "location": "private://object"
                }
            })
            .as_object()
            .unwrap()
            .clone(),
            metadata: serde_json::json!({
                "exact": "path-secret",
                "safe": "visible"
            })
            .as_object()
            .unwrap()
            .clone(),
            ..ReplayState::default()
        };

        // Act
        let redacted = policy.redact_state(&state);

        // Assert
        assert_eq!(redacted.variables["CUSTOMSECRET"], "••••");
        assert_eq!(redacted.variables["items"][0]["token"], "••••");
        assert_eq!(redacted.variables["blob"]["__flektor_blob__"], true);
        assert_eq!(
            redacted.variables["blob"]["contentType"],
            "application/json"
        );
        assert_eq!(redacted.variables["blob"]["schemaVersion"], 1);
        assert_eq!(redacted.variables["blob"]["redacted"], true);
        assert!(redacted.variables["blob"].get("location").is_none());
        assert_eq!(redacted.metadata["exact"], "••••");
        assert_eq!(redacted.metadata["safe"], "visible");
    }

    #[test]
    fn redaction_applies_custom_paths_and_all_patch_operation_variants() {
        // Arrange
        let policy = ReplayRedactionPolicy {
            field_names: BTreeSet::from(["secret".into(), "token".into()]),
            paths: BTreeSet::from(["nested.visible".into()]),
            replacement: "MASKED".into(),
        };
        let patch = JsonPatch {
            operations: vec![
                PatchOperation::Add {
                    path: "/secret".into(),
                    value: "added-secret".into(),
                },
                PatchOperation::Remove {
                    path: "/safe".into(),
                    value: serde_json::json!({"nested": true}),
                },
                PatchOperation::Replace {
                    path: "/nested/value".into(),
                    old: serde_json::json!({"inner": "old"}),
                    value: serde_json::json!({"inner": "new"}),
                },
            ],
        };
        let event = event_with_patch(patch.clone());

        // Act
        let redacted_patch = policy.redact_patch(&patch);
        let redacted_event = policy.redact_event(&event);

        // Assert
        assert_eq!(redacted_patch.operations.len(), 3);
        assert_eq!(
            redacted_patch.operations[0],
            PatchOperation::Add {
                path: "/secret".into(),
                value: "MASKED".into(),
            }
        );
        assert_eq!(
            redacted_patch.operations[1],
            PatchOperation::Remove {
                path: "/safe".into(),
                value: serde_json::json!({"nested": true}),
            }
        );
        assert_eq!(
            redacted_patch.operations[2],
            PatchOperation::Replace {
                path: "/nested/value".into(),
                old: serde_json::json!({"inner": "old"}),
                value: serde_json::json!({"inner": "new"}),
            }
        );
        assert_eq!(redacted_event.result["token"], "MASKED");
        assert_eq!(redacted_event.forward, redacted_patch);
        assert_eq!(redacted_event.inverse, redacted_patch);
    }
}
