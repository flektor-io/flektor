use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, NodeFailure};
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::DecodeIssue;
use crate::domain::utils::JsonMap;
use crate::operators::config::PatchConfig;
use crate::operators::executors::ExecutorSupport;
use async_trait::async_trait;
use serde_json::{Map, Value};
use thiserror::Error;

const MAX_OPS: usize = 128;
const MAX_DEPTH: usize = 32;
const MAX_OUTPUT_BYTES: usize = 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Error)]
enum JsonPatchError {
    #[error("JSON Pointer must start with `/`")]
    PointerMustStartWithSlash,
    #[error("root has no parent")]
    RootHasNoParent,
    #[error("JSON Pointer parent does not exist")]
    ParentDoesNotExist,
    #[error("JSON Pointer parent is not a container")]
    ParentIsNotContainer,
    #[error("array index is invalid")]
    InvalidArrayIndex,
    #[error("array index is out of bounds")]
    ArrayIndexOutOfBounds,
    #[error("JSON Pointer target does not exist")]
    TargetDoesNotExist,
    #[error("too many patch operations")]
    TooManyOperations,
    #[error("patch operation must be an object")]
    OperationMustBeObject,
    #[error("patch operation requires op")]
    OperationRequired,
    #[error("patch operation requires path")]
    PathRequired,
    #[error("patch path exceeds maximum depth")]
    PathTooDeep,
    #[error("add requires value")]
    AddValueRequired,
    #[error("remove cannot target the document root")]
    RemoveRoot,
    #[error("replace target does not exist")]
    ReplaceTargetDoesNotExist,
    #[error("replace requires value")]
    ReplaceValueRequired,
    #[error("test requires value")]
    TestValueRequired,
    #[error("test operation failed")]
    TestFailed,
    #[error("{operation} requires from")]
    FromRequired { operation: String },
    #[error("from target does not exist")]
    FromTargetDoesNotExist,
    #[error("unsupported patch operation {operation}")]
    UnsupportedOperation { operation: String },
}

pub struct Patch {
    spec: NodeDefinition,
}

impl Patch {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("PATCH", input),
        }
    }
}

fn patch_error(code: &str, message: impl Into<String>) -> Error {
    Error::Classified(Box::new(NodeFailure::from_operation(code, message)))
}

fn pointer(path: &str) -> Result<Vec<String>, JsonPatchError> {
    if path.is_empty() {
        return Ok(Vec::new());
    }
    if !path.starts_with('/') {
        return Err(JsonPatchError::PointerMustStartWithSlash);
    }
    Ok(path[1..]
        .split('/')
        .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
        .collect())
}

fn lookup<'a>(value: &'a Value, segments: &[String]) -> Option<&'a Value> {
    let mut current = value;
    for segment in segments {
        current = match current {
            Value::Object(object) => object.get(segment)?,
            Value::Array(array) => array.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current)
}

fn parent_mut<'a>(
    value: &'a mut Value,
    segments: &[String],
) -> Result<(&'a mut Value, String), JsonPatchError> {
    if segments.is_empty() {
        return Err(JsonPatchError::RootHasNoParent);
    }
    let (parent, key) = segments.split_at(segments.len() - 1);
    let mut current = value;
    for segment in parent {
        current = match current {
            Value::Object(object) => object
                .get_mut(segment)
                .ok_or(JsonPatchError::ParentDoesNotExist)?,
            Value::Array(array) => array
                .get_mut(
                    segment
                        .parse::<usize>()
                        .map_err(|_| JsonPatchError::InvalidArrayIndex)?,
                )
                .ok_or(JsonPatchError::ParentDoesNotExist)?,
            _ => return Err(JsonPatchError::ParentIsNotContainer),
        };
    }
    Ok((current, key[0].clone()))
}

fn add(value: &mut Value, segments: &[String], item: Value) -> Result<(), JsonPatchError> {
    if segments.is_empty() {
        *value = item;
        return Ok(());
    }
    let (parent, key) = parent_mut(value, segments)?;
    match parent {
        Value::Object(object) => {
            object.insert(key, item);
            Ok(())
        }
        Value::Array(array) if key == "-" => {
            array.push(item);
            Ok(())
        }
        Value::Array(array) => {
            let index = key
                .parse::<usize>()
                .map_err(|_| JsonPatchError::InvalidArrayIndex)?;
            if index > array.len() {
                return Err(JsonPatchError::ArrayIndexOutOfBounds);
            }
            array.insert(index, item);
            Ok(())
        }
        _ => Err(JsonPatchError::ParentIsNotContainer),
    }
}

fn remove(value: &mut Value, segments: &[String]) -> Result<Value, JsonPatchError> {
    let (parent, key) = parent_mut(value, segments)?;
    match parent {
        Value::Object(object) => object
            .remove(&key)
            .ok_or(JsonPatchError::TargetDoesNotExist),
        Value::Array(array) => {
            let index = key
                .parse::<usize>()
                .map_err(|_| JsonPatchError::InvalidArrayIndex)?;
            if index >= array.len() {
                return Err(JsonPatchError::ArrayIndexOutOfBounds);
            }
            Ok(array.remove(index))
        }
        _ => Err(JsonPatchError::ParentIsNotContainer),
    }
}

fn apply_json_patch(mut target: Value, operations: &[Value]) -> Result<Value, JsonPatchError> {
    if operations.len() > MAX_OPS {
        return Err(JsonPatchError::TooManyOperations);
    }
    for operation in operations {
        let object = operation
            .as_object()
            .ok_or(JsonPatchError::OperationMustBeObject)?;
        let name = object
            .get("op")
            .and_then(Value::as_str)
            .ok_or(JsonPatchError::OperationRequired)?;
        let path = object
            .get("path")
            .and_then(Value::as_str)
            .ok_or(JsonPatchError::PathRequired)?;
        let segments = pointer(path)?;
        if segments.len() > MAX_DEPTH {
            return Err(JsonPatchError::PathTooDeep);
        }
        match name {
            "add" => add(
                &mut target,
                &segments,
                object
                    .get("value")
                    .cloned()
                    .ok_or(JsonPatchError::AddValueRequired)?,
            )?,
            "remove" => {
                if segments.is_empty() {
                    return Err(JsonPatchError::RemoveRoot);
                }
                remove(&mut target, &segments)?;
            }
            "replace" => {
                if segments.is_empty() {
                    target = object
                        .get("value")
                        .cloned()
                        .ok_or(JsonPatchError::ReplaceValueRequired)?;
                } else {
                    if lookup(&target, &segments).is_none() {
                        return Err(JsonPatchError::ReplaceTargetDoesNotExist);
                    }
                    remove(&mut target, &segments)?;
                    add(
                        &mut target,
                        &segments,
                        object
                            .get("value")
                            .cloned()
                            .ok_or(JsonPatchError::ReplaceValueRequired)?,
                    )?;
                }
            }
            "test" => {
                let expected = object
                    .get("value")
                    .ok_or(JsonPatchError::TestValueRequired)?;
                if lookup(&target, &segments) != Some(expected) {
                    return Err(JsonPatchError::TestFailed);
                }
            }
            "copy" | "move" => {
                let from = object.get("from").and_then(Value::as_str).ok_or_else(|| {
                    JsonPatchError::FromRequired {
                        operation: name.to_owned(),
                    }
                })?;
                let from_segments = pointer(from)?;
                let copied = lookup(&target, &from_segments)
                    .cloned()
                    .ok_or(JsonPatchError::FromTargetDoesNotExist)?;
                if name == "move" {
                    remove(&mut target, &from_segments)?;
                }
                add(&mut target, &segments, copied)?;
            }
            _ => {
                return Err(JsonPatchError::UnsupportedOperation {
                    operation: name.to_owned(),
                });
            }
        }
    }
    Ok(target)
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: object assigned above."
)]
fn merge_patch(target: &mut Value, patch: &Value) {
    if let Value::Object(patch_object) = patch {
        if !target.is_object() {
            *target = Value::Object(Map::new());
        }
        let object = target.as_object_mut().expect("object assigned above");
        for (key, value) in patch_object {
            if value.is_null() {
                object.remove(key);
            } else {
                merge_patch(object.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
    } else {
        *target = patch.clone();
    }
}

#[async_trait]
impl NodeOperator for Patch {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "PATCH")?;
        let config: PatchConfig = serde_json::from_value(Value::Object(self.spec.input.clone()))
            .map_err(|error| CoreError::Message {
                message: ["PATCH config: ", &DecodeIssue(&error).safe_message()].concat(),
            })?;
        config.validate()
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: validated patch array."
    )]
    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let values = if input.values.is_empty() {
            self.spec.input.clone()
        } else {
            input.values
        };
        let config: PatchConfig = serde_json::from_value(Value::Object(values))
            .map_err(|error| Error::Message(format!("PATCH resolved config: {error}")))?;
        config
            .validate()
            .map_err(ExecutorSupport::core_err_to_node)?;
        let result = if config.mode == "merge_patch" {
            let mut target = config.target;
            merge_patch(&mut target, &config.patch);
            target
        } else {
            apply_json_patch(
                config.target,
                config.patch.as_array().expect("validated patch array"),
            )
            .map_err(|message| {
                let code = if matches!(message, JsonPatchError::TestFailed) {
                    "FLEKTOR.PATCH.TEST_FAILED"
                } else {
                    "FLEKTOR.PATCH.INVALID_DOCUMENT"
                };
                patch_error(code, message.to_string())
            })?
        };
        if serde_json::to_vec(&result)
            .map_err(|error| patch_error("FLEKTOR.PATCH.INVALID_DOCUMENT", error.to_string()))?
            .len()
            > MAX_OUTPUT_BYTES
        {
            return Err(patch_error(
                "FLEKTOR.PATCH.TOO_LARGE",
                "patched output exceeds the 1 MiB limit",
            ));
        }
        Ok(Output {
            values: JsonMap::from_iter([("value".into(), result)]),
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JsonPatchError, MAX_DEPTH, MAX_OPS, Patch, add, apply_json_patch, lookup, merge_patch,
        pointer, remove,
    };
    use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
    use crate::domain::context::NodeContext;
    use crate::domain::node::ResolvedInput;
    use crate::domain::utils::JsonMap;
    use serde_json::{Value, json};
    use std::slice::from_ref as SliceFromRef;

    fn json_map(value: &Value) -> JsonMap {
        value.as_object().expect("JSON object").clone()
    }

    #[test]
    fn pointer_decodes_escapes_and_rejects_relative_paths() {
        // Arrange
        let path = "/a~1b/~0key";

        // Act
        let segments = pointer(path).expect("valid JSON Pointer");
        let root = pointer("").expect("root pointer");
        let invalid = pointer("a/b");

        // Assert
        assert_eq!(segments, ["a/b", "~key"]);
        assert!(root.is_empty());
        assert_eq!(
            invalid.map_err(|error| error.to_string()),
            Err("JSON Pointer must start with `/`".into())
        );
    }

    #[test]
    fn lookup_reads_object_and_array_segments_and_rejects_invalid_indices() {
        // Arrange
        let document = json!({"items": [{"name": "Ada"}]});
        let name = vec!["items".into(), "0".into(), "name".into()];

        // Act
        let found = lookup(&document, &name);
        let invalid_index = lookup(&document, &["items".into(), "zero".into()]);
        let missing = lookup(&document, &["items".into(), "1".into()]);

        // Assert
        assert_eq!(found, Some(&json!("Ada")));
        assert_eq!(invalid_index, None);
        assert_eq!(missing, None);
    }

    #[test]
    fn add_replaces_root_updates_objects_and_inserts_or_appends_to_arrays() {
        // Arrange
        let mut document = json!({"items": ["first", "last"], "name": "old"});

        // Act
        add(&mut document, &["name".into()], json!("new")).expect("object update");
        add(
            &mut document,
            &["items".into(), "1".into()],
            json!("middle"),
        )
        .expect("array insertion");
        add(&mut document, &["items".into(), "-".into()], json!("final")).expect("array append");
        let updated = document.clone();
        add(&mut document, &[], json!({"replaced": true})).expect("root replacement");

        // Assert
        assert_eq!(
            updated,
            json!({"items": ["first", "middle", "last", "final"], "name": "new"})
        );
        assert_eq!(document, json!({"replaced": true}));
    }

    #[test]
    fn add_rejects_missing_parents_non_containers_and_out_of_bounds_indices() {
        // Arrange
        let mut document = json!({"items": [1], "scalar": 3});

        // Act
        let missing_parent = add(&mut document, &["missing".into(), "child".into()], json!(1));
        let scalar_parent = add(&mut document, &["scalar".into(), "child".into()], json!(1));
        let invalid_index = add(&mut document, &["items".into(), "nope".into()], json!(1));
        let out_of_bounds = add(&mut document, &["items".into(), "2".into()], json!(1));

        // Assert
        assert!(
            missing_parent
                .expect_err("missing parent")
                .to_string()
                .contains("parent does not exist")
        );
        assert!(
            scalar_parent
                .expect_err("scalar parent")
                .to_string()
                .contains("not a container")
        );
        assert_eq!(
            invalid_index.map_err(|error| error.to_string()),
            Err("array index is invalid".into())
        );
        assert_eq!(
            out_of_bounds.map_err(|error| error.to_string()),
            Err("array index is out of bounds".into())
        );
    }

    #[test]
    fn remove_deletes_object_members_and_array_elements() {
        // Arrange
        let mut document = json!({"name": "Ada", "items": [1, 2, 3]});

        // Act
        let removed_name = remove(&mut document, &["name".into()]).expect("object removal");
        let removed_item =
            remove(&mut document, &["items".into(), "1".into()]).expect("array removal");

        // Assert
        assert_eq!(removed_name, json!("Ada"));
        assert_eq!(removed_item, json!(2));
        assert_eq!(document, json!({"items": [1, 3]}));
    }

    #[test]
    fn remove_rejects_root_missing_targets_bad_indices_and_scalar_parents() {
        // Arrange
        let mut document = json!({"items": [1], "scalar": 3});

        // Act
        let root = remove(&mut document, &[]);
        let missing = remove(&mut document, &["missing".into()]);
        let invalid_index = remove(&mut document, &["items".into(), "nope".into()]);
        let out_of_bounds = remove(&mut document, &["items".into(), "1".into()]);
        let scalar = remove(&mut document, &["scalar".into(), "child".into()]);

        // Assert
        assert_eq!(
            root.map_err(|error| error.to_string()),
            Err("root has no parent".into())
        );
        assert!(
            missing
                .expect_err("missing target")
                .to_string()
                .contains("target does not exist")
        );
        assert_eq!(
            invalid_index.map_err(|error| error.to_string()),
            Err("array index is invalid".into())
        );
        assert_eq!(
            out_of_bounds.map_err(|error| error.to_string()),
            Err("array index is out of bounds".into())
        );
        assert_eq!(
            scalar.map_err(|error| error.to_string()),
            Err("JSON Pointer parent is not a container".into())
        );
    }

    #[test]
    fn json_patch_applies_add_remove_replace_test_copy_and_move() {
        // Arrange
        let document = json!({"name": "Ada", "items": ["first", "last"], "source": {"ok": true}});
        let operations = vec![
            json!({"op": "add", "path": "/items/1", "value": "middle"}),
            json!({"op": "replace", "path": "/name", "value": "Grace"}),
            json!({"op": "copy", "from": "/source", "path": "/copied"}),
            json!({"op": "move", "from": "/items/0", "path": "/items/2"}),
            json!({"op": "test", "path": "/copied/ok", "value": true}),
            json!({"op": "remove", "path": "/source"}),
        ];

        // Act
        let result = apply_json_patch(document, &operations).expect("patch applies");

        // Assert
        assert_eq!(
            result,
            json!({"name": "Grace", "items": ["middle", "last", "first"], "copied": {"ok": true}})
        );
    }

    #[test]
    fn json_patch_supports_root_replacement_and_rejects_root_removal() {
        // Arrange
        let document = json!({"before": true});
        let replace_root = vec![json!({"op": "replace", "path": "", "value": [1, 2]})];
        let remove_root = vec![json!({"op": "remove", "path": ""})];

        // Act
        let replaced = apply_json_patch(document.clone(), &replace_root);
        let removed = apply_json_patch(document, &remove_root);

        // Assert
        assert_eq!(replaced, Ok(json!([1, 2])));
        assert_eq!(removed, Err(JsonPatchError::RemoveRoot));
    }

    #[test]
    fn json_patch_reports_malformed_operations_and_unknown_operation_names() {
        // Arrange
        let document = json!({"name": "Ada"});
        let cases = [
            (json!(1), "patch operation must be an object"),
            (json!({"path": "/name"}), "patch operation requires op"),
            (json!({"op": "add"}), "patch operation requires path"),
            (json!({"op": "add", "path": "/name"}), "add requires value"),
            (json!({"op": "move", "path": "/copy"}), "move requires from"),
            (
                json!({"op": "copy", "from": "/missing", "path": "/copy"}),
                "from target does not exist",
            ),
            (
                json!({"op": "replace", "path": "/missing", "value": true}),
                "replace target does not exist",
            ),
            (
                json!({"op": "test", "path": "/name"}),
                "test requires value",
            ),
            (
                json!({"op": "unknown", "path": "/name"}),
                "unsupported patch operation unknown",
            ),
        ];

        // Act
        let errors = cases
            .iter()
            .map(|(operation, _)| apply_json_patch(document.clone(), SliceFromRef(operation)))
            .collect::<Vec<_>>();

        // Assert
        for ((_, expected), result) in cases.iter().zip(errors) {
            assert_eq!(
                result.map_err(|error| error.to_string()),
                Err((*expected).into())
            );
        }
    }

    #[test]
    fn json_patch_rejects_bad_pointers_parent_shapes_and_failed_tests() {
        // Arrange
        let document = json!({"items": [1], "scalar": 3});
        let cases = [
            (
                json!({"op": "add", "path": "relative", "value": true}),
                "JSON Pointer must start with `/`",
            ),
            (
                json!({"op": "add", "path": "/missing/child", "value": true}),
                "JSON Pointer parent does not exist",
            ),
            (
                json!({"op": "add", "path": "/scalar/child", "value": true}),
                "JSON Pointer parent is not a container",
            ),
            (
                json!({"op": "add", "path": "/items/nope", "value": true}),
                "array index is invalid",
            ),
            (
                json!({"op": "add", "path": "/items/2", "value": true}),
                "array index is out of bounds",
            ),
            (
                json!({"op": "test", "path": "/scalar", "value": 4}),
                "test operation failed",
            ),
        ];

        // Act
        let errors = cases
            .iter()
            .map(|(operation, _)| apply_json_patch(document.clone(), SliceFromRef(operation)))
            .collect::<Vec<_>>();

        // Assert
        for ((_, expected), result) in cases.iter().zip(errors) {
            assert_eq!(
                result.map_err(|error| error.to_string()),
                Err((*expected).into())
            );
        }
    }

    #[test]
    fn json_patch_enforces_operation_and_path_depth_limits() {
        // Arrange
        let too_many = vec![json!({"op": "test", "path": "", "value": null}); MAX_OPS + 1];
        let deep_path = format!("/{}", vec!["child"; MAX_DEPTH + 1].join("/"));
        let too_deep = [json!({"op": "add", "path": deep_path, "value": true})];

        // Act
        let operation_limit = apply_json_patch(Value::Null, &too_many);
        let depth_limit = apply_json_patch(Value::Null, &too_deep);

        // Assert
        assert_eq!(operation_limit, Err(JsonPatchError::TooManyOperations));
        assert_eq!(depth_limit, Err(JsonPatchError::PathTooDeep));
    }

    #[test]
    fn merge_patch_recursively_updates_objects_deletes_nulls_and_replaces_other_values() {
        // Arrange
        let mut document = json!({"user": {"name": "Ada", "role": "admin"}, "enabled": true});
        let patch =
            json!({"user": {"name": "Grace", "role": null}, "enabled": null, "created": true});

        // Act
        merge_patch(&mut document, &patch);

        // Assert
        assert_eq!(
            document,
            json!({"user": {"name": "Grace"}, "created": true})
        );
    }

    #[tokio::test]
    async fn patch_operator_runs_json_patch_and_returns_the_document_value() {
        // Arrange
        let config = json_map(&json!({
            "target": {"name": "Ada"},
            "patch": [{"op": "replace", "path": "/name", "value": "Grace"}],
        }));
        let patch = Patch::new(Some(config));

        // Act
        let outcome = patch
            .run(
                &NodeContext::new(),
                ResolvedInput::default(),
                &NodeRuntime::default(),
            )
            .await
            .expect("patch outcome");

        // Assert
        let complete = outcome.as_complete().expect("complete patch");
        assert_eq!(complete.values["value"], json!({"name": "Grace"}));
    }

    #[tokio::test]
    async fn patch_operator_uses_resolved_values_and_merge_patch_mode() {
        // Arrange
        let stored_config = json_map(&json!({"target": {}, "patch": []}));
        let resolved_config = json_map(&json!({
            "target": {"user": {"name": "Ada", "active": true}},
            "patch": {"user": {"name": "Grace", "active": null}},
            "mode": "merge_patch",
        }));
        let input = ResolvedInput {
            values: resolved_config,
            ..ResolvedInput::default()
        };
        let patch = Patch::new(Some(stored_config));

        // Act
        let outcome = patch
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("merge patch outcome");

        // Assert
        assert_eq!(
            outcome.as_complete().expect("complete patch").values["value"],
            json!({"user": {"name": "Grace"}})
        );
    }

    #[tokio::test]
    async fn patch_operator_preserves_test_failure_classification() {
        // Arrange
        let config = json_map(&json!({
            "target": {"name": "Ada"},
            "patch": [{"op": "test", "path": "/name", "value": "Grace"}],
        }));
        let patch = Patch::new(Some(config));

        // Act
        let error = patch
            .run(
                &NodeContext::new(),
                ResolvedInput::default(),
                &NodeRuntime::default(),
            )
            .await
            .expect_err("failed test operation");

        // Assert
        assert!(
            matches!(error, Error::Classified(failure) if failure.operation_code() == Some("FLEKTOR.PATCH.TEST_FAILED"))
        );
    }

    #[tokio::test]
    async fn patch_operator_rejects_results_larger_than_one_mib() {
        // Arrange
        let oversized = "x".repeat(1024 * 1024 + 1);
        let config = json_map(&json!({"target": oversized, "patch": []}));
        let patch = Patch::new(Some(config));

        // Act
        let error = patch
            .run(
                &NodeContext::new(),
                ResolvedInput::default(),
                &NodeRuntime::default(),
            )
            .await
            .expect_err("output size limit");

        // Assert
        assert!(
            matches!(error, Error::Classified(failure) if failure.operation_code() == Some("FLEKTOR.PATCH.TOO_LARGE"))
        );
    }
}
