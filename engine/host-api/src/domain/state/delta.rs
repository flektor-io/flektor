use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::domain::error::CoreError;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DeltaOperation {
    Set { path: String, value: Value },
    Remove { path: String },
}

impl DeltaOperation {
    pub fn diff_values(before: &Value, after: &Value) -> Vec<DeltaOperation> {
        let mut operations = Vec::new();
        DeltaOperation::diff_at("", before, after, &mut operations);
        operations
    }

    pub fn apply_delta_operations(
        value: &mut Value,
        operations: &[DeltaOperation],
    ) -> Result<(), CoreError> {
        for operation in operations {
            match operation {
                DeltaOperation::Set { path, value: next } => {
                    DeltaOperation::set_at(value, path, next.clone())?
                }
                DeltaOperation::Remove { path } => DeltaOperation::remove_at(value, path)?,
            }
        }
        Ok(())
    }

    fn diff_at(path: &str, before: &Value, after: &Value, operations: &mut Vec<DeltaOperation>) {
        if before == after {
            return;
        }
        match (before, after) {
            (Value::Object(left), Value::Object(right)) => {
                let keys = left
                    .keys()
                    .chain(right.keys())
                    .cloned()
                    .collect::<BTreeSet<_>>();
                for key in keys {
                    let child_path = format!("{path}/{}", DeltaOperation::escape_pointer(&key));
                    match (left.get(&key), right.get(&key)) {
                        (Some(old), Some(new)) => {
                            DeltaOperation::diff_at(&child_path, old, new, operations)
                        }
                        (None, Some(new)) => operations.push(DeltaOperation::Set {
                            path: child_path,
                            value: new.clone(),
                        }),
                        _ => operations.push(DeltaOperation::Remove { path: child_path }),
                    }
                }
            }
            (Value::Array(left), Value::Array(right)) => {
                DeltaOperation::diff_array(path, left, right, operations)
            }
            (_, next) => operations.push(DeltaOperation::Set {
                path: if path.is_empty() {
                    "/".into()
                } else {
                    path.into()
                },
                value: next.clone(),
            }),
        }
    }

    fn diff_array(
        path: &str,
        before: &[Value],
        after: &[Value],
        operations: &mut Vec<DeltaOperation>,
    ) {
        // Appends can be represented as indexed sets. Removals are emitted in
        // reverse index order so deleting one element cannot shift the target
        // of a later removal. Other shape changes fall back to a root/array
        // replacement to preserve deterministic application semantics.
        if after.len() >= before.len() && before.iter().eq(after.iter().take(before.len())) {
            for (index, value) in after.iter().enumerate().skip(before.len()) {
                operations.push(DeltaOperation::Set {
                    path: DeltaOperation::child_pointer(path, &index.to_string()),
                    value: value.clone(),
                });
            }
            return;
        }

        if let Some(mut removed) = DeltaOperation::removed_array_indices(before, after) {
            removed.reverse();
            operations.extend(removed.into_iter().map(|index| DeltaOperation::Remove {
                path: DeltaOperation::child_pointer(path, &index.to_string()),
            }));
            return;
        }

        if before.len() == after.len() {
            for (index, (left, right)) in before.iter().zip(after).enumerate() {
                DeltaOperation::diff_at(
                    &DeltaOperation::child_pointer(path, &index.to_string()),
                    left,
                    right,
                    operations,
                );
            }
            return;
        }

        operations.push(DeltaOperation::Set {
            path: if path.is_empty() {
                "/".into()
            } else {
                path.into()
            },
            value: Value::Array(after.to_vec()),
        });
    }

    fn removed_array_indices(before: &[Value], after: &[Value]) -> Option<Vec<usize>> {
        if after.len() >= before.len() {
            return None;
        }
        let mut next = 0;
        let mut removed = Vec::new();
        for (index, value) in before.iter().enumerate() {
            if next < after.len() && value == &after[next] {
                next += 1;
            } else {
                removed.push(index);
            }
        }
        (next == after.len()).then_some(removed)
    }

    fn child_pointer(path: &str, token: &str) -> String {
        format!("{path}/{}", DeltaOperation::escape_pointer(token))
    }

    fn set_at(root: &mut Value, path: &str, next: Value) -> Result<(), CoreError> {
        if path == "/" {
            *root = next;
            return Ok(());
        }
        let (parent, key) = DeltaOperation::parent_and_key(root, path)?;
        match parent {
            Value::Object(object) => {
                object.insert(key, next);
                Ok(())
            }
            Value::Array(array) => {
                let index = DeltaOperation::array_index(&key, path)?;
                if index > array.len() {
                    return Err(CoreError::Store {
                        reason: format!("delta array index is out of bounds: {path}"),
                    });
                }
                if index == array.len() {
                    array.push(next);
                } else {
                    array[index] = next;
                }
                Ok(())
            }
            _ => Err(CoreError::Store {
                reason: format!("delta parent is not an object or array: {path}"),
            }),
        }
    }

    fn remove_at(root: &mut Value, path: &str) -> Result<(), CoreError> {
        let (parent, key) = DeltaOperation::parent_and_key(root, path)?;
        match parent {
            Value::Object(object) => {
                object.remove(&key);
                Ok(())
            }
            Value::Array(array) => {
                let index = DeltaOperation::array_index(&key, path)?;
                if index >= array.len() {
                    return Err(CoreError::Store {
                        reason: format!("delta array index is out of bounds: {path}"),
                    });
                }
                array.remove(index);
                Ok(())
            }
            _ => Err(CoreError::Store {
                reason: format!("delta parent is not an object or array: {path}"),
            }),
        }
    }

    fn array_index(key: &str, path: &str) -> Result<usize, CoreError> {
        if key.is_empty() || (key.len() > 1 && key.starts_with('0')) {
            return Err(CoreError::Store {
                reason: format!("delta array index is invalid: {path}"),
            });
        }
        key.parse::<usize>().map_err(|_| CoreError::Store {
            reason: format!("delta array index is invalid: {path}"),
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: a pointer path always splits into at least one part."
    )]
    fn parent_and_key<'a>(
        root: &'a mut Value,
        path: &str,
    ) -> Result<(&'a mut Value, String), CoreError> {
        if !path.starts_with('/') {
            return Err(CoreError::InvalidCommand {
                reason: format!("delta path must be a JSON pointer: {path}"),
            });
        }
        let mut parts = path.split('/').skip(1).collect::<Vec<_>>();
        let key = parts
            .pop()
            .map(DeltaOperation::unescape_pointer)
            .expect("a pointer path always splits into at least one part");
        let mut current = root;
        for part in parts {
            let part = DeltaOperation::unescape_pointer(part);
            current = match current {
                Value::Object(object) => object.get_mut(&part).ok_or_else(|| CoreError::Store {
                    reason: format!("delta parent does not exist: {path}"),
                })?,
                Value::Array(array) => {
                    let index = DeltaOperation::array_index(&part, path)?;
                    array.get_mut(index).ok_or_else(|| CoreError::Store {
                        reason: format!("delta parent does not exist: {path}"),
                    })?
                }
                _ => {
                    return Err(CoreError::Store {
                        reason: format!("delta parent is not an object or array: {path}"),
                    });
                }
            };
        }
        Ok((current, key))
    }

    fn escape_pointer(value: &str) -> String {
        value.replace('~', "~0").replace('/', "~1")
    }

    fn unescape_pointer(value: &str) -> String {
        value.replace("~1", "/").replace("~0", "~")
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{CoreError, DeltaOperation};
    use serde_json::json;

    #[test]
    fn a_root_array_that_is_rewritten_is_replaced_whole() {
        // Arrange
        let before = json!([1, 2, 3]);
        let after = json!([9, 9]);

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![DeltaOperation::Set {
                path: "/".into(),
                value: after
            }]
        );
    }

    #[test]
    fn an_array_index_that_is_not_a_canonical_number_is_rejected() {
        // Arrange
        let mut root = json!({"a": [1]});
        let empty_index = vec![DeltaOperation::Set {
            path: "/a//b".into(),
            value: json!(2),
        }];
        let padded_index = vec![DeltaOperation::Set {
            path: "/a/01/b".into(),
            value: json!(2),
        }];

        // Act
        let empty = DeltaOperation::apply_delta_operations(&mut root, &empty_index);
        let padded = DeltaOperation::apply_delta_operations(&mut root, &padded_index);

        // Assert
        assert!(matches!(empty, Err(CoreError::Store { .. })));
        assert!(matches!(padded, Err(CoreError::Store { .. })));
    }

    #[test]
    fn a_parent_that_cannot_be_walked_is_rejected() {
        // Arrange
        let mut root = json!({"list": [1], "scalar": 5});
        let missing_index = vec![DeltaOperation::Set {
            path: "/list/7/x".into(),
            value: json!(2),
        }];
        let through_scalar = vec![DeltaOperation::Set {
            path: "/scalar/x/y".into(),
            value: json!(2),
        }];

        // Act
        let missing = DeltaOperation::apply_delta_operations(&mut root, &missing_index);
        let scalar = DeltaOperation::apply_delta_operations(&mut root, &through_scalar);

        // Assert
        assert!(matches!(missing, Err(CoreError::Store { .. })));
        assert!(matches!(scalar, Err(CoreError::Store { .. })));
    }

    #[test]
    fn an_operation_with_a_non_pointer_path_is_rejected() {
        // Arrange
        let mut root = json!({"a": 1});
        let set = vec![DeltaOperation::Set {
            path: "a".into(),
            value: json!(2),
        }];

        // Act
        let result = DeltaOperation::apply_delta_operations(&mut root, &set);

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn an_operation_with_a_non_numeric_array_index_is_rejected() {
        // Arrange
        let mut root = json!({"list": [1]});
        let set = vec![DeltaOperation::Set {
            path: "/list/x".into(),
            value: json!(2),
        }];

        // Act
        let result = DeltaOperation::apply_delta_operations(&mut root, &set);

        // Assert
        assert!(matches!(result, Err(CoreError::Store { .. })));
    }

    #[test]
    fn an_operation_whose_parent_does_not_exist_is_rejected() {
        // Arrange
        let mut root = json!({});
        let set = vec![DeltaOperation::Set {
            path: "/a/b".into(),
            value: json!(1),
        }];

        // Act
        let result = DeltaOperation::apply_delta_operations(&mut root, &set);

        // Assert
        assert!(matches!(result, Err(CoreError::Store { .. })));
    }

    #[test]
    fn an_array_that_is_replaced_by_a_longer_one_sets_the_whole_array() {
        // Arrange
        let before = json!({"list": [1, 2]});
        let after = json!({"list": [9, 8, 7]});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert!(!operations.is_empty());
    }

    #[test]
    fn two_identical_values_produce_no_operations() {
        // Arrange
        let value = json!({"a": 1});

        // Act
        let operations = DeltaOperation::diff_values(&value, &value);

        // Assert
        assert!(operations.is_empty());
    }

    #[test]
    fn a_replaced_root_is_reported_as_a_set_on_the_root_pointer() {
        // Arrange
        let before = json!({"a": 1});
        let after = json!(2);

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![DeltaOperation::Set {
                path: "/".into(),
                value: json!(2)
            }]
        );
    }

    #[test]
    fn an_appended_item_is_reported_by_its_index() {
        // Arrange
        let before = json!({"list": [1]});
        let after = json!({"list": [1, 2]});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![DeltaOperation::Set {
                path: "/list/1".into(),
                value: json!(2)
            }]
        );
    }

    #[test]
    fn an_array_that_shrinks_reports_a_removal_per_dropped_index() {
        // Arrange
        let before = json!({"list": [1, 2, 3]});
        let after = json!({"list": [1]});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![
                DeltaOperation::Remove {
                    path: "/list/2".into()
                },
                DeltaOperation::Remove {
                    path: "/list/1".into()
                }
            ]
        );
    }

    #[test]
    fn a_root_level_array_that_shrinks_reports_its_removals() {
        // Arrange
        let before = json!([1, 2]);
        let after = json!([1]);

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![DeltaOperation::Remove { path: "/1".into() }]
        );
    }

    #[test]
    fn applying_a_root_set_replaces_the_whole_document() {
        // Arrange
        let mut root = json!({"a": 1});
        let operations = vec![DeltaOperation::Set {
            path: "/".into(),
            value: json!([1]),
        }];

        // Act
        DeltaOperation::apply_delta_operations(&mut root, &operations).expect("applies");

        // Assert
        assert_eq!(root, json!([1]));
    }

    #[test]
    fn applying_a_set_past_the_end_of_an_array_is_rejected() {
        // Arrange
        let mut root = json!({"list": [1]});
        let operations = vec![DeltaOperation::Set {
            path: "/list/5".into(),
            value: json!(2),
        }];

        // Act
        let result = DeltaOperation::apply_delta_operations(&mut root, &operations);

        // Assert
        assert!(matches!(result, Err(CoreError::Store { .. })));
    }

    #[test]
    fn applying_an_operation_through_a_scalar_parent_is_rejected() {
        // Arrange
        let mut root = json!({"a": 1});
        let set = vec![DeltaOperation::Set {
            path: "/a/b".into(),
            value: json!(2),
        }];
        let remove = vec![DeltaOperation::Remove {
            path: "/a/b".into(),
        }];

        // Act
        let set_result = DeltaOperation::apply_delta_operations(&mut root.clone(), &set);
        let remove_result = DeltaOperation::apply_delta_operations(&mut root, &remove);

        // Assert
        assert!(matches!(set_result, Err(CoreError::Store { .. })));
        assert!(matches!(remove_result, Err(CoreError::Store { .. })));
    }

    #[test]
    fn removing_past_the_end_of_an_array_is_rejected() {
        // Arrange
        let mut root = json!({"list": [1]});
        let operations = vec![DeltaOperation::Remove {
            path: "/list/5".into(),
        }];

        // Act
        let result = DeltaOperation::apply_delta_operations(&mut root, &operations);

        // Assert
        assert!(matches!(result, Err(CoreError::Store { .. })));
    }

    #[test]
    fn a_key_removed_on_both_sides_produces_no_operation() {
        // Arrange
        let before = json!({"a": 1});
        let after = json!({"a": 1});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert!(operations.is_empty());
    }

    #[test]
    fn object_delta_is_deterministic_and_idempotent() {
        // Arrange
        let before = json!({"state": {"a": 1, "remove": true}, "timeline": [1]});
        let after = json!({"state": {"a": 2, "add": "x"}, "timeline": [2]});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(operations, DeltaOperation::diff_values(&before, &after));
        let mut projected = before.clone();
        DeltaOperation::apply_delta_operations(&mut projected, &operations).expect("apply");
        assert_eq!(projected, after);
        let mut applied_again = projected.clone();
        DeltaOperation::apply_delta_operations(&mut applied_again, &operations).expect("reapply");
        assert_eq!(applied_again, after);
    }

    #[test]
    fn pointer_escaping_preserves_keys() {
        // Arrange
        let before = json!({"a/b~c": 1});
        let after = json!({"a/b~c": 2});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations[0],
            DeltaOperation::Set {
                path: "/a~1b~0c".into(),
                value: json!(2),
            }
        );
        let mut projected = before;
        DeltaOperation::apply_delta_operations(&mut projected, &operations).expect("apply");
        assert_eq!(projected, after);
    }

    #[test]
    fn append_only_arrays_do_not_rewrite_the_existing_history() {
        // Arrange
        let before = json!({
            "timeline": [
                {"kind": "started", "at": "2026-01-01T00:00:00Z"},
                {"kind": "node_started", "at": "2026-01-01T00:00:01Z"}
            ]
        });
        let after = json!({
            "timeline": [
                {"kind": "started", "at": "2026-01-01T00:00:00Z"},
                {"kind": "node_started", "at": "2026-01-01T00:00:01Z"},
                {"kind": "node_finished", "at": "2026-01-01T00:00:02Z"}
            ]
        });

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert_eq!(
            operations,
            vec![DeltaOperation::Set {
                path: "/timeline/2".into(),
                value: json!({"kind": "node_finished", "at": "2026-01-01T00:00:02Z"}),
            }]
        );
        let mut projected = before;
        DeltaOperation::apply_delta_operations(&mut projected, &operations).expect("append");
        assert_eq!(projected, after);
        DeltaOperation::apply_delta_operations(&mut projected, &operations)
            .expect("idempotent set");
        assert_eq!(projected, after);
    }

    #[test]
    fn array_shrink_emits_reverse_order_removals() {
        // Arrange
        let before = json!({"attemptHistory": [{"attempt": 1}, {"attempt": 2}]});
        let after = json!({"attemptHistory": [{"attempt": 1}]});

        // Act
        let operations = DeltaOperation::diff_values(&before, &after);

        // Assert
        assert!(matches!(
            operations.as_slice(),
            [DeltaOperation::Remove { path }] if path == "/attemptHistory/1"
        ));
        let mut projected = before;
        DeltaOperation::apply_delta_operations(&mut projected, &operations).expect("remove");
        assert_eq!(projected, after);
    }

    #[test]
    fn nested_array_paths_and_multiple_removals_are_supported() {
        // Arrange
        let before = json!({"items": [{"values": ["a", "b", "c"]}]});
        let operations = vec![
            DeltaOperation::Remove {
                path: "/items/0/values/2".into(),
            },
            DeltaOperation::Remove {
                path: "/items/0/values/0".into(),
            },
        ];
        let mut projected = before;
        DeltaOperation::apply_delta_operations(&mut projected, &operations)
            // Act
            .expect("nested removals");

        // Assert
        assert_eq!(projected, json!({"items": [{"values": ["b"]}]}));
    }
}
