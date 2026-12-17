//! JSON patch generation and application for replay state transitions.
//!
//! Operations check their old values before replacing or removing data so a
//! patch cannot silently apply to an unexpected state.

use std::collections::BTreeSet;

use crate::adapters::replay::model::{PatchOperation, ReplayError};
use serde_json::Value;

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: key exists."
)]
pub(super) fn diff_value(
    before: &Value,
    after: &Value,
    path: &str,
    operations: &mut Vec<PatchOperation>,
) {
    if before == after {
        return;
    }
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            let before_keys = before.keys().cloned().collect::<BTreeSet<_>>();
            let after_keys = after.keys().cloned().collect::<BTreeSet<_>>();
            for key in before_keys.difference(&after_keys) {
                operations.push(PatchOperation::Remove {
                    path: join_pointer(path, key),
                    value: before.get(key).cloned().unwrap_or(Value::Null),
                });
            }
            for key in after_keys.difference(&before_keys) {
                operations.push(PatchOperation::Add {
                    path: join_pointer(path, key),
                    value: after.get(key).cloned().unwrap_or(Value::Null),
                });
            }
            for key in before_keys.intersection(&after_keys) {
                diff_value(
                    before.get(key).expect("key exists"),
                    after.get(key).expect("key exists"),
                    &join_pointer(path, key),
                    operations,
                );
            }
        }
        _ => operations.push(PatchOperation::Replace {
            path: path.into(),
            old: before.clone(),
            value: after.clone(),
        }),
    }
}

// Keep patch preconditions explicit: replay applies against a hash-verified state.
pub(super) fn apply_operation(
    target: &mut Value,
    operation: &PatchOperation,
) -> Result<(), ReplayError> {
    match operation {
        PatchOperation::Add { path, value } => set_pointer(target, path, value.clone(), false),
        PatchOperation::Remove { path, value } => {
            if get_pointer(target, path)? != value {
                return Err(ReplayError::PatchPrecondition { path: path.clone() });
            }
            remove_pointer(target, path)
        }
        PatchOperation::Replace { path, old, value } => {
            if get_pointer(target, path)? != old {
                return Err(ReplayError::PatchPrecondition { path: path.clone() });
            }
            set_pointer(target, path, value.clone(), true)
        }
    }
}

pub(super) fn parse_pointer(path: &str) -> Result<Vec<String>, ReplayError> {
    if path.is_empty() {
        return Ok(Vec::new());
    }
    if !path.starts_with('/') {
        return Err(ReplayError::InvalidPointer(path.into()));
    }
    path[1..]
        .split('/')
        .map(|segment| {
            let mut decoded = String::new();
            let mut chars = segment.chars();
            while let Some(character) = chars.next() {
                // Decode only RFC 6901's two legal escapes, in one pass.
                if character == '~' {
                    match chars.next() {
                        Some('0') => decoded.push('~'),
                        Some('1') => decoded.push('/'),
                        _ => return Err(ReplayError::InvalidPointer(path.into())),
                    }
                } else {
                    decoded.push(character);
                }
            }
            Ok(decoded)
        })
        .collect()
}

pub(super) fn get_pointer<'a>(target: &'a Value, path: &str) -> Result<&'a Value, ReplayError> {
    let mut current = target;
    for segment in parse_pointer(path)? {
        current = match current {
            Value::Object(map) => map
                .get(&segment)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?,
            Value::Array(items) => items
                .get(parse_array_index(path, &segment)?)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?,
            _ => return Err(ReplayError::MissingPath { path: path.into() }),
        };
    }
    Ok(current)
}

pub(super) fn set_pointer(
    target: &mut Value,
    path: &str,
    value: Value,
    replace: bool,
) -> Result<(), ReplayError> {
    let segments = parse_pointer(path)?;
    if segments.is_empty() {
        if !replace {
            return Err(ReplayError::ExistingPath { path: path.into() });
        }
        *target = value;
        return Ok(());
    }
    let (parent_segments, key) = segments.split_at(segments.len() - 1);
    let parent = get_pointer_mut(target, parent_segments, path)?;
    match parent {
        Value::Object(map) => set_object_value(map, &key[0], value, replace, path),
        Value::Array(items) => set_array_value(items, &key[0], value, replace, path),
        _ => Err(ReplayError::MissingPath { path: path.into() }),
    }
}

pub(super) fn set_object_value(
    map: &mut serde_json::Map<String, Value>,
    key: &str,
    value: Value,
    replace: bool,
    path: &str,
) -> Result<(), ReplayError> {
    let missing = !map.contains_key(key);
    if replace == missing {
        return Err(if replace {
            ReplayError::MissingPath { path: path.into() }
        } else {
            ReplayError::ExistingPath { path: path.into() }
        });
    }
    map.insert(key.to_string(), value);
    Ok(())
}

pub(super) fn set_array_value(
    items: &mut Vec<Value>,
    key: &str,
    value: Value,
    replace: bool,
    path: &str,
) -> Result<(), ReplayError> {
    // JSON Patch uses `-` only for appending; replacement must name an existing index.
    if key == "-" && !replace {
        items.push(value);
        return Ok(());
    }
    let index = parse_array_index(path, key)?;
    if replace {
        *items
            .get_mut(index)
            .ok_or_else(|| ReplayError::MissingPath { path: path.into() })? = value;
    } else if index <= items.len() {
        items.insert(index, value);
    } else {
        return Err(ReplayError::InvalidArrayIndex {
            path: path.into(),
            index: key.to_string(),
        });
    }
    Ok(())
}

pub(super) fn remove_pointer(target: &mut Value, path: &str) -> Result<(), ReplayError> {
    let segments = parse_pointer(path)?;
    if segments.is_empty() {
        return Err(ReplayError::RemoveRoot);
    }
    let (parent_segments, key) = segments.split_at(segments.len() - 1);
    let parent = get_pointer_mut(target, parent_segments, path)?;
    match parent {
        Value::Object(map) => map
            .remove(&key[0])
            .map(|_| ())
            .ok_or_else(|| ReplayError::MissingPath { path: path.into() }),
        Value::Array(items) => {
            let index = parse_array_index(path, &key[0])?;
            if index < items.len() {
                items.remove(index);
                Ok(())
            } else {
                Err(ReplayError::MissingPath { path: path.into() })
            }
        }
        _ => Err(ReplayError::MissingPath { path: path.into() }),
    }
}

pub(super) fn get_pointer_mut<'a>(
    target: &'a mut Value,
    segments: &[String],
    path: &str,
) -> Result<&'a mut Value, ReplayError> {
    let mut current = target;
    for segment in segments {
        current = match current {
            Value::Object(map) => map
                .get_mut(segment)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?,
            Value::Array(items) => items
                .get_mut(parse_array_index(path, segment)?)
                .ok_or_else(|| ReplayError::MissingPath { path: path.into() })?,
            _ => return Err(ReplayError::MissingPath { path: path.into() }),
        };
    }
    Ok(current)
}

pub(super) fn parse_array_index(path: &str, index: &str) -> Result<usize, ReplayError> {
    index.parse().map_err(|_| ReplayError::InvalidArrayIndex {
        path: path.into(),
        index: index.into(),
    })
}

pub(super) fn join_pointer(parent: &str, segment: &str) -> String {
    format!("{parent}/{}", segment.replace('~', "~0").replace('/', "~1"))
}
