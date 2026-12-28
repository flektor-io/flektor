use serde_json::{Map, Value};

use crate::domain::error::CoreError;
use crate::domain::state::DeltaOperation;
use crate::domain::utils::JsonMap;

/// Applies a shallow object patch through the durable delta implementation.
pub(super) fn apply_patch(value: Option<&Value>, patch: &JsonMap) -> Result<Value, CoreError> {
    let mut target = value.cloned().unwrap_or_else(|| Value::Object(Map::new()));
    if !target.is_object() {
        return Err(CoreError::InvalidCommand {
            reason: "state patch requires an object value".into(),
        });
    }
    let operations = patch
        .iter()
        .map(|(key, value)| DeltaOperation::Set {
            path: format!("/{}", escape_json_pointer(key)),
            value: value.clone(),
        })
        .collect::<Vec<_>>();
    DeltaOperation::apply_delta_operations(&mut target, &operations)?;
    Ok(target)
}

// JSON Pointer escaping is kept here because state patches are represented as
// one operation per object key and must preserve keys containing `/` or `~`.
fn escape_json_pointer(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}
