use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// Maximum number of explicit paths allowed in one trace capture policy.
pub const MAX_TRACE_CAPTURE_PATHS: usize = 64;
/// Maximum number of dotted path segments allowed for trace capture.
pub const MAX_TRACE_CAPTURE_PATH_DEPTH: usize = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Selects which workflow values are captured in the trace.
pub enum TraceCaptureSelection {
    /// Captures no values.
    #[default]
    None,
    /// Captures values explicitly declared for trace collection.
    Declared,
    /// Captures every value allowed by the configured limits.
    All,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Workflow-level selection and attributes for trace capture.
pub struct WorkflowTraceCapture {
    /// Selection policy for workflow input values.
    #[serde(default, skip_serializing_if = "is_none_selection")]
    pub inputs: TraceCaptureSelection,
    /// Selection policy for workflow output values.
    #[serde(default, skip_serializing_if = "is_none_selection")]
    pub outputs: TraceCaptureSelection,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_none_selection(value: &TraceCaptureSelection) -> bool {
    *value == TraceCaptureSelection::None
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Trace capture settings and attributes for a workflow.
pub struct WorkflowTracePolicy {
    /// Whether failed attempts include their input values in the trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_failed_attempt_inputs: Option<bool>,
    /// Optional input and output capture selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<WorkflowTraceCapture>,
    /// Additional workflow-level trace attributes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributes: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Per-node trace name, attributes, and input/output capture rules.
pub struct NodeTracePolicy {
    /// Optional display name for the node span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Whether to record node input in the trace.
    #[serde(
        default,
        rename = "recordInput",
        alias = "record_input",
        skip_serializing_if = "Option::is_none"
    )]
    pub record_input: Option<bool>,
    /// Additional attributes attached to the node span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attributes: Option<Map<String, Value>>,
    /// Optional projection and masking policy for node input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<TraceValuePolicy>,
    /// Optional projection and masking policy for node output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<TraceValuePolicy>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Projection and redaction rules for one traced JSON value.
pub struct TraceValuePolicy {
    /// Whether capture is enabled for the value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// A missing list records the whole object; an empty list records no fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<String>>,
    /// Paths replaced by a redaction marker before capture.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mask: Vec<String>,
}

impl TraceValuePolicy {
    /// Validates the number and depth of selected and masked paths.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self
            .fields
            .as_ref()
            .is_some_and(|fields| fields.len() > MAX_TRACE_CAPTURE_PATHS)
            || self.mask.len() > MAX_TRACE_CAPTURE_PATHS
        {
            return Err("trace capture accepts at most 64 fields and masks per side");
        }
        if self
            .fields
            .iter()
            .flatten()
            .chain(self.mask.iter())
            .any(|path| !valid_trace_path(path))
        {
            return Err("trace capture paths must contain 1 to 16 non-empty segments");
        }
        Ok(())
    }

    /// Applies additional masks before selecting the configured fields.
    /// Redacts matching values and selects the configured paths.
    pub fn mask_and_project(&self, value: &Value) -> Value {
        let masked = mask_value(value, &self.mask);
        let Some(fields) = &self.fields else {
            return masked;
        };
        let mut projected = Value::Object(Map::new());
        for path in fields {
            let segments = path.split('.').collect::<Vec<_>>();
            if let Some(selected) = select_path(&masked, &segments) {
                merge_value(&mut projected, selected);
            }
        }
        projected
    }
}

impl NodeTracePolicy {
    /// Validates the input and output capture policies for this node.
    pub fn validate(&self) -> Result<(), &'static str> {
        if let Some(input) = &self.input {
            input.validate()?;
        }
        if let Some(output) = &self.output {
            output.validate()?;
        }
        Ok(())
    }
}

fn valid_trace_path(path: &str) -> bool {
    let segments = path.split('.');
    let mut count = 0;
    for segment in segments {
        count += 1;
        if segment.is_empty() || segment.trim() != segment {
            return false;
        }
    }
    (1..=MAX_TRACE_CAPTURE_PATH_DEPTH).contains(&count)
}

fn mask_value(value: &Value, masks: &[String]) -> Value {
    let field_names = masks
        .iter()
        .filter(|path| !path.contains('.'))
        .map(|path| path.to_ascii_lowercase())
        .collect::<BTreeSet<_>>();
    let paths = masks
        .iter()
        .filter(|path| path.contains('.'))
        .map(|path| path.split('.').collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let mut masked = mask_field_names(value, &field_names);
    for path in paths {
        mask_path(&mut masked, &path);
    }
    masked
}

fn mask_field_names(value: &Value, names: &BTreeSet<String>) -> Value {
    match value {
        Value::Object(object) => {
            let mut masked = Map::with_capacity(object.len());
            for (key, child) in object {
                let next = if names.contains(&key.to_ascii_lowercase()) {
                    Value::String("••••".into())
                } else {
                    mask_field_names(child, names)
                };
                masked.insert(key.clone(), next);
            }
            Value::Object(masked)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| mask_field_names(item, names))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn mask_path(value: &mut Value, segments: &[&str]) {
    let Some((segment, rest)) = segments.split_first() else {
        return;
    };
    match value {
        Value::Object(object) => {
            let key = object
                .keys()
                .find(|key| key.eq_ignore_ascii_case(segment))
                .cloned();
            if let Some(key) = key {
                if rest.is_empty() {
                    object.insert(key, Value::String("••••".into()));
                } else if let Some(child) = object.get_mut(&key) {
                    mask_path(child, rest);
                }
            }
        }
        Value::Array(items) => {
            if let Ok(index) = segment.parse::<usize>()
                && let Some(item) = items.get_mut(index)
            {
                if rest.is_empty() {
                    *item = Value::String("••••".into());
                } else {
                    mask_path(item, rest);
                }
            }
        }
        _ => {}
    }
}

fn select_path(value: &Value, segments: &[&str]) -> Option<Value> {
    let Some((segment, rest)) = segments.split_first() else {
        return Some(value.clone());
    };
    match value {
        Value::Object(object) => {
            let (key, child) = object
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(segment))?;
            Some(Value::Object(Map::from_iter([(
                key.clone(),
                select_path(child, rest)?,
            )])))
        }
        Value::Array(items) => {
            let index = segment.parse::<usize>().ok()?;
            let child = select_path(items.get(index)?, rest)?;
            let mut selected = vec![Value::Null; index.saturating_add(1)];
            selected[index] = child;
            Some(Value::Array(selected))
        }
        _ => None,
    }
}

fn merge_value(target: &mut Value, selected: Value) {
    match (target, selected) {
        (Value::Object(target), Value::Object(selected)) => {
            for (key, value) in selected {
                if let Some(existing) = target.get_mut(&key) {
                    merge_value(existing, value);
                } else {
                    target.insert(key, value);
                }
            }
        }
        (Value::Array(target), Value::Array(selected)) => {
            if target.len() < selected.len() {
                target.resize(selected.len(), Value::Null);
            }
            for (index, value) in selected.into_iter().enumerate() {
                if value.is_null() {
                    continue;
                }
                merge_value(&mut target[index], value);
            }
        }
        (target, selected) => *target = selected,
    }
}

#[cfg(test)]
mod tests {
    use super::{NodeTracePolicy, TraceValuePolicy};

    #[test]
    fn trace_policy_rejects_unknown_fields() {
        let result = serde_json::from_value::<NodeTracePolicy>(serde_json::json!({
            "input": { "fields": ["safe"], "unexpected": true }
        }));
        assert!(result.is_err());
    }

    #[test]
    fn trace_value_policy_enforces_path_count_and_depth() {
        let too_many = TraceValuePolicy {
            fields: Some((0..65).map(|index| format!("field{index}")).collect()),
            ..TraceValuePolicy::default()
        };
        assert!(too_many.validate().is_err());

        let too_deep = TraceValuePolicy {
            fields: Some(vec!["a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q".into()]),
            ..TraceValuePolicy::default()
        };
        assert!(too_deep.validate().is_err());
    }

    #[test]
    fn missing_fields_and_empty_field_lists_are_distinct() {
        let whole = serde_json::to_value(TraceValuePolicy::default()).expect("serialize");
        let none = serde_json::to_value(TraceValuePolicy {
            fields: Some(Vec::new()),
            ..TraceValuePolicy::default()
        })
        .expect("serialize");
        assert_eq!(whole, serde_json::json!({}));
        assert_eq!(none, serde_json::json!({ "fields": [] }));
    }

    #[test]
    fn masking_precedes_field_projection_and_handles_arrays() {
        let policy = TraceValuePolicy {
            fields: Some(vec!["customer.document.number".into(), "rows.0.id".into()]),
            mask: vec!["customer.document.number".into(), "id".into()],
            ..TraceValuePolicy::default()
        };
        let projected = policy.mask_and_project(&serde_json::json!({
            "customer": {"document": {"number": "42", "type": "passport"}, "name": "Ada"},
            "rows": [{"id": "row-secret", "ignored": true}, {"id": "later"}]
        }));
        assert_eq!(
            projected,
            serde_json::json!({
                "customer": {"document": {"number": "••••"}},
                "rows": [{"id": "••••"}]
            })
        );
    }

    #[test]
    fn missing_projection_paths_are_skipped() {
        let policy = TraceValuePolicy {
            fields: Some(vec!["missing.path".into(), "safe".into()]),
            ..TraceValuePolicy::default()
        };
        assert_eq!(
            policy.mask_and_project(&serde_json::json!({"safe": 1})),
            serde_json::json!({"safe": 1})
        );
    }
}
