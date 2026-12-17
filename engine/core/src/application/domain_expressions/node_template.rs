use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::domain::node::{NodeDefinition, TemplateBody};
use crate::domain::utils::JsonMap;
use crate::expressions::PathSegments;

#[derive(Debug, Error)]
pub enum NodeTemplateExpansionError {
    #[error("expanded template <redacted> are invalid: <redacted>")]
    InvalidExpandedValue,
    #[error("unknown template parameter @with.{path}")]
    UnknownParameter { path: String },
    #[error("unknown document constant @consts.{path}")]
    UnknownConstant { path: String },
    #[error("input.<redacted>: <redacted>")]
    InvalidInputField,
}

struct TemplateContext<'a> {
    with: &'a Value,
    consts: &'a JsonMap,
}

impl<'a> TemplateContext<'a> {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: templates are serializable."
    )]
    fn expand_typed<T>(&self, value: &T, _what: &str) -> Result<T, NodeTemplateExpansionError>
    where
        T: Serialize + for<'de> Deserialize<'de>,
    {
        let serialized = serde_json::to_value(value).expect("templates are serializable");
        let expanded = self.expand(&serialized)?;
        serde_json::from_value(expanded)
            .map_err(|_error| NodeTemplateExpansionError::InvalidExpandedValue)
    }

    fn expand(&self, value: &Value) -> Result<Value, NodeTemplateExpansionError> {
        match value {
            Value::String(reference) if reference.trim().starts_with("@with.") => {
                let path = reference.trim().trim_start_matches("@with.");
                PathSegments::lookup_path(self.with, path)
                    .cloned()
                    .map_err(|_| NodeTemplateExpansionError::UnknownParameter {
                        path: path.to_owned(),
                    })
            }
            Value::String(reference) if reference.trim().starts_with("@consts.") => {
                let path = reference.trim().trim_start_matches("@consts.");
                PathSegments::lookup_map_path(self.consts, path)
                    .cloned()
                    .map_err(|_| NodeTemplateExpansionError::UnknownConstant {
                        path: path.to_owned(),
                    })
            }
            Value::Array(values) => values
                .iter()
                .map(|value| self.expand(value))
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            Value::Object(values) => {
                if let Some(Value::Array(parts)) = values.get("$concat")
                    && values.len() == 1
                {
                    let expanded = parts
                        .iter()
                        .map(|part| self.expand(part))
                        .collect::<Result<Vec<_>, _>>()?;
                    if expanded.iter().all(Value::is_string) {
                        return Ok(Value::String(
                            expanded
                                .into_iter()
                                .filter_map(|part| part.as_str().map(str::to_owned))
                                .collect(),
                        ));
                    }
                }
                values
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.expand(value)?)))
                    .collect::<Result<Map<_, _>, NodeTemplateExpansionError>>()
                    .map(Value::Object)
            }
            _ => Ok(value.clone()),
        }
    }
}

pub trait NodeTemplateExpressionExpansion {
    fn expand(
        &self,
        name: String,
        with: &Value,
        consts: &JsonMap,
    ) -> Result<NodeDefinition, NodeTemplateExpansionError>;
}

impl NodeTemplateExpressionExpansion for TemplateBody {
    fn expand(
        &self,
        name: String,
        with: &Value,
        consts: &JsonMap,
    ) -> Result<NodeDefinition, NodeTemplateExpansionError> {
        let context = TemplateContext { with, consts };
        let policies = context.expand_typed(&self.policies, "policies")?;
        let preconditions = context.expand_typed(&self.preconditions, "preconditions")?;
        let mut node = NodeDefinition {
            id: name,
            operation: self.operation.clone(),
            input: JsonMap::new(),
            preconditions,
            policies,
            ..NodeDefinition::default()
        };
        for (key, value) in &self.input {
            node.input.insert(
                key.clone(),
                context
                    .expand(value)
                    .map_err(|_error| NodeTemplateExpansionError::InvalidInputField)?,
            );
        }
        Ok(node)
    }
}

#[cfg(test)]
mod tests {
    use super::NodeTemplateExpressionExpansion;
    use crate::domain::node::{NodePolicies, Operation, Precondition, TemplateBody};
    use crate::domain::utils::JsonMap;

    #[test]
    fn a_precondition_that_expands_to_the_wrong_shape_is_rejected() {
        // Arrange
        let body = TemplateBody {
            operation: Operation::Mapping,
            input: JsonMap::new(),
            policies: NodePolicies::default(),
            preconditions: vec![Precondition {
                condition: JsonMap::from_iter([("id".into(), serde_json::json!("@with.id"))]),
                negate: false,
                id: Some("@with.id".into()),
            }],
        };
        let with = serde_json::json!({"id": 7});

        // Act
        let result = body.expand("mapped".into(), &with, &JsonMap::new());

        // Assert
        assert!(result.is_err_and(|error| error.to_string().contains("are invalid")));
    }
    #[test]
    fn a_template_that_expands_into_an_invalid_node_is_rejected() {
        // Arrange
        let body = TemplateBody {
            operation: Operation::Mapping,
            input: JsonMap::from_iter([("key".into(), serde_json::json!("@with.value"))]),
            policies: NodePolicies::default(),
            preconditions: Vec::new(),
        };
        let with = serde_json::json!({"value": "kept"});
        let missing_constant = TemplateBody {
            input: JsonMap::from_iter([("key".into(), serde_json::json!("@consts.absent"))]),
            ..body.clone()
        };

        // Act
        let expanded = body
            .expand("mapped".into(), &with, &JsonMap::new())
            .expect("expands");
        let unknown = missing_constant.expand("mapped".into(), &with, &JsonMap::new());

        // Assert
        assert_eq!(expanded.input.get("key"), Some(&serde_json::json!("kept")));
        assert!(unknown.is_err_and(|error| {
            let message = error.to_string();
            message.contains("<redacted>") && !message.contains("absent")
        }));
    }

    #[test]
    fn a_concat_that_does_not_resolve_to_strings_stays_an_object() {
        // Arrange
        let body = TemplateBody {
            operation: Operation::Mapping,
            input: JsonMap::from_iter([(
                "key".into(),
                serde_json::json!({"$concat": ["@with.prefix", 7]}),
            )]),
            policies: NodePolicies::default(),
            preconditions: Vec::new(),
        };
        let with = serde_json::json!({"prefix": "order"});

        // Act
        let node = body
            .expand("mapped".into(), &with, &JsonMap::new())
            .expect("expanded");

        // Assert
        assert_eq!(
            node.input.get("key"),
            Some(&serde_json::json!({"$concat": ["order", 7]}))
        );
    }

    #[test]
    fn template_body_expands_with_constants_and_concatenated_strings() {
        // Arrange
        let body = TemplateBody {
            operation: Operation::Mapping,
            input: JsonMap::from_iter([
                ("channel".into(), serde_json::json!("@with.channel")),
                ("constant".into(), serde_json::json!("@consts.region")),
                (
                    "key".into(),
                    serde_json::json!({"$concat": ["@with.prefix", "-suffix"]}),
                ),
            ]),
            ..TemplateBody {
                operation: Operation::Mapping,
                input: JsonMap::new(),
                policies: NodePolicies::default(),
                preconditions: Vec::new(),
            }
        };
        let with = serde_json::json!({"channel": "web", "prefix": "order"});
        let consts = JsonMap::from_iter([("region".into(), serde_json::json!("ar"))]);

        // Act
        let node = body
            .expand("mapped".into(), &with, &consts)
            .expect("expanded");

        // Assert
        assert_eq!(node.id, "mapped");
        assert_eq!(node.input["channel"], "web");
        assert_eq!(node.input["constant"], "ar");
        assert_eq!(node.input["key"], "order-suffix");
    }

    #[test]
    fn template_body_reports_unknown_parameters() {
        // Arrange
        let body = TemplateBody {
            operation: Operation::Mapping,
            input: JsonMap::from_iter([("value".into(), serde_json::json!("@with.missing"))]),
            ..TemplateBody {
                operation: Operation::Mapping,
                input: JsonMap::new(),
                policies: NodePolicies::default(),
                preconditions: Vec::new(),
            }
        };

        // Act
        let error = body
            .expand("mapped".into(), &serde_json::json!({}), &JsonMap::new())
            .expect_err("missing parameter");

        // Assert
        let error = error.to_string();
        assert!(error.contains("<redacted>"));
        assert!(!error.contains("missing"));
        assert!(!error.contains("input.value"));
    }
}
