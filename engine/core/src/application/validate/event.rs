use crate::domain::error::{CoreError, IssueCollector, ValidationIssue, ValidationReport};
use crate::domain::runtime::SecretMode;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{LimitMode, LimitSet, SchemaValidator, WorkflowDocument};
use crate::domain_expressions::WorkflowConstResolution;
use crate::expressions::{AtReference, Env, ExpressionResolver};
use serde_json::Value;
use std::collections::HashMap;

pub struct EventValidator;

impl EventValidator {
    pub fn prepare_workflow_event(
        definition: &WorkflowDocument,
        event: &JsonMap,
    ) -> Result<JsonMap, CoreError> {
        let consts = definition
            .resolve_consts(&LimitSet::default().with_mode(LimitMode::Enforce))
            .map_err(|issues| CoreError::Validation(Box::new(ValidationReport::new(issues))))?;
        let mapping = definition
            .workflow
            .event_mapping
            .as_ref()
            .filter(|mapping| !mapping.is_empty());
        let Some(schema) = definition.workflow.event_schema.as_ref() else {
            if definition.event_catalog.is_some() || mapping.is_none() {
                return Ok(event.clone());
            }
            return Err(CoreError::Message {
                message: "event_schema is required on every workflow definition".into(),
            });
        };
        Self::validate_event_against_schema(&Value::Object(schema.clone()), event)?;

        let Some(mapping) = mapping else {
            return Ok(event.clone());
        };

        let event_value = Value::Object(event.clone());
        let context_value = Value::Object(JsonMap::new());
        let outputs = HashMap::new();
        let errors = HashMap::new();
        let statuses = HashMap::<String, String>::new();
        let environment = Env {
            event: &event_value,
            context: &context_value,
            outputs: &outputs,
            errors: &errors,
            statuses: &statuses,
            secrets: SecretMode::Deny,
            cache_generation: 0,
            item: None,
            current_output: None,
            consts: consts.as_map(),
            ..Env::empty()
        };
        let mut canonical = JsonMap::new();
        for (key, expression) in mapping {
            let value =
                ExpressionResolver::resolve_owned(expression, &environment).map_err(|_err| {
                    CoreError::Message {
                        message: format!(
                            "workflow.event_mapping.{key}: {err}",
                            key = "<redacted>",
                            err = "<redacted>"
                        ),
                    }
                })?;
            canonical.insert(key.clone(), value);
        }
        Ok(canonical)
    }

    fn validate_event_against_schema(raw_schema: &Value, event: &JsonMap) -> Result<(), CoreError> {
        let Some(schema) = raw_schema.as_object() else {
            return Err(CoreError::Message {
                message: "eventSchema must be a JSON Schema object".into(),
            });
        };
        let declared = schema
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !declared.is_empty() && declared != "object" {
            return Err(CoreError::Message {
                message: "eventSchema type must be object".into(),
            });
        }
        let instance = Value::Object(event.clone());
        let issues = SchemaValidator::validate_instance(schema, &instance, "event");
        match issues.first() {
            Some(issue) => Err(CoreError::Message {
                message: format!(
                    "event does not match eventSchema: {} {}",
                    issue.path, "<redacted>"
                ),
            }),
            None => Ok(()),
        }
    }

    pub fn validate_event_schema_definition(definition: &WorkflowDocument) -> Vec<ValidationIssue> {
        let mut out = IssueCollector::new();
        if let Some(snapshot) = &definition.event_catalog {
            if let Err(error) = snapshot.validate() {
                out.error("event_catalog", error.code(), error.to_string());
            } else {
                out.extend(snapshot.catalog.validate_document_bindings(definition));
            }
            return out.into_issues();
        }
        let Some(schema) = definition.workflow.event_schema.as_ref() else {
            if definition
                .workflow
                .event_mapping
                .as_ref()
                .is_none_or(|mapping| mapping.is_empty())
            {
                return out.into_issues();
            }
            out.error(
                "workflow.event_schema",
                "required",
                "event_schema is required on every workflow definition",
            );
            return out.into_issues();
        };
        let declared = schema
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !declared.is_empty() && declared != "object" {
            out.error(
                "workflow.event_schema.type",
                "invalid_type",
                "event_schema type must be object",
            );
            return out.into_issues();
        }
        if let Err(issues) = SchemaValidator::validate_schema_document(schema) {
            for issue in issues {
                out.error("workflow.event_schema", "invalid_schema", issue.message);
            }
        }
        out.into_issues()
    }

    pub fn validate_event_mapping_references(
        definition: &WorkflowDocument,
    ) -> Vec<ValidationIssue> {
        let mut out = IssueCollector::new();
        let Some(mapping) = definition
            .workflow
            .event_mapping
            .as_ref()
            .filter(|mapping| !mapping.is_empty())
        else {
            return out.into_issues();
        };
        for (key, expression) in mapping {
            Self::collect_mapping_refs(
                expression,
                &format!("workflow.event_mapping.{key}"),
                &mut out,
            );
        }
        out.into_issues()
    }

    fn collect_mapping_refs(value: &Value, path: &str, out: &mut IssueCollector) {
        match value {
            Value::String(text) => {
                if AtReference::is_at_reference(text)
                    && !text.trim().starts_with("@event.")
                    && !text.trim().starts_with("@consts")
                {
                    out.error(
                        path,
                        "invalid_event_mapping_ref",
                        format!("event_mapping reference \"{text}\" must start with @event."),
                    );
                }
            }
            Value::Object(object) => {
                for (operator, raw) in object {
                    if AtReference::is_dsl_operator_key(operator) {
                        Self::collect_mapping_refs(raw, &format!("{path}.{operator}"), out);
                    }
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    Self::collect_mapping_refs(item, &format!("{path}[{index}]"), out);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::validate::event::EventValidator;

    fn document(workflow: Workflow) -> WorkflowDocument {
        WorkflowDocument::new(Version::new(1, 0, 0), workflow, Vec::new())
    }

    #[test]
    fn event_preparation_validates_schema_and_applies_event_mapping() {
        // Arrange
        let workflow = Workflow {
            event_schema: Some(serde_json::Map::from_iter([
                ("type".into(), serde_json::json!("object")),
                ("required".into(), serde_json::json!(["id"])),
            ])),
            event_mapping: Some(serde_json::Map::from_iter([
                ("identifier".into(), serde_json::json!("@event.id")),
                ("payload".into(), serde_json::json!("@event.body")),
            ])),
            ..Workflow::default()
        };
        let definition = document(workflow);
        let event = serde_json::Map::from_iter([
            ("id".into(), serde_json::json!("evt-1")),
            ("body".into(), serde_json::json!({"ok": true})),
        ]);

        let prepared = EventValidator::prepare_workflow_event(&definition, &event).unwrap();
        // Act
        let definition_issues = EventValidator::validate_event_schema_definition(&definition);

        // Assert
        assert_eq!(prepared["identifier"], "evt-1");
        assert_eq!(prepared["payload"], serde_json::json!({"ok": true}));
        assert!(definition_issues.is_empty());
    }

    #[test]
    fn event_validation_reports_missing_schema_invalid_instances_and_bad_mappings() {
        // Arrange
        let missing = document(Workflow {
            event_mapping: Some(serde_json::Map::from_iter([(
                "value".into(),
                serde_json::json!("@event.id"),
            )])),
            ..Workflow::default()
        });
        let invalid_schema = document(Workflow {
            event_schema: Some(serde_json::Map::from_iter([(
                "type".into(),
                serde_json::json!("string"),
            )])),
            ..Workflow::default()
        });
        let bad_mapping = document(Workflow {
            event_schema: Some(serde_json::Map::from_iter([(
                "type".into(),
                serde_json::json!("object"),
            )])),
            event_mapping: Some(serde_json::Map::from_iter([(
                "value".into(),
                serde_json::json!("@node.other.output.value"),
            )])),
            ..Workflow::default()
        });
        let event = serde_json::Map::from_iter([("id".into(), serde_json::json!("evt-1"))]);

        let missing_result = EventValidator::prepare_workflow_event(&missing, &event);
        let invalid_schema_result = EventValidator::prepare_workflow_event(&invalid_schema, &event);
        // Act
        let bad_mapping_refs = EventValidator::validate_event_mapping_references(&bad_mapping);

        // Assert
        assert!(missing_result.is_err());
        assert!(invalid_schema_result.is_err());
        assert!(
            bad_mapping_refs
                .iter()
                .any(|issue| issue.code == "invalid_event_mapping_ref")
        );
        assert_eq!(
            EventValidator::validate_event_schema_definition(&missing)[0].code,
            "required"
        );
        assert_eq!(
            EventValidator::validate_event_schema_definition(&invalid_schema)[0].code,
            "invalid_type"
        );
    }
}
