use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::error::CoreError;
use crate::domain::utils::Component;
use crate::domain::workflow::ValueExpression;

pub const MAX_MESSAGE_HANDLERS: usize = 256;

#[derive(Clone, Copy, Debug)]
pub struct MessageHandlerContext<'a> {
    pub payload: &'a Value,
    pub event: &'a Value,
    pub context: &'a Value,
    pub variables: &'a Value,
    pub metadata: &'a Value,
}

impl MessageHandlerContext<'_> {
    pub fn evaluate(&self, expression: &ValueExpression) -> Result<Value, CoreError> {
        match expression {
            ValueExpression::Literal(value) => Ok(value.clone()),
            ValueExpression::Path(path) => {
                let path = path.strip_prefix("$").unwrap_or(path);
                let mut segments = path.trim_start_matches('.').split('.');
                let root = segments.next().unwrap_or_default();
                let mut value = match root {
                    "payload" => self.payload,
                    "snapshot" => {
                        let state = segments.next().unwrap_or_default();
                        match state {
                            "event" => self.event,
                            "context" => self.context,
                            "variables" => self.variables,
                            "metadata" => self.metadata,
                            _ => return Err(Self::path_error(path)),
                        }
                    }
                    _ => return Err(Self::path_error(path)),
                };
                for segment in segments {
                    value = value.get(segment).ok_or_else(|| Self::path_error(path))?;
                }
                Ok(value.clone())
            }
        }
    }

    fn path_error(path: &str) -> CoreError {
        CoreError::InvalidCommand {
            reason: format!("message handler path not found: {path}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MessageHandlerUpdate {
    pub result: Value,
    pub event: Option<Value>,
    pub context: Option<Value>,
    pub variables: Option<Value>,
    pub metadata: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageHandlerKind {
    Signal,
    Query,
    Update,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MessageHandlerDefinition {
    Signal {
        name: String,
        node: String,
        payload: ValueExpression,
    },
    Query {
        name: String,
        result: ValueExpression,
    },
    Update {
        name: String,
        result: ValueExpression,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event: Option<ValueExpression>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context: Option<ValueExpression>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        variables: Option<ValueExpression>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<ValueExpression>,
    },
}

impl MessageHandlerDefinition {
    pub fn name(&self) -> &str {
        match self {
            Self::Signal { name, .. } | Self::Query { name, .. } | Self::Update { name, .. } => {
                name
            }
        }
    }

    pub const fn kind(&self) -> MessageHandlerKind {
        match self {
            Self::Signal { .. } => MessageHandlerKind::Signal,
            Self::Query { .. } => MessageHandlerKind::Query,
            Self::Update { .. } => MessageHandlerKind::Update,
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(self.name(), "message handler name")?;
        match self {
            Self::Signal { node, payload, .. } => {
                Component::validate(node, "signal handler node")?;
                Self::validate_expression(payload, "signal handler payload")
            }
            Self::Query { result, .. } => Self::validate_expression(result, "query handler result"),
            Self::Update {
                result,
                event,
                context,
                variables,
                metadata,
                ..
            } => {
                Self::validate_expression(result, "update handler result")?;
                for (field, expression) in [
                    ("event", event),
                    ("context", context),
                    ("variables", variables),
                    ("metadata", metadata),
                ] {
                    if let Some(expression) = expression {
                        Self::validate_expression(expression, &format!("update handler {field}"))?;
                    }
                }
                Ok(())
            }
        }
    }

    pub fn signal_payload(&self, context: &MessageHandlerContext<'_>) -> Result<Value, CoreError> {
        match self {
            Self::Signal { payload, .. } => context.evaluate(payload),
            _ => Err(CoreError::MessageHandlerUnavailable),
        }
    }

    pub fn query_result(&self, context: &MessageHandlerContext<'_>) -> Result<Value, CoreError> {
        match self {
            Self::Query { result, .. } => context.evaluate(result),
            _ => Err(CoreError::MessageHandlerUnavailable),
        }
    }

    pub fn update(
        &self,
        handler_context: &MessageHandlerContext<'_>,
    ) -> Result<MessageHandlerUpdate, CoreError> {
        let Self::Update {
            result,
            event,
            context,
            variables,
            metadata,
            ..
        } = self
        else {
            return Err(CoreError::MessageHandlerUnavailable);
        };
        Ok(MessageHandlerUpdate {
            result: handler_context.evaluate(result)?,
            event: event
                .as_ref()
                .map(|expression| handler_context.evaluate(expression))
                .transpose()?,
            context: context
                .as_ref()
                .map(|expression| handler_context.evaluate(expression))
                .transpose()?,
            variables: variables
                .as_ref()
                .map(|expression| handler_context.evaluate(expression))
                .transpose()?,
            metadata: metadata
                .as_ref()
                .map(|expression| handler_context.evaluate(expression))
                .transpose()?,
        })
    }

    fn validate_expression(expression: &ValueExpression, field: &str) -> Result<(), CoreError> {
        let ValueExpression::Path(path) = expression else {
            return Ok(());
        };
        let Some(path) = path.strip_prefix("$.") else {
            return Err(CoreError::InvalidCommand {
                reason: format!("{field} path must start with $."),
            });
        };
        let mut segments = path.split('.');
        let root = segments.next().unwrap_or_default();
        let selected = match root {
            "payload" => true,
            "snapshot" => matches!(
                segments.next(),
                Some("event" | "context" | "variables" | "metadata")
            ),
            _ => false,
        };
        if !selected || segments.any(str::is_empty) {
            return Err(CoreError::InvalidCommand {
                reason: format!("{field} path must select payload or a supported snapshot field"),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::CoreError;
    use crate::domain::workflow::{
        MessageHandlerContext, MessageHandlerDefinition, MessageHandlerKind, ValueExpression,
    };
    use serde_json::json;

    #[test]
    fn handler_kind_and_name_are_available_for_resolution() {
        // Arrange
        let handler = MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$.snapshot.variables.status".into()),
        };

        // Act
        let kind = handler.kind();
        let name = handler.name();

        // Assert
        assert_eq!(kind, MessageHandlerKind::Query);
        assert_eq!(name, "status");
    }

    #[test]
    fn query_handler_rejects_a_root_path_that_does_not_select_a_value() {
        // Arrange
        let handler = MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$".into()),
        };

        // Act
        let result = handler.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn handler_paths_reject_unknown_roots_and_empty_segments() {
        for path in ["$.secret", "$.snapshot.secret", "$.payload..token"] {
            let handler = MessageHandlerDefinition::Query {
                name: "status".into(),
                result: ValueExpression::Path(path.into()),
            };

            assert!(matches!(
                handler.validate(),
                Err(CoreError::InvalidCommand { .. })
            ));
        }
    }

    #[test]
    fn signal_handler_requires_a_valid_target_node() {
        // Arrange
        let handler = MessageHandlerDefinition::Signal {
            name: "refresh".into(),
            node: " ".into(),
            payload: ValueExpression::Path("$.payload".into()),
        };

        // Act
        let result = handler.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn query_expression_reads_the_committed_snapshot_without_mutating_it() {
        // Arrange
        let event = json!({"order": "o-17"});
        let context_value = json!({"tenant": "acme"});
        let variables = json!({"status": "approved"});
        let metadata = json!({});
        let payload = json!({});
        let handler = MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$.snapshot.variables.status".into()),
        };
        let handler_context = MessageHandlerContext {
            payload: &payload,
            event: &event,
            context: &context_value,
            variables: &variables,
            metadata: &metadata,
        };

        // Act
        let result = handler
            .query_result(&handler_context)
            .expect("query result");

        // Assert
        assert_eq!(result, json!("approved"));
        assert_eq!(variables["status"], json!("approved"));
    }

    #[test]
    fn update_expression_returns_explicit_state_changes_and_result() {
        // Arrange
        let event = json!({"order": "o-17"});
        let context_value = json!({});
        let variables = json!({"status": "pending"});
        let metadata = json!({});
        let payload = json!({"status": "approved"});
        let handler = MessageHandlerDefinition::Update {
            name: "setStatus".into(),
            result: ValueExpression::Path("$.payload.status".into()),
            event: None,
            context: None,
            variables: Some(ValueExpression::Path("$.payload".into())),
            metadata: None,
        };
        let handler_context = MessageHandlerContext {
            payload: &payload,
            event: &event,
            context: &context_value,
            variables: &variables,
            metadata: &metadata,
        };

        // Act
        let update = handler.update(&handler_context).expect("update result");

        // Assert
        assert_eq!(update.result, json!("approved"));
        assert_eq!(update.variables, Some(payload));
        assert_eq!(update.event, None);
    }
}
