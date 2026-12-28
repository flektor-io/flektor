use clap::Subcommand;
use serde_json::{Map, Value, json};

use crate::operation_error::OperationError;

const CATALOG: &str = include_str!("../../../../contracts/1.0.0/operation-catalog.json");

#[derive(Clone, Debug, Subcommand)]
pub enum OperatorCommand {
    /// List the operators that workflow nodes can use
    #[command(
        after_help = "Examples:\n  flektorctl operator list\n  flektorctl operator list --search http"
    )]
    List {
        /// Show only operators whose name or summary contains this text
        #[arg(long, value_name = "TEXT")]
        search: Option<String>,
    },
    /// Show the fields, limits, and examples of one operator
    #[command(after_help = "Examples:\n  flektorctl operator explain FLEKTOR.DATA_PLANE:LOAD")]
    Explain {
        /// Operator name, as in the operation field of a node
        name: String,
    },
}

impl OperatorCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::List { .. } => "operator list",
            Self::Explain { .. } => "operator explain",
        }
    }

    pub fn execute(self) -> Result<Value, OperationError> {
        let catalog: Value = serde_json::from_str(CATALOG).map_err(|_| OperationError::Internal)?;
        let operators = catalog
            .get("operations")
            .and_then(Value::as_array)
            .ok_or(OperationError::Internal)?;
        match self {
            Self::List { search } => {
                let search = search.unwrap_or_default();
                let rows = operators
                    .iter()
                    .filter(|operator| {
                        contains(operator, "name", &search)
                            || contains(operator, "summary", &search)
                    })
                    .map(|operator| {
                        json!({
                            "name": operator["name"],
                            "area": operator["area"],
                            "summary": operator["summary"],
                        })
                    })
                    .collect::<Vec<_>>();
                Ok(json!({"catalogVersion": catalog["version"], "operators": rows}))
            }
            Self::Explain { name } => operators
                .iter()
                .find(|operator| {
                    operator["name"]
                        .as_str()
                        .is_some_and(|known| known.eq_ignore_ascii_case(&name))
                })
                .map(explain)
                .ok_or_else(|| OperationError::OperatorNotFound {
                    names: operators
                        .iter()
                        .filter(|operator| contains(operator, "name", &name))
                        .filter_map(|operator| operator["name"].as_str())
                        .take(5)
                        .map(str::to_owned)
                        .collect(),
                    name,
                }),
        }
    }
}

fn contains(operator: &Value, field: &str, text: &str) -> bool {
    operator[field]
        .as_str()
        .is_some_and(|value| value.to_lowercase().contains(&text.to_lowercase()))
}

fn explain(operator: &Value) -> Value {
    json!({
        "name": operator["name"],
        "summary": operator["summary"],
        "description": operator["description"],
        "effect": operator["effect"]["class"],
        "since": operator["since"],
        "input": fields(&operator["inputSchema"]),
        "output": fields(&operator["outputSchema"]),
        "errors": operator["errors"],
        "examples": operator["examples"],
    })
}

/// The top-level fields of an object schema. Fields that are only required still appear.
fn fields(schema: &Value) -> Vec<Value> {
    let empty = Map::new();
    let properties = schema["properties"].as_object().unwrap_or(&empty);
    let required = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    required
        .iter()
        .copied()
        .chain(
            properties
                .keys()
                .map(String::as_str)
                .filter(|name| !required.contains(name)),
        )
        .map(|name| {
            let property = properties.get(name).unwrap_or(&Value::Null);
            let mut field = Map::new();
            field.insert("field".into(), name.into());
            field.insert("required".into(), required.contains(&name).into());
            for key in ["type", "enum", "default", "description"] {
                if let Some(value) = property.get(key) {
                    field.insert(key.into(), value.clone());
                }
            }
            Value::Object(field)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::commands::operator::OperatorCommand;
    use crate::operation_error::OperationError;

    #[test]
    fn every_listed_operator_can_be_explained() {
        // Arrange
        let list = OperatorCommand::List { search: None }
            .execute()
            .expect("list");
        let operators = list["operators"].as_array().expect("operators");

        // Act and assert
        assert!(!operators.is_empty());
        for operator in operators {
            let name = operator["name"].as_str().expect("name").to_lowercase();
            let detail = OperatorCommand::Explain { name }.execute().expect("detail");
            assert!(!detail["examples"].as_array().expect("examples").is_empty());
            assert!(detail["description"].is_string());
        }
    }

    #[test]
    fn an_unknown_operator_suggests_similar_names() {
        // Act
        let error = OperatorCommand::Explain {
            name: "data_plane".into(),
        }
        .execute()
        .expect_err("a partial name is not an operator");

        // Assert
        assert!(
            matches!(&error, OperationError::OperatorNotFound { names, .. } if !names.is_empty())
        );
        assert_eq!(error.exit_code().as_u8(), 3);
    }
}
