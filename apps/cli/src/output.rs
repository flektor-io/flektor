use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

use crate::operation_error::OperationError;
use crate::ui::terminal::Terminal;
use crate::ui::view::View;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonPathToken {
    Field(String),
    Index(usize),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OutputFormat {
    Name,
    Table,
    Json,
    JsonPath(Vec<JsonPathToken>),
}

impl OutputFormat {
    /// Renders the result of a command. Empty text means that the format has nothing to show.
    pub fn render(
        &self,
        command: &str,
        data: &Value,
        terminal: &Terminal,
        now: DateTime<Utc>,
    ) -> Result<String, OperationError> {
        match self {
            Self::Table => Ok(View::new(terminal, now).render(command, data)),
            Self::Name => Ok(match data.as_str() {
                Some(text) => text.to_owned(),
                None => View::identifiers(data).join("\n"),
            }),
            Self::Json => serde_json::to_string_pretty(&envelope(command, data))
                .map_err(|_| OperationError::Output),
            Self::JsonPath(tokens) => {
                let selected =
                    select_json_path(data, tokens).ok_or(OperationError::JsonPathNotFound)?;
                serde_json::to_string_pretty(selected).map_err(|_| OperationError::Output)
            }
        }
    }

    /// Renders one event of a stream on one line. Events that the format cannot show are skipped.
    pub fn render_event(
        &self,
        command: &str,
        data: &Value,
    ) -> Result<Option<String>, OperationError> {
        let selected = match self {
            Self::Table | Self::Name => None,
            Self::Json => Some(envelope(command, data)),
            Self::JsonPath(tokens) => select_json_path(data, tokens).cloned(),
        };
        selected
            .map(|value| serde_json::to_string(&value).map_err(|_| OperationError::Output))
            .transpose()
    }
}

fn envelope(command: &str, data: &Value) -> Value {
    json!({
        "schemaVersion": 1,
        "command": command,
        "data": data,
    })
}

impl FromStr for OutputFormat {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "name" => Ok(Self::Name),
            "table" => Ok(Self::Table),
            "json" => Ok(Self::Json),
            value if value.starts_with("jsonpath=") => {
                parse_json_path(value.trim_start_matches("jsonpath=")).map(Self::JsonPath)
            }
            _ => Err("output must be name, table, json, or jsonpath=$...".into()),
        }
    }
}

impl Display for OutputFormat {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Name => formatter.write_str("name"),
            Self::Table => formatter.write_str("table"),
            Self::Json => formatter.write_str("json"),
            Self::JsonPath(tokens) => {
                formatter.write_str("jsonpath=$")?;
                for token in tokens {
                    match token {
                        JsonPathToken::Field(field) => write!(formatter, ".{field}")?,
                        JsonPathToken::Index(index) => write!(formatter, "[{index}]")?,
                    }
                }
                Ok(())
            }
        }
    }
}

pub fn parse_json_path(value: &str) -> Result<Vec<JsonPathToken>, String> {
    if !value.starts_with('$') {
        return Err("JSONPath must start with $".into());
    }
    let bytes = value.as_bytes();
    let mut index = 1;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                index += 1;
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                if start == index {
                    return Err("JSONPath field names must follow a dot".into());
                }
                tokens.push(JsonPathToken::Field(value[start..index].into()));
            }
            b'[' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index].is_ascii_digit() {
                    index += 1;
                }
                if start == index || index >= bytes.len() || bytes[index] != b']' {
                    return Err("JSONPath indexes must use [number]".into());
                }
                let item = value[start..index]
                    .parse::<usize>()
                    .map_err(|_| "JSONPath index is too large".to_owned())?;
                tokens.push(JsonPathToken::Index(item));
                index += 1;
            }
            _ => return Err("JSONPath supports only .field and [index]".into()),
        }
    }
    Ok(tokens)
}

fn select_json_path<'a>(value: &'a Value, tokens: &[JsonPathToken]) -> Option<&'a Value> {
    let mut current = value;
    for token in tokens {
        current = match token {
            JsonPathToken::Field(field) => current.get(field)?,
            JsonPathToken::Index(index) => current.get(*index)?,
        };
    }
    Some(current)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use serde_json::{Value, json};

    use crate::operation_error::OperationError;
    use crate::output::{OutputFormat, parse_json_path};
    use crate::ui::terminal::Terminal;

    fn render(format: &str, value: &Value) -> Result<String, OperationError> {
        format.parse::<OutputFormat>().expect("format").render(
            "execution count",
            value,
            &Terminal::piped(),
            Utc::now(),
        )
    }

    #[test]
    fn json_output_has_a_stable_versioned_envelope() {
        // Act
        let output = render("json", &json!({"count": 2})).expect("render");

        // Assert
        assert_eq!(
            serde_json::from_str::<Value>(&output).expect("valid JSON"),
            json!({"schemaVersion": 1, "command": "execution count", "data": {"count": 2}})
        );
    }

    #[test]
    fn stream_events_are_versioned_and_use_one_line() {
        // Act
        let line = OutputFormat::Json
            .render_event("execution watch", &json!({"cursor": 1}))
            .expect("render")
            .expect("line");

        // Assert
        assert_eq!(line.lines().count(), 1);
        assert!(line.contains("\"schemaVersion\":1") && line.contains("\"cursor\":1"));
    }

    #[test]
    fn json_path_selects_from_the_command_data() {
        // Arrange
        let value = json!({"executions": [{"status": "running"}]});

        // Act and assert
        assert_eq!(
            render("jsonpath=$.executions[0].status", &value).expect("value"),
            "\"running\""
        );
        assert!(matches!(
            render("jsonpath=$.missing", &value),
            Err(OperationError::JsonPathNotFound)
        ));
        assert!(parse_json_path("$.execution.id").is_ok());
    }

    #[test]
    fn name_output_has_only_identifiers_or_the_text_itself() {
        // Arrange
        let result = json!({
            "execution": {"execution": {"executionId": "execution-1"}},
            "status": "succeeded",
        });

        // Act and assert
        assert_eq!(render("name", &result).expect("name"), "execution-1");
        assert_eq!(
            render("name", &json!("graph TD\n  start")).expect("text"),
            "graph TD\n  start"
        );
        assert_eq!(render("name", &json!({"count": 2})).expect("empty"), "");
    }
}
