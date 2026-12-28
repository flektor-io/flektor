use serde_json::Error;

/// Explains why JSON data did not match a declared shape, without repeating its values.
pub struct DecodeIssue<'a>(pub &'a Error);

impl DecodeIssue<'_> {
    /// Returns the problem with the names of the fields involved and the expected shape.
    ///
    /// Field names come from the author of the document. Values do not appear in the text.
    pub fn safe_message(&self) -> String {
        let text = self.0.to_string();
        let text = text.split(" at line ").next().unwrap_or(&text);
        if text.starts_with("missing field ")
            || text.starts_with("unknown field ")
            || text.starts_with("duplicate field ")
        {
            return text.to_owned();
        }
        let Some((_, expected)) = text.rsplit_once(", expected ") else {
            return "the value is not valid".into();
        };
        let problem = if text.starts_with("unknown variant ") {
            "unknown option"
        } else if let Some(found) = text.strip_prefix("invalid type: ") {
            let kind = found.split(['`', '"', ',']).next().unwrap_or_default();
            return [kind.trim(), " found, expected ", expected].concat();
        } else {
            "the value is not valid"
        };
        [problem, ", expected ", expected].concat()
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde_json::{Value, json};

    use crate::domain::utils::DecodeIssue;

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    #[expect(dead_code, reason = "The test only decodes the fields")]
    struct Wait {
        duration_ms: u64,
        #[serde(default)]
        mode: Mode,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Mode {
        #[default]
        Timer,
        Event,
    }

    fn issue(value: Value) -> String {
        let error = serde_json::from_value::<Wait>(value).expect_err("invalid document");
        DecodeIssue(&error).safe_message()
    }

    #[test]
    fn the_message_names_fields_and_types_but_never_values() {
        // Arrange
        let documents = [
            json!({}),
            json!({"durationMs": 1, "durationMS": 2}),
            json!({"durationMs": "private, expected"}),
            json!({"durationMs": 1, "mode": "private"}),
        ];

        // Act
        let messages = documents.map(issue);

        // Assert
        assert_eq!(messages[0], "missing field `durationMs`");
        assert_eq!(
            messages[1],
            "unknown field `durationMS`, expected `durationMs` or `mode`"
        );
        assert_eq!(messages[2], "string found, expected u64");
        assert_eq!(messages[3], "unknown option, expected `timer` or `event`");
    }
}
