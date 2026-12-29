use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum number of arguments supported by an application expression function.
pub const MAX_EXPRESSION_FUNCTION_ARGS: u8 = 16;

/// A versioned application function a workflow may call from an expression.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowFunction {
    /// Qualified application-owned name.
    pub name: String,
    /// Application-selected implementation version.
    pub version: String,
    /// Number of positional arguments accepted by the function.
    pub args: u8,
    /// Optional JSON Schema for positional function arguments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_schema: Option<Vec<Value>>,
    /// Optional JSON Schema for the function result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<Value>,
}

impl WorkflowFunction {
    /// Checks the stable name, version, and argument-count contract.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !valid_function_name(&self.name) {
            return Err("function name must be a qualified application name");
        }
        if self.version.trim().is_empty() {
            return Err("function version must not be empty");
        }
        if self.args > MAX_EXPRESSION_FUNCTION_ARGS {
            return Err("function argument count exceeds the supported maximum of 16");
        }
        if self
            .args_schema
            .as_ref()
            .is_some_and(|schemas| schemas.len() != usize::from(self.args))
        {
            return Err("function argument schemas must match the declared argument count");
        }
        Ok(())
    }
}

fn valid_function_name(name: &str) -> bool {
    let mut segments = name.split('.');
    let Some(namespace) = segments.next() else {
        return false;
    };
    if namespace == "flektor" || namespace == "core" || !valid_segment(namespace, false) {
        return false;
    }
    let mut qualified = false;
    segments.all(|segment| {
        qualified = true;
        valid_segment(segment, true)
    }) && qualified
}

fn valid_segment(segment: &str, allow_uppercase: bool) -> bool {
    let mut chars = segment.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let first_valid = first.is_ascii_lowercase() || (allow_uppercase && first.is_ascii_uppercase());
    first_valid && chars.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

#[cfg(test)]
mod tests {
    use super::WorkflowFunction;
    use serde_json::json;

    fn declaration(name: &str, version: &str, args: u8) -> WorkflowFunction {
        WorkflowFunction {
            name: name.into(),
            version: version.into(),
            args,
            args_schema: None,
            result_schema: None,
        }
    }

    #[test]
    fn validates_qualified_names_versions_and_arity() {
        assert!(
            declaration("app.frenchInstallment", "1", 3)
                .validate()
                .is_ok()
        );
        assert!(declaration("app", "1", 0).validate().is_err());
        assert!(declaration("flektor.internal", "1", 0).validate().is_err());
        assert!(declaration("core.math", "1", 0).validate().is_err());
        assert!(declaration("app.call", " ", 0).validate().is_err());
        assert!(declaration("app.call", "1", 17).validate().is_err());
    }

    #[test]
    fn argument_schemas_must_match_declared_arity() {
        let mut declaration = declaration("app.call", "1", 2);
        declaration.args_schema = Some(vec![json!({"type":"number"})]);
        assert!(declaration.validate().is_err());
    }
}
