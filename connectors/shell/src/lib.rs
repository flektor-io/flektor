//! Bounded shell process execution with explicit host-side policy enforcement.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as shell;

use std::collections::BTreeMap;

use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, OperatorDescriptor, OperatorError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const KIND: &str = "FLEKTOR.SHELL:RUN";
pub const CAPABILITY: &str = "flektor.shell.run.v1";
pub const OWNER: &str = "flektor-shell";
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 1024 * 1024;
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_TIMEOUT_MS: u64 = 300_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ShellConfig {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_environment: BTreeMap<String, String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
}

const fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

const fn default_max_output_bytes() -> usize {
    DEFAULT_MAX_OUTPUT_BYTES
}

impl ShellConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.command.trim().is_empty() || self.command.contains('\0') {
            return Err(OperatorError::invalid(format!(
                "{KIND} command is required"
            )));
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(OperatorError::invalid(format!(
                "{KIND} timeoutMs is outside the allowed range"
            )));
        }
        if self.max_output_bytes == 0 || self.max_output_bytes > MAX_OUTPUT_BYTES {
            return Err(OperatorError::invalid(format!(
                "{KIND} maxOutputBytes is outside the allowed range"
            )));
        }
        if self.args.iter().any(|argument| argument.contains('\0'))
            || self
                .working_directory
                .as_deref()
                .is_some_and(|path| path.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} arguments and workingDirectory must not contain NUL bytes"
            )));
        }
        for (name, value) in &self.environment {
            validate_environment_name(name)?;
            if value.contains('\0') {
                return Err(OperatorError::invalid(format!(
                    "{KIND} environment values must not contain NUL bytes"
                )));
            }
        }
        for (name, reference) in &self.secret_environment {
            validate_environment_name(name)?;
            if !reference.starts_with("@secret.") || reference.len() == "@secret.".len() {
                return Err(OperatorError::invalid(format!(
                    "{KIND} secretEnvironment values must be @secret.NAME references"
                )));
            }
        }
        Ok(())
    }
}

fn validate_environment_name(name: &str) -> Result<(), OperatorError> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(OperatorError::invalid(format!(
            "{KIND} environment names must use ASCII letters, digits, and underscores"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellOutput {
    pub exit_code: Option<i32>,
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned shell capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Shell command".into(),
        description: "Executes a bounded command in the isolated connector sidecar.".into(),
        category: "system".into(),
        icon: "terminal".into(),
        config_schema: json!({
            "type": "object",
            "required": ["command"],
            "properties": {
                "command": {"type": "string", "minLength": 1},
                "args": {"type": "array", "items": {"type": "string"}},
                "workingDirectory": {"type": "string"},
                "environment": {"type": "object", "additionalProperties": {"type": "string"}},
                "secretEnvironment": {"type": "object", "additionalProperties": {"type": "string", "pattern": "^@secret\\."}},
                "timeoutMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMEOUT_MS},
                "maxOutputBytes": {"type": "integer", "minimum": 1, "maximum": MAX_OUTPUT_BYTES}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        output_schema: json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal": false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![CAPABILITY.into(), "process".into(), "bounded".into()],
        required_ports: vec!["secrets".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(CAPABILITY).expect("versioned shell capability"),
        ],
        error_codes: vec![
            "FLEKTOR.SHELL.POLICY_DENIED".into(),
            "FLEKTOR.SHELL.TIMEOUT".into(),
            "FLEKTOR.SHELL.OUTPUT_LIMIT".into(),
        ],
        effect: Some(EffectDeclaration {
            class: Some(EffectClass::AtLeastOnce),
            key_placement: Some("FLEKTOR_EFFECT_KEY environment variable".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub struct ShellConnector;

#[cfg(test)]
mod tests {
    use crate::shell::ShellConfig;
    use std::collections::BTreeMap;

    fn config() -> ShellConfig {
        ShellConfig {
            command: "printf".into(),
            args: vec!["hello".into()],
            working_directory: None,
            environment: BTreeMap::new(),
            secret_environment: BTreeMap::new(),
            timeout_ms: 1_000,
            max_output_bytes: 32,
        }
    }

    #[test]
    fn config_accepts_bounded_command() {
        let result = config().validate();

        assert!(result.is_ok());
    }

    #[test]
    fn config_rejects_inline_secret_value() {
        let mut value = config();
        value
            .secret_environment
            .insert("TOKEN".into(), "value".into());

        let result = value.validate();

        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_nul_bytes_in_structured_arguments() {
        // Arrange
        let mut value = config();
        value.args.push("invalid\0argument".into());

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }
}
