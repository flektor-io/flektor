//! Host-key-verified SSH commands and SFTP operations through host capabilities.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

#![cfg(feature = "ssh")]

extern crate self as ssh;

use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, OperatorDescriptor, OperatorError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const RUN_KIND: &str = "FLEKTOR.SSH:RUN";
pub const SFTP_KIND: &str = "FLEKTOR.SSH:SFTP";
pub const OWNER: &str = "flektor-ssh";
pub const EXEC_CAPABILITY: &str = "flektor.ssh.exec.v1";
pub const TRANSFER_CAPABILITY: &str = "flektor.ssh.transfer.v1";
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_TIMEOUT_MS: u64 = 300_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Run,
    Sftp,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SshConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub username: String,
    pub known_hosts: String,
    pub host_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argv: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

const fn default_port() -> u16 {
    22
}

const fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl SshConfig {
    pub fn validate(&self, operation: Operation) -> Result<(), OperatorError> {
        for (field, value) in [
            ("host", self.host.as_str()),
            ("username", self.username.as_str()),
            ("knownHosts", self.known_hosts.as_str()),
            ("hostKey", self.host_key.as_str()),
        ] {
            if value.trim().is_empty() || value.contains('\0') {
                return Err(OperatorError::invalid(format!(
                    "{} {field} is required and must not contain NUL bytes",
                    kind(operation)
                )));
            }
        }
        if self.port == 0 || self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(OperatorError::invalid(format!(
                "{} port or timeoutMs is outside the allowed range",
                kind(operation)
            )));
        }
        for (field, value) in [
            ("privateKey", self.private_key.as_deref()),
            ("password", self.password.as_deref()),
        ] {
            if let Some(value) = value
                && (!value.starts_with("@secret.") || value.len() == "@secret.".len())
            {
                return Err(OperatorError::invalid(format!(
                    "{} {field} must be a @secret.NAME reference",
                    kind(operation)
                )));
            }
        }
        match operation {
            Operation::Run => {
                if self.argv.as_deref().is_none_or(|argv| argv.is_empty()) {
                    return Err(OperatorError::invalid(format!(
                        "{RUN_KIND} argv is required"
                    )));
                }
                if let Some(argv) = self.argv.as_deref()
                    && (argv.len() > 128
                        || argv.iter().map(String::len).sum::<usize>() > 64 * 1024
                        || argv.iter().any(|argument| argument.contains('\0')))
                {
                    return Err(OperatorError::invalid(format!(
                        "{RUN_KIND} argv is outside the allowed bounds"
                    )));
                }
            }
            Operation::Sftp => {
                if !matches!(self.direction.as_deref(), Some("upload" | "download"))
                    || self.source.as_deref().is_none_or(str::is_empty)
                    || self.destination.as_deref().is_none_or(str::is_empty)
                {
                    return Err(OperatorError::invalid(format!(
                        "{SFTP_KIND} requires direction, source, and destination"
                    )));
                }
            }
        }
        if [self.source.as_deref(), self.destination.as_deref()]
            .into_iter()
            .flatten()
            .any(|value| value.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{} paths must not contain NUL bytes",
                kind(operation)
            )));
        }
        Ok(())
    }
}

fn kind(operation: Operation) -> &'static str {
    match operation {
        Operation::Run => RUN_KIND,
        Operation::Sftp => SFTP_KIND,
    }
}

pub fn run_descriptor() -> OperatorDescriptor {
    descriptor(Operation::Run)
}

pub fn sftp_descriptor() -> OperatorDescriptor {
    descriptor(Operation::Sftp)
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned SSH capability."
)]
fn descriptor(operation: Operation) -> OperatorDescriptor {
    let (operator_kind, label, capability) = match operation {
        Operation::Run => (RUN_KIND, "SSH command", EXEC_CAPABILITY),
        Operation::Sftp => (SFTP_KIND, "SFTP transfer", TRANSFER_CAPABILITY),
    };
    let required = match operation {
        Operation::Run => vec!["host", "username", "knownHosts", "hostKey", "argv"],
        Operation::Sftp => vec![
            "host",
            "username",
            "knownHosts",
            "hostKey",
            "direction",
            "source",
            "destination",
        ],
    };
    OperatorDescriptor {
        kind: operator_kind.into(),
        schema_version: 2,
        label: label.into(),
        description: "Executes a host-key-verified SSH operation through the Host provider.".into(),
        category: "system".into(),
        icon: "terminal".into(),
        config_schema: json!({
            "type": "object",
            "required": required,
            "properties": {
                "host": {"type": "string"},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                "username": {"type": "string"},
                "knownHosts": {"type": "string"},
                "hostKey": {"type": "string"},
                "privateKey": {"type": "string", "pattern": "^@secret\\."},
                "password": {"type": "string", "pattern": "^@secret\\."},
                "argv": {"type": "array", "minItems": 1, "items": {"type": "string"}},
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "direction": {"type": "string", "enum": ["upload", "download"]},
                "timeoutMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMEOUT_MS}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        output_schema: match operation {
            Operation::Run => json!({
                "type": "object",
                "required": ["exitCode", "stdout", "stderr", "stdoutTruncated", "stderrTruncated"],
                "properties": {
                    "exitCode": {"type": "integer"},
                    "stdout": {"type": "string"},
                    "stderr": {"type": "string"},
                    "stdoutTruncated": {"type": "boolean"},
                    "stderrTruncated": {"type": "boolean"}
                }
            }),
            Operation::Sftp => json!({
                "type": "object",
                "required": ["transferredBytes"],
                "properties": {"transferredBytes": {"type": "integer", "minimum": 0}}
            }),
        }
        .as_object()
        .cloned()
        .unwrap_or_default(),
        graph_rules: json!({"terminal": false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![capability.into(), "host-key-verification".into()],
        required_ports: vec!["ssh".into(), "secrets".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(capability).expect("versioned SSH capability"),
        ],
        effect: Some(EffectDeclaration {
            class: Some(EffectClass::AtLeastOnce),
            key_placement: Some("host capability invocation context".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub struct SshConnector;

#[cfg(test)]
mod tests {
    use crate::ssh::{Operation, SshConfig};

    fn config() -> SshConfig {
        SshConfig {
            host: "example.com".into(),
            port: 22,
            username: "runner".into(),
            known_hosts: "known".into(),
            host_key: "ssh-ed25519 256 xx".into(),
            private_key: Some("@secret.KEY".into()),
            password: None,
            argv: Some(vec!["true".into()]),
            source: None,
            destination: None,
            direction: None,
            timeout_ms: 1000,
        }
    }

    #[test]
    fn run_validation_accepts_host_key_and_secret_handle() {
        let result = config().validate(Operation::Run);

        assert!(result.is_ok());
    }

    #[test]
    fn sftp_validation_requires_direction_and_paths() {
        let mut value = config();
        value.argv = None;

        let result = value.validate(Operation::Sftp);

        assert!(result.is_err());
    }

    #[test]
    fn run_validation_rejects_nul_bytes_in_argv() {
        // Arrange
        let mut value = config();
        value.argv = Some(vec!["printf".into(), "bad\0argument".into()]);

        // Act
        let result = value.validate(Operation::Run);

        // Assert
        assert!(result.is_err());
    }
}
