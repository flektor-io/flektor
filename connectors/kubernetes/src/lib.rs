//! Kubernetes job declarations executed through a host capability provider.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

#![cfg(feature = "kubernetes")]

extern crate self as kubernetes;

use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, OperatorDescriptor, OperatorError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const KIND: &str = "FLEKTOR.KUBERNETES:RUN";
pub const OWNER: &str = "flektor-kubernetes";
pub const CAPABILITY: &str = "flektor.kubernetes.run.v1";
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_TIMEOUT_MS: u64 = 300_000;
pub const MAX_COMMAND_ARGUMENTS: usize = 128;
pub const MAX_COMMAND_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_LOG_BYTES: usize = 64 * 1024;
pub const MAX_LOG_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesConfig {
    pub image: String,
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub job_name: String,
    pub service_account_name: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub secret_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kubeconfig: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_log_bytes")]
    pub max_log_bytes: usize,
}

fn default_namespace() -> String {
    "default".into()
}

const fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

const fn default_max_log_bytes() -> usize {
    DEFAULT_MAX_LOG_BYTES
}

impl KubernetesConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        validate_digest(&self.image)?;
        validate_dns_name(&self.namespace, "namespace", 63)?;
        validate_dns_label(&self.job_name, "jobName", 40)?;
        validate_dns_name(&self.service_account_name, "serviceAccountName", 63)?;
        if self.secret_names.len() > 32
            || self.secret_names.iter().enumerate().any(|(index, name)| {
                validate_dns_name(name, "secretNames", 253).is_err()
                    || self.secret_names[..index].contains(name)
            })
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} secretNames is invalid"
            )));
        }
        let command_bytes = self
            .command
            .iter()
            .chain(&self.args)
            .fold(0_usize, |total, value| total.saturating_add(value.len()));
        if self.command.len().saturating_add(self.args.len()) > MAX_COMMAND_ARGUMENTS
            || command_bytes > MAX_COMMAND_BYTES
            || self
                .command
                .iter()
                .chain(&self.args)
                .any(|value| value.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} command and args exceed the allowed limits"
            )));
        }
        if self
            .kubeconfig
            .as_deref()
            .is_some_and(|value| !value.starts_with("@secret.") || value.len() == "@secret.".len())
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} kubeconfig must be a @secret.NAME reference"
            )));
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(OperatorError::invalid(format!(
                "{KIND} timeoutMs is outside the allowed range"
            )));
        }
        if self.max_log_bytes == 0 || self.max_log_bytes > MAX_LOG_BYTES {
            return Err(OperatorError::invalid(format!(
                "{KIND} maxLogBytes is outside the allowed range"
            )));
        }
        Ok(())
    }
}

fn validate_digest(image: &str) -> Result<(), OperatorError> {
    let Some((name, digest)) = image.rsplit_once("@sha256:") else {
        return Err(OperatorError::invalid(format!(
            "{KIND} image must be pinned to a sha256 digest"
        )));
    };
    if !valid_repository_name(name)
        || digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(OperatorError::invalid(format!(
            "{KIND} image digest is invalid"
        )));
    }
    Ok(())
}

fn valid_repository_name(value: &str) -> bool {
    let Some(last_component) = value.rsplit('/').next() else {
        return false;
    };
    if value.is_empty()
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('@')
        || last_component.contains(':')
        || value.split('/').any(str::is_empty)
        || value.bytes().any(|byte| {
            !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-:/".contains(&byte))
        })
    {
        return false;
    }
    value.split('/').skip(1).all(|component| {
        component
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            && component
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
    })
}

fn validate_dns_name(value: &str, field: &str, maximum: usize) -> Result<(), OperatorError> {
    if value.is_empty()
        || value.len() > maximum
        || value.split('.').any(|label| !is_dns_label(label))
    {
        return Err(OperatorError::invalid(format!("{KIND} {field} is invalid")));
    }
    Ok(())
}

fn validate_dns_label(value: &str, field: &str, maximum: usize) -> Result<(), OperatorError> {
    if value.len() > maximum || !is_dns_label(value) {
        return Err(OperatorError::invalid(format!("{KIND} {field} is invalid")));
    }
    Ok(())
}

fn is_dns_label(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric)
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned Kubernetes capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Kubernetes job".into(),
        description:
            "Runs a digest-pinned Kubernetes workload through the host capability boundary.".into(),
        category: "system".into(),
        icon: "kubernetes".into(),
        config_schema: json!({
            "type": "object",
            "required": ["image", "jobName", "serviceAccountName"],
            "properties": {
                "image": {"type": "string", "pattern": "@sha256:[0-9a-f]{64}$"},
                "namespace": {"type": "string"},
                "jobName": {"type": "string", "maxLength": 40, "pattern": "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"},
                "serviceAccountName": {"type": "string", "maxLength": 63, "pattern": "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"},
                "command": {"type": "array", "maxItems": MAX_COMMAND_ARGUMENTS, "items": {"type": "string", "maxLength": MAX_COMMAND_BYTES}},
                "args": {"type": "array", "maxItems": MAX_COMMAND_ARGUMENTS, "items": {"type": "string", "maxLength": MAX_COMMAND_BYTES}},
                "secretNames": {"type": "array", "maxItems": 32, "items": {"type": "string"}},
                "kubeconfig": {"type": "string", "pattern": "^@secret\\."},
                "timeoutMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMEOUT_MS},
                "maxLogBytes": {"type": "integer", "minimum": 1, "maximum": MAX_LOG_BYTES}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        output_schema: json!({
            "type": "object",
            "properties": {
                "exitCode": {"type": ["integer", "null"]},
                "logTail": {"type": "string"},
                "logTruncated": {"type": "boolean"},
                "artifactReferences": {"type": "array"}
            }
        })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        graph_rules: json!({"terminal": false})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        capabilities: vec![CAPABILITY.into(), "kubernetes".into(), "bounded".into()],
        required_ports: vec!["kubernetes".into(), "secrets".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(CAPABILITY).expect("versioned Kubernetes capability"),
        ],
        effect: Some(EffectDeclaration {
            class: Some(EffectClass::AtLeastOnce),
            key_placement: Some("host capability invocation context".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub struct KubernetesConnector;

#[cfg(test)]
mod tests {
    use crate::kubernetes::{KubernetesConfig, MAX_COMMAND_BYTES};

    fn config() -> KubernetesConfig {
        KubernetesConfig {
            image: "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            namespace: "default".into(),
            job_name: "job".into(),
            service_account_name: "worker".into(),
            command: Vec::new(),
            args: Vec::new(),
            secret_names: Vec::new(),
            kubeconfig: Some("@secret.KUBECONFIG".into()),
            timeout_ms: 1_000,
            max_log_bytes: 4,
        }
    }

    #[test]
    fn config_accepts_secret_handle_and_digest() {
        // Arrange
        let config = config();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn config_rejects_latest_image() {
        // Arrange
        let mut value = config();
        value.image = "registry.example/job:latest".into();

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_job_names_that_are_not_kubernetes_prefixes() {
        // Arrange
        let mut value = config();
        value.job_name = "Bad.Name".into();

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_duplicate_secret_names() {
        // Arrange
        let mut value = config();
        value.secret_names = vec!["job-secret".into(), "job-secret".into()];

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_a_mutable_tag_even_when_the_image_also_has_a_digest() {
        // Arrange
        let mut value = config();
        value.image = "registry.example/job:latest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into();

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_unbounded_command_and_argument_payloads() {
        // Arrange
        let mut value = config();
        value.args = vec!["x".repeat(MAX_COMMAND_BYTES + 1)];

        // Act
        let result = value.validate();

        // Assert
        assert!(result.is_err());
    }
}
