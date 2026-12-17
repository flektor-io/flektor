//! Bounded Docker execution with explicit daemon access grants.
//!
//! This crate owns workflow-facing kinds, configuration validation, limits, schemas, and neutral
//! contracts. Concrete I/O and credential resolution belong to the co-located provider package
//! when this connector uses external services; deterministic connectors keep execution in-process.
//!
//! The package is an internal workspace component built on `flektor_plugin_sdk`. Its operators are
//! registered by the host, which supplies required capabilities, secrets, and execution policy.

extern crate self as docker;

use std::collections::BTreeMap;

use flektor_plugin_sdk::{
    CapabilityRequirement, EffectClass, EffectDeclaration, OperatorDescriptor, OperatorError,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const KIND: &str = "FLEKTOR.DOCKER:RUN";
pub const CAPABILITY: &str = "flektor.docker.run.v1";
pub const OWNER: &str = "flektor-docker";
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 1024 * 1024;
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_TIMEOUT_MS: u64 = 300_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PullPolicy {
    Never,
    #[default]
    IfNotPresent,
    Always,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DockerNetworkMode {
    #[default]
    None,
    Bridge,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DockerMount {
    pub source: String,
    pub target: String,
    #[serde(default = "default_mount_read_only")]
    pub read_only: bool,
}

const fn default_mount_read_only() -> bool {
    true
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DockerConfig {
    pub image: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_environment: BTreeMap<String, String>,
    #[serde(default)]
    pub pull_policy: PullPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_socket: Option<String>,
    pub memory_bytes: u64,
    pub cpu_nano_cpus: u64,
    pub pids_limit: u32,
    pub writable_bytes: u64,
    #[serde(default)]
    pub mounts: Vec<DockerMount>,
    #[serde(default)]
    pub network_mode: DockerNetworkMode,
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

impl DockerConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        let Some((image, digest)) = self.image.rsplit_once("@sha256:") else {
            return Err(OperatorError::invalid(format!(
                "{KIND} image must include a sha256 digest"
            )));
        };
        if !Self::is_valid_repository(image)
            || image.trim() != image
            || image
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte == b'\0')
            || image.contains('?')
            || image.contains('#')
            || digest.len() != 64
            || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
            || digest.bytes().any(|byte| byte.is_ascii_uppercase())
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} image digest is invalid"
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
        if self.memory_bytes == 0
            || self.cpu_nano_cpus == 0
            || self.pids_limit == 0
            || self.writable_bytes == 0
            || self.mounts.len() > 64
            || self.args.len().saturating_add(self.command.len()) > 256
            || self.environment.len() > 256
            || self.secret_environment.len() > 64
            || self
                .args
                .iter()
                .chain(self.command.iter())
                .any(|value| value.len() > 16 * 1024)
            || self
                .environment
                .values()
                .any(|value| value.len() > 16 * 1024)
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} resource limits and mount count must be bounded and nonzero"
            )));
        }
        if self
            .args
            .iter()
            .chain(self.command.iter())
            .any(|value| value.contains('\0'))
            || self
                .daemon_socket
                .as_deref()
                .is_some_and(|path| path.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} arguments and daemonSocket must not contain NUL bytes"
            )));
        }
        for (name, value) in &self.environment {
            if !Self::is_valid_environment_name(name) {
                return Err(OperatorError::invalid(format!(
                    "{KIND} environment names must use ASCII letters, digits, and underscores"
                )));
            }
            if value.contains('\0') {
                return Err(OperatorError::invalid(format!(
                    "{KIND} environment values must not contain NUL bytes"
                )));
            }
        }
        for (name, reference) in &self.secret_environment {
            if !Self::is_valid_environment_name(name) {
                return Err(OperatorError::new(
                    "FLEKTOR.DOCKER.SECRET_INVALID",
                    "secret environment name is invalid",
                ));
            }
            if !reference.starts_with("@secret.") || reference.len() == "@secret.".len() {
                return Err(OperatorError::invalid(format!(
                    "{KIND} secretEnvironment values must be @secret.NAME references"
                )));
            }
            let file_variable = format!("{name}_FILE");
            if self.environment.contains_key(&file_variable) {
                return Err(OperatorError::invalid(format!(
                    "{KIND} environment must not override a secret file variable"
                )));
            }
        }
        if self
            .mounts
            .iter()
            .any(|mount| mount.source.contains('\0') || mount.target.contains('\0'))
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} mount paths must not contain NUL bytes"
            )));
        }
        if let Some(path) = &self.daemon_socket
            && (path.trim().is_empty() || !path.starts_with('/'))
        {
            return Err(OperatorError::invalid(format!(
                "{KIND} daemonSocket must be an absolute path"
            )));
        }
        Ok(())
    }

    fn is_valid_environment_name(name: &str) -> bool {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    }

    fn is_valid_repository(repository: &str) -> bool {
        if repository.is_empty() || repository.contains('@') {
            return false;
        }
        let mut segments = repository.split('/');
        let Some(first) = segments.next() else {
            return false;
        };
        if first.is_empty() {
            return false;
        }
        if first.contains(':') {
            let Some((host, port)) = first.split_once(':') else {
                return false;
            };
            if segments.clone().next().is_none()
                || host.is_empty()
                || port.is_empty()
                || !port.bytes().all(|byte| byte.is_ascii_digit())
                || !Self::is_repository_segment(host)
            {
                return false;
            }
        } else if !Self::is_repository_segment(first) {
            return false;
        }
        segments.all(Self::is_repository_segment)
    }

    fn is_repository_segment(segment: &str) -> bool {
        !segment.is_empty()
            && segment.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
            })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DockerOutput {
    pub exit_code: Option<i32>,
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    #[serde(default)]
    pub oom_killed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned Docker capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Docker container".into(),
        description: "Runs a digest-pinned container with explicit daemon access.".into(),
        category: "system".into(),
        icon: "container".into(),
        config_schema: json!({
            "type": "object",
            "required": ["image", "memoryBytes", "cpuNanoCpus", "pidsLimit", "writableBytes"],
            "properties": {
                "image": {"type": "string", "pattern": "^(?:[a-z0-9._-]+(?::[0-9]+)?/)?[a-z0-9._-]+(?:/[a-z0-9._-]+)*@sha256:[0-9a-f]{64}$"},
                "args": {"type": "array", "items": {"type": "string"}},
                "command": {"type": "array", "items": {"type": "string"}},
                "environment": {"type": "object", "additionalProperties": {"type": "string"}},
                "secretEnvironment": {"type": "object", "additionalProperties": {"type": "string", "pattern": "^@secret\\."}},
                "pullPolicy": {"type": "string", "enum": ["never", "if_not_present", "always"]},
                "daemonSocket": {"type": "string"},
                "memoryBytes": {"type": "integer", "minimum": 1},
                "cpuNanoCpus": {"type": "integer", "minimum": 1},
                "pidsLimit": {"type": "integer", "minimum": 1},
                "writableBytes": {"type": "integer", "minimum": 1},
                "mounts": {"type": "array", "maxItems": 64, "items": {"type": "object", "required": ["source", "target"], "properties": {"source": {"type": "string"}, "target": {"type": "string"}, "readOnly": {"type": "boolean", "default": true}}, "additionalProperties": false}},
                "networkMode": {"type": "string", "enum": ["none", "bridge"], "default": "none"},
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
        capabilities: vec![CAPABILITY.into(), "process".into(), "container".into(), "bounded".into()],
        required_ports: vec!["secrets".into()],
        capability_requirements: vec![
            CapabilityRequirement::standard(CAPABILITY).expect("versioned Docker capability"),
        ],
        error_codes: vec![
            "FLEKTOR.DOCKER.POLICY_DENIED".into(),
            "FLEKTOR.DOCKER.TIMEOUT".into(),
            "FLEKTOR.DOCKER.OUTPUT_LIMIT".into(),
        ],
        effect: Some(EffectDeclaration {
            class: Some(EffectClass::AtLeastOnce),
            key_placement: Some("host capability invocation context".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub struct DockerConnector;

#[cfg(test)]
mod tests {
    use crate::docker::{DockerConfig, DockerNetworkMode, PullPolicy};
    use std::collections::BTreeMap;

    fn config() -> DockerConfig {
        DockerConfig {
            image: "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into(),
            args: Vec::new(),
            command: vec!["true".into()],
            environment: BTreeMap::new(),
            secret_environment: BTreeMap::new(),
            pull_policy: PullPolicy::Never,
            daemon_socket: None,
            memory_bytes: 1024 * 1024,
            cpu_nano_cpus: 500_000_000,
            pids_limit: 16,
            writable_bytes: 1024 * 1024,
            mounts: Vec::new(),
            network_mode: DockerNetworkMode::None,
            timeout_ms: 1_000,
            max_output_bytes: 32,
        }
    }

    #[test]
    fn config_accepts_digest_pinned_image() {
        // Arrange
        let config = config();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn config_accepts_a_simple_repository_and_registry_port_digest() {
        // Arrange
        let mut config = config();
        config.image =
            "registry.local:5000/team/worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn config_rejects_unpinned_image() {
        // Arrange
        let mut config = config();
        config.image = "alpine:latest".into();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_a_digest_reference_that_also_contains_a_mutable_tag() {
        // Arrange
        let mut config = config();
        config.image =
            "alpine:latest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into();

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn config_rejects_secret_file_environment_override() {
        // Arrange
        let mut config = config();
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.token".into());
        config
            .environment
            .insert("TOKEN_FILE".into(), "/tmp/override".into());

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
    }
}
