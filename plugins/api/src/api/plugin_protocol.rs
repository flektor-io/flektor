use serde::{Deserialize, Serialize};

/// Protocol identifier shared by plugin package manifests and sidecar handshakes.
pub const PROTOCOL_NAME: &str = "flektor.plugin.v1";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Package identity exchanged during the sidecar protocol handshake.
pub struct ConnectorPackageIdentity {
    /// Stable connector package identifier.
    pub package_id: String,
    /// Semantic version of the connector package.
    pub package_version: String,
    /// Protocol version implemented by the sidecar.
    pub protocol: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Wire manifest describing a sidecar package and its required host capabilities.
pub struct SidecarPackageManifest {
    /// Package identity and protocol version.
    pub identity: ConnectorPackageIdentity,
    /// Namespace that owns the package's operator kinds.
    pub namespace: String,
    /// Connector package API version supported by the sidecar.
    pub api_version: u32,
    /// Host capabilities the package may invoke.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Host services the package requires to run.
    #[serde(default)]
    pub required_services: Vec<String>,
    /// Permissions requested by the package.
    #[serde(default)]
    pub permissions: Vec<String>,
    /// Supported execution modes (`in_process`, `grpc`, or `wasm`).
    #[serde(default)]
    pub execution_modes: Vec<String>,
    /// Optional SHA-256 digest of the package's operator descriptors.
    #[serde(default)]
    pub operator_descriptors_digest: String,
}

impl SidecarPackageManifest {
    /// Validates identity, namespace, execution modes, and an optional descriptor digest.
    pub fn validate(&self) -> Result<(), String> {
        self.identity.validate()?;
        if self.namespace.trim().is_empty() || self.api_version == 0 {
            return Err("sidecar manifest requires namespace and api version".into());
        }
        if self.execution_modes.is_empty() {
            return Err("sidecar manifest requires an execution mode".into());
        }
        if self
            .capabilities
            .iter()
            .chain(self.required_services.iter())
            .chain(self.permissions.iter())
            .chain(self.execution_modes.iter())
            .any(|value| value.trim().is_empty())
        {
            return Err("sidecar manifest entries must not be empty".into());
        }
        if self
            .execution_modes
            .iter()
            .any(|mode| !matches!(mode.as_str(), "in_process" | "grpc" | "wasm"))
        {
            return Err("sidecar manifest contains an unsupported execution mode".into());
        }
        if !self.operator_descriptors_digest.is_empty() {
            let Some(digest) = self.operator_descriptors_digest.strip_prefix("sha256:") else {
                return Err("sidecar operator descriptor digest must be sha256".into());
            };
            if digest.len() != 64
                || !digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                || digest.bytes().any(|byte| byte.is_ascii_uppercase())
            {
                return Err("sidecar operator descriptor digest must be sha256".into());
            }
        }
        Ok(())
    }
}

impl ConnectorPackageIdentity {
    /// Creates an identity using the current [`PROTOCOL_NAME`].
    pub fn new(package_id: impl Into<String>, package_version: impl Into<String>) -> Self {
        Self {
            package_id: package_id.into(),
            package_version: package_version.into(),
            protocol: PROTOCOL_NAME.into(),
        }
    }

    /// Rejects empty identity components and unsupported protocol versions.
    pub fn validate(&self) -> Result<(), String> {
        if self.package_id.trim().is_empty() || self.package_version.trim().is_empty() {
            return Err("package identity requires id and version".into());
        }
        if self.protocol != PROTOCOL_NAME {
            return Err(format!("unsupported connector protocol {}", self.protocol));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::plugins::api::plugin_protocol::{
        ConnectorPackageIdentity, PROTOCOL_NAME, SidecarPackageManifest,
    };

    #[test]
    fn shared_plugin_protocol_fixture_is_consumed() {
        // Arrange
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/plugin-protocol.json"
        ))
        .expect("plugin protocol fixture");

        // Act
        let protocol = fixture["protocol"].as_str().expect("protocol");
        let identity = ConnectorPackageIdentity::new(
            fixture["package"]["id"].as_str().expect("package id"),
            fixture["package"]["version"]
                .as_str()
                .expect("package version"),
        );
        let cases = fixture["cases"].as_object().expect("cases");

        // Assert
        assert_eq!(protocol, PROTOCOL_NAME);
        assert!(identity.validate().is_ok());
        for required in [
            "handshake",
            "describe",
            "execute",
            "deadline",
            "cancellation",
            "capability",
            "artifact",
            "secret",
            "structuredError",
            "replay",
        ] {
            assert!(cases.contains_key(required), "missing {required}");
        }
        assert_eq!(
            fixture["cases"]["handshake"]["response"]["protocol"],
            PROTOCOL_NAME
        );
        assert_eq!(fixture["operator"]["kind"], "EXAMPLE.ECHO");
    }

    #[test]
    fn package_identity_validates_the_protocol_contract() {
        // Arrange
        let identity = ConnectorPackageIdentity::new("acme.test", "1.0.0");

        // Act
        let result = identity.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn package_identity_rejects_protocol_downgrades() {
        // Arrange
        let mut identity = ConnectorPackageIdentity::new("acme.test", "1.0.0");

        // Act
        identity.protocol = "flektor.plugin.v0".into();

        // Assert
        assert!(identity.validate().is_err());
    }

    #[test]
    fn sidecar_manifest_validates_wire_requirements() {
        // Arrange
        let manifest = SidecarPackageManifest {
            identity: ConnectorPackageIdentity::new("acme.test", "1.0.0"),
            namespace: "acme.test".into(),
            api_version: 1,
            execution_modes: vec!["grpc".into()],
            ..Default::default()
        };

        // Act
        let result = manifest.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn sidecar_manifest_rejects_empty_modes_and_invalid_digest() {
        // Arrange
        let mut manifest = SidecarPackageManifest {
            identity: ConnectorPackageIdentity::new("acme.test", "1.0.0"),
            namespace: "acme.test".into(),
            api_version: 1,
            ..Default::default()
        };

        // Act
        let missing_mode = manifest.validate();
        manifest.execution_modes.push("grpc".into());
        manifest.operator_descriptors_digest = "sha256:short".into();
        let invalid_digest = manifest.validate();

        // Assert
        assert!(missing_mode.is_err());
        assert!(invalid_digest.is_err());
    }
}
