use std::fmt;
#[cfg(feature = "plugin-manager")]
use std::path::{Path, PathBuf};

use subtle::ConstantTimeEq;

/// Proof that an installed sidecar executable passed signed package and consent verification.
#[cfg(feature = "plugin-manager")]
#[cfg_attr(docsrs, doc(cfg(feature = "plugin-manager")))]
pub struct VerifiedPluginInstall {
    executable_path: PathBuf,
    executable_sha256: String,
    descriptors_sha256: Option<String>,
    package_identity: Option<VerifiedPackageIdentity>,
}

#[cfg(feature = "plugin-manager")]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(docsrs, doc(cfg(feature = "plugin-manager")))]
/// Verified package identity bound to an installed sidecar artifact.
pub struct VerifiedPackageIdentity {
    package_id: String,
    version: String,
    target_triple: String,
    artifact_sha256: String,
}

#[cfg(feature = "plugin-manager")]
impl VerifiedPackageIdentity {
    /// Returns the stable identifier of the verified package.
    pub fn package_id(&self) -> &str {
        &self.package_id
    }

    /// Returns the semantic version of the verified package.
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns the target triple for the verified executable artifact.
    pub fn target_triple(&self) -> &str {
        &self.target_triple
    }

    /// Returns the SHA-256 digest of the verified executable artifact.
    pub fn artifact_sha256(&self) -> &str {
        &self.artifact_sha256
    }
}

#[cfg(feature = "plugin-manager")]
macro_rules! verified_plugin_install_methods {
    ($visibility:vis) => {
        #[doc(hidden)]
        $visibility fn from_verified_install(
            executable_path: PathBuf,
            executable_sha256: String,
        ) -> Self {
            Self {
                executable_path,
                executable_sha256,
                descriptors_sha256: None,
                package_identity: None,
            }
        }

        #[doc(hidden)]
        $visibility fn from_verified_install_with_descriptors(
            executable_path: PathBuf,
            executable_sha256: String,
            descriptors_sha256: String,
        ) -> Self {
            Self {
                executable_path,
                executable_sha256,
                descriptors_sha256: Some(descriptors_sha256),
                package_identity: None,
            }
        }

        #[doc(hidden)]
        $visibility fn from_verified_package(
            executable_path: PathBuf,
            executable_sha256: String,
            descriptors_sha256: String,
            package_id: String,
            version: String,
            target_triple: String,
            artifact_sha256: String,
        ) -> Self {
            Self {
                executable_path,
                executable_sha256,
                descriptors_sha256: Some(descriptors_sha256),
                package_identity: Some(VerifiedPackageIdentity {
                    package_id,
                    version,
                    target_triple,
                    artifact_sha256,
                }),
            }
        }

        #[doc(hidden)]
        $visibility fn binds_executable(&self, executable: &Path) -> bool {
            self.executable_path == executable
        }

        #[doc(hidden)]
        $visibility fn executable_sha256(&self) -> &str {
            &self.executable_sha256
        }

        #[doc(hidden)]
        $visibility fn descriptors_sha256(&self) -> Option<&str> {
            self.descriptors_sha256.as_deref()
        }

        #[doc(hidden)]
        $visibility fn package_identity(&self) -> Option<&VerifiedPackageIdentity> {
            self.package_identity.as_ref()
        }
    };
}

#[cfg(feature = "plugin-manager")]
impl VerifiedPluginInstall {
    #[cfg(flektor_embedded)]
    verified_plugin_install_methods!(pub(crate));

    #[cfg(not(flektor_embedded))]
    verified_plugin_install_methods!(pub);
}

/// An owned bearer credential that compares equal-length values in constant time.
#[derive(Clone)]
pub struct ConstantTimeToken {
    expected: String,
}

#[cfg(any(feature = "protocol", feature = "plugin-host"))]
macro_rules! token_expose_method {
    ($visibility:vis) => {
        #[doc(hidden)]
        $visibility fn expose(&self) -> &str {
            &self.expected
        }
    };
}

impl ConstantTimeToken {
    /// Creates a token from its configured secret value.
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            expected: token.into(),
        }
    }

    /// Compares a presented token without data-dependent branching for equal-length values.
    #[must_use]
    pub fn matches(&self, presented: &str) -> bool {
        if self.expected.len() != presented.len() {
            return false;
        }

        bool::from(self.expected.as_bytes().ct_eq(presented.as_bytes()))
    }

    /// Compares a bearer header using the exact `Bearer ` prefix.
    #[must_use]
    pub fn matches_bearer(&self, header: &str) -> bool {
        header
            .strip_prefix("Bearer ")
            .is_some_and(|presented| self.matches(presented))
    }

    #[cfg(all(any(feature = "protocol", feature = "plugin-host"), flektor_embedded))]
    token_expose_method!(pub(crate));

    #[cfg(all(
        any(feature = "protocol", feature = "plugin-host"),
        not(flektor_embedded)
    ))]
    token_expose_method!(pub);
}

impl fmt::Debug for ConstantTimeToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConstantTimeToken")
            .field("expected", &"[REDACTED]")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "plugin-manager")]
    use std::path::PathBuf;

    use super::ConstantTimeToken;
    #[cfg(feature = "plugin-manager")]
    use super::VerifiedPluginInstall;

    #[cfg(feature = "plugin-manager")]
    #[test]
    fn verified_install_binds_the_executable_and_digest() {
        // Arrange
        let executable = PathBuf::from("/plugins/worker");
        // Act
        let install = VerifiedPluginInstall::from_verified_install(
            executable.clone(),
            "sha256:trusted".to_owned(),
        );

        // Assert
        assert!(install.binds_executable(&executable));
        assert!(!install.binds_executable(&PathBuf::from("/plugins/other")));
        assert_eq!(install.executable_sha256(), "sha256:trusted");
    }

    #[test]
    fn constant_time_token_accepts_exact_match() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let matches = token.matches("sensitive-token");

        // Assert
        assert!(matches);
    }

    #[test]
    fn constant_time_token_rejects_different_value_of_same_length() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let matches = token.matches("different-token");

        // Assert
        assert!(!matches);
    }

    #[test]
    fn constant_time_token_rejects_shorter_and_longer_values() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let shorter = token.matches("short");
        let longer = token.matches("a much longer token");

        // Assert
        assert!(!shorter);
        assert!(!longer);
    }

    #[test]
    fn constant_time_token_rejects_empty_presented_value() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let matches = token.matches("");

        // Assert
        assert!(!matches);
    }

    #[test]
    fn constant_time_token_debug_never_prints_the_token() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let debug = format!("{token:?}");

        // Assert
        assert!(!debug.contains("sensitive-token"));
    }

    #[test]
    fn constant_time_token_bearer_requires_exact_prefix() {
        // Arrange
        let token = ConstantTimeToken::new("sensitive-token");

        // Act
        let exact = token.matches_bearer("Bearer sensitive-token");
        let lowercase = token.matches_bearer("bearer sensitive-token");
        let extra_space = token.matches_bearer("Bearer  sensitive-token");

        // Assert
        assert!(exact);
        assert!(!lowercase);
        assert!(!extra_space);
    }

    #[cfg(any(feature = "protocol", feature = "plugin-host"))]
    #[test]
    fn token_exposes_the_configured_value_for_authenticated_transport() {
        // Arrange
        let token = ConstantTimeToken::new("secret");

        // Act
        let exposed = token.expose();

        // Assert
        assert_eq!(exposed, "secret");
    }
}
