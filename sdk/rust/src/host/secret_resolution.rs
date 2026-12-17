use std::ffi::OsStr;
use std::fmt;

#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use std::path::PathBuf;

use crate::plugins::api::{OperatorError, SecretHandleResolver};

#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use crate::contracts::ports::{SecretProvider, SecretString};
#[cfg(feature = "secret-env")]
use crate::hosting::secrets::env::EnvSecretHandles;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use crate::hosting::secrets::file::FileSecretProvider;

#[derive(Debug, thiserror::Error)]
pub(crate) enum HostSecretResolutionError {
    #[error("{capability} is unavailable in this SDK build")]
    CapabilityUnavailable { capability: &'static str },
    #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
    #[error("secret is unavailable")]
    SecretUnavailable,
}

pub(crate) struct DefaultHostSecretResolver {
    handle: String,
    resolver: DefaultHostSecretResolverKind,
}

enum DefaultHostSecretResolverKind {
    #[cfg(feature = "secret-env")]
    Environment(EnvSecretHandles),
    #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
    File(ResolvedFileSecret),
}

#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
struct ResolvedFileSecret {
    reference: String,
    secret: SecretString,
}

impl DefaultHostSecretResolver {
    pub(crate) async fn from_reference(
        reference: &str,
        _secrets_directory: Option<&OsStr>,
    ) -> Result<Self, HostSecretResolutionError> {
        if let Some(handle) = reference.strip_prefix("env:") {
            #[cfg(feature = "secret-env")]
            {
                return Ok(Self {
                    handle: handle.to_owned(),
                    resolver: DefaultHostSecretResolverKind::Environment(
                        EnvSecretHandles::default(),
                    ),
                });
            }
            #[cfg(not(feature = "secret-env"))]
            {
                let _ = handle;
                return Err(HostSecretResolutionError::CapabilityUnavailable {
                    capability: "environment secret resolver",
                });
            }
        }

        if let Some(name) = reference.strip_prefix("file:") {
            #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
            {
                let root =
                    _secrets_directory.ok_or(HostSecretResolutionError::CapabilityUnavailable {
                        capability: "FLEKTOR_SECRETS_DIR for file secrets",
                    })?;
                return Self::from_file_reference(reference, name, root.to_os_string()).await;
            }
            #[cfg(not(all(feature = "secret-file", not(target_arch = "wasm32"))))]
            {
                let _ = name;
                return Err(HostSecretResolutionError::CapabilityUnavailable {
                    capability: "file secret resolver",
                });
            }
        }

        Err(HostSecretResolutionError::CapabilityUnavailable {
            capability: "PostgreSQL secret resolver",
        })
    }

    pub(crate) fn handle(&self) -> &str {
        &self.handle
    }

    #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
    async fn from_file_reference(
        reference: &str,
        name: &str,
        root: impl Into<PathBuf>,
    ) -> Result<Self, HostSecretResolutionError> {
        let secret = FileSecretProvider::new(root)
            .resolve(name)
            .await
            .map_err(|_| HostSecretResolutionError::SecretUnavailable)?;
        Ok(Self {
            handle: reference.to_owned(),
            resolver: DefaultHostSecretResolverKind::File(ResolvedFileSecret {
                reference: reference.to_owned(),
                secret,
            }),
        })
    }
}

impl fmt::Debug for DefaultHostSecretResolver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DefaultHostSecretResolver")
            .field("handle", &"<secret handle>")
            .finish()
    }
}

#[cfg(all(test, feature = "secret-file", not(target_arch = "wasm32")))]
mod tests {
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use crate::plugins::api::SecretHandleResolver;

    use super::DefaultHostSecretResolver;

    #[tokio::test]
    async fn file_secret_resolution_keeps_the_reference_and_hides_contents() {
        // Arrange
        let directory = tempfile::tempdir().expect("temporary directory");
        let secret_path = directory.path().join("PG_DSN");
        fs::write(&secret_path, "postgres://user:password@localhost/db\n").expect("write secret");
        #[cfg(unix)]
        {
            fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o600))
                .expect("restrict secret permissions");
        }

        // Act
        let resolver = DefaultHostSecretResolver::from_file_reference(
            "file:PG_DSN",
            "PG_DSN",
            directory.path(),
        )
        .await
        .expect("resolve file-backed secret");
        let resolved = resolver
            .resolve("file:PG_DSN")
            .expect("read preloaded secret");

        // Assert
        assert_eq!(resolver.handle(), "file:PG_DSN");
        assert_eq!(resolved, b"postgres://user:password@localhost/db");
        assert!(!format!("{resolver:?}").contains("password"));
    }
}

impl SecretHandleResolver for DefaultHostSecretResolver {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        match &self.resolver {
            #[cfg(feature = "secret-env")]
            DefaultHostSecretResolverKind::Environment(resolver) => resolver.resolve(_handle),
            #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
            DefaultHostSecretResolverKind::File(resolved) => {
                if _handle != resolved.reference {
                    return Err(OperatorError::new(
                        "secret.not_found",
                        "secret is unavailable",
                    ));
                }
                Ok(resolved.secret.expose().as_bytes().to_vec())
            }
            #[cfg(not(any(
                feature = "secret-env",
                all(feature = "secret-file", not(target_arch = "wasm32"))
            )))]
            _ => Err(OperatorError::capability_unauthorized("secret handle")),
        }
    }
}
