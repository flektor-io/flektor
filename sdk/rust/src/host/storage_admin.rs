#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::env;
#[cfg(feature = "postgres")]
use std::ffi::OsString;

use thiserror::Error;

use crate::host::HostDurabilityOptions;
#[cfg(feature = "postgres")]
use crate::host::secret_resolution::{DefaultHostSecretResolver, HostSecretResolutionError};
use crate::plugins::api::SecretHandleResolver;
#[cfg(feature = "postgres")]
use flektor_contracts::ports::SecretRef;
#[cfg(feature = "postgres")]
use flektor_host::storage_postgres_implementation::{
    PostgresOptions, PostgresStorage, PostgresStorageError,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
/// Storage backend that owns the Host durability schema.
pub enum HostStorageBackend {
    /// PostgreSQL schema managed by the Host storage package.
    Postgres,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Current installed schema version and pending migration state.
pub struct HostStorageMigrationStatus {
    /// Backend that was inspected.
    pub backend: HostStorageBackend,
    /// Highest schema version currently installed.
    pub version: i64,
    /// Migration versions that have not yet been applied.
    pub pending_versions: Vec<i64>,
    /// Whether installed migration checksums match their source definitions.
    pub checksums_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Result of applying pending Host storage migrations.
pub struct HostStorageMigrationReport {
    /// Backend whose schema was migrated.
    pub backend: HostStorageBackend,
    /// Schema version before migration began.
    pub previous_version: i64,
    /// Schema version after migration completed.
    pub current_version: i64,
    /// Migration versions applied by this operation, in order.
    pub applied_versions: Vec<i64>,
}

#[derive(Debug, Error)]
#[non_exhaustive]
/// Failure to inspect or migrate the Host durability schema.
pub enum HostStorageError {
    /// The configured Host uses the stateless profile and has no durable schema.
    #[error("stateless Host has no durable schema")]
    Stateless,
    /// The SDK build does not include the requested storage capability.
    #[error("{capability} is unavailable in this SDK build")]
    CapabilityUnavailable {
        /// Name of the unavailable storage capability.
        capability: &'static str,
    },
    /// No configured resolver could obtain the storage credential.
    #[error("secret is unavailable")]
    SecretUnavailable,
    #[cfg(feature = "postgres")]
    /// PostgreSQL storage capability failure.
    #[error(transparent)]
    Postgres(#[from] PostgresStorageError),
}

/// Performs explicit schema status and migration operations for Host durability options.
#[non_exhaustive]
pub struct HostStorage;

impl HostStorage {
    /// Reads the installed schema version, pending migrations, and checksum validity.
    pub async fn status(
        durability: &HostDurabilityOptions,
        secrets: Option<&dyn SecretHandleResolver>,
    ) -> Result<HostStorageMigrationStatus, HostStorageError> {
        match durability {
            HostDurabilityOptions::Stateless => Err(HostStorageError::Stateless),
            HostDurabilityOptions::Postgres { connection, schema } => {
                #[cfg(feature = "postgres")]
                {
                    let storage = Self::connect_postgres(connection, schema, secrets).await?;
                    let status = storage
                        .schema_status()
                        .await
                        .map_err(HostStorageError::from)?;
                    Ok(HostStorageMigrationStatus {
                        backend: HostStorageBackend::Postgres,
                        version: status.version,
                        pending_versions: status.pending_versions,
                        checksums_valid: status.checksums_valid,
                    })
                }
                #[cfg(not(feature = "postgres"))]
                {
                    let _ = (connection, schema, secrets);
                    Err(HostStorageError::CapabilityUnavailable {
                        capability: "PostgreSQL durability",
                    })
                }
            }
        }
    }

    /// Applies all pending schema migrations while holding the backend migration lock.
    pub async fn migrate(
        durability: &HostDurabilityOptions,
        secrets: Option<&dyn SecretHandleResolver>,
    ) -> Result<HostStorageMigrationReport, HostStorageError> {
        match durability {
            HostDurabilityOptions::Stateless => Err(HostStorageError::Stateless),
            HostDurabilityOptions::Postgres { connection, schema } => {
                #[cfg(feature = "postgres")]
                {
                    let storage = Self::connect_postgres(connection, schema, secrets).await?;
                    let report = storage
                        .migrate_schema()
                        .await
                        .map_err(HostStorageError::from)?;
                    Ok(HostStorageMigrationReport {
                        backend: HostStorageBackend::Postgres,
                        previous_version: report.previous_version,
                        current_version: report.current_version,
                        applied_versions: report.applied_versions,
                    })
                }
                #[cfg(not(feature = "postgres"))]
                {
                    let _ = (connection, schema, secrets);
                    Err(HostStorageError::CapabilityUnavailable {
                        capability: "PostgreSQL durability",
                    })
                }
            }
        }
    }

    #[cfg(feature = "postgres")]
    async fn connect_postgres(
        connection: &SecretRef,
        schema: &Option<String>,
        secrets: Option<&dyn SecretHandleResolver>,
    ) -> Result<PostgresStorage, HostStorageError> {
        let secrets_directory = if secrets.is_none() {
            secrets_directory_from_environment()
        } else {
            None
        };
        let default_secrets = if secrets.is_none() {
            Some(
                DefaultHostSecretResolver::from_reference(
                    &connection.reference,
                    secrets_directory.as_deref(),
                )
                .await
                .map_err(|error| Self::map_secret_resolution_error(&error))?,
            )
        } else {
            None
        };
        let handle = default_secrets
            .as_ref()
            .map_or(connection.reference.as_str(), |resolver| resolver.handle());
        let mut options = PostgresOptions::new(handle.to_owned());
        if let Some(schema) = schema {
            options = options.with_schema(schema.clone())?;
        }
        let storage = match (secrets, default_secrets.as_ref()) {
            (Some(resolver), _) => PostgresStorage::connect(options, resolver).await,
            (None, Some(resolver)) => PostgresStorage::connect(options, resolver).await,
            (None, None) => {
                return Err(HostStorageError::CapabilityUnavailable {
                    capability: "PostgreSQL secret resolver",
                });
            }
        };
        drop(default_secrets);
        storage.map_err(HostStorageError::from)
    }

    #[cfg(feature = "postgres")]
    fn map_secret_resolution_error(error: &HostSecretResolutionError) -> HostStorageError {
        match error {
            HostSecretResolutionError::CapabilityUnavailable { capability } => {
                HostStorageError::CapabilityUnavailable { capability }
            }
            #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
            HostSecretResolutionError::SecretUnavailable => HostStorageError::SecretUnavailable,
        }
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[expect(
    clippy::disallowed_methods,
    reason = "HostStorage is the explicit SDK composition root for schema operations."
)]
fn secrets_directory_from_environment() -> Option<OsString> {
    env::var_os("FLEKTOR_SECRETS_DIR")
}

#[cfg(all(feature = "postgres", target_arch = "wasm32"))]
fn secrets_directory_from_environment() -> Option<OsString> {
    None
}
