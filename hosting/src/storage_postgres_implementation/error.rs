use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use thiserror::Error;

use crate::storage_postgres_implementation::PostgresModule;

#[derive(Debug, Error)]
pub enum PostgresStorageError {
    #[error("PostgreSQL storage option {name} is invalid: <redacted>")]
    InvalidOption { name: &'static str },
    #[error("PostgreSQL secret handle could not be resolved")]
    SecretUnavailable,
    #[error("PostgreSQL connection configuration is invalid: <redacted>")]
    InvalidConnection,
    #[error("PostgreSQL connection failed: <redacted>")]
    Connection,
    #[error("PostgreSQL operation timed out")]
    Timeout,
    #[error("PostgreSQL operation conflicted with a newer revision")]
    RevisionConflict,
    #[error("PostgreSQL operation used a stale fence")]
    StaleFence,
    #[error("PostgreSQL schema is incompatible: <redacted>")]
    SchemaIncompatible,
    /// The configuration or the database lacks a module that an operation needs.
    #[error(
        "PostgreSQL module {module} is not selected or not installed; select it in the durability \
         configuration and run `flektorctl storage migrate postgres` with `--module {module}`"
    )]
    MissingModule { module: PostgresModule },
    /// The database has a module that this binary does not know and cannot ignore.
    #[error("PostgreSQL has an installed module that this version does not know")]
    UnknownModule,
    /// The database has the schema of a development version before the first release.
    #[error(
        "PostgreSQL schema predates the first release and cannot be migrated; use a new database \
         or a new schema"
    )]
    SchemaPredatesRelease,
    #[error("PostgreSQL role lacks a required storage privilege")]
    InsufficientPrivilege,
    #[error("PostgreSQL restore requires relay reconciliation before readiness")]
    RestoreReconciliationRequired,
    #[error("PostgreSQL migration failed: <redacted>")]
    Migration,
    #[error("PostgreSQL serialization failed: <redacted>")]
    Serialization,
    #[error("PostgreSQL storage operation failed: <redacted>")]
    Operation,
}

impl PostgresStorageError {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(crate) fn from_sqlx(error: sqlx::Error) -> Self {
        match &error {
            sqlx::Error::PoolTimedOut => Self::Timeout,
            sqlx::Error::Io(_) | sqlx::Error::Tls(_) => Self::Connection,
            sqlx::Error::Database(database) => match database.code().as_deref() {
                Some("57014" | "55P03") => Self::Timeout,
                Some("40001" | "40P01") => Self::RevisionConflict,
                Some("42501") => Self::InsufficientPrivilege,
                _ => Self::Operation,
            },
            _ => Self::Operation,
        }
    }

    /// Classifies a failed database operation.
    pub(crate) fn into_core_failure(self) -> CoreError {
        match self {
            Self::RevisionConflict => CoreError::ExecutionConflict,
            Self::StaleFence => CoreError::InvalidFencing,
            Self::Timeout | Self::Connection => {
                CoreError::StorageFailure(StorageFailureKind::Retryable)
            }
            _ => CoreError::StorageFailure(StorageFailureKind::Permanent),
        }
    }
}

impl From<PostgresStorageError> for CoreError {
    fn from(error: PostgresStorageError) -> Self {
        match error {
            PostgresStorageError::MissingModule { .. }
            | PostgresStorageError::UnknownModule
            | PostgresStorageError::SchemaPredatesRelease
            | PostgresStorageError::SchemaIncompatible => Self::CapabilityIncompatible {
                capability: "PostgreSQL schema".into(),
                reason: error.to_string(),
            },
            error => error.into_core_failure(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::PostgresStorageError;
    use std::io::Error as IoError;
    use std::io::ErrorKind as IoErrorKind;

    #[test]
    fn sqlx_error_classification_separates_pool_timeout_from_connection_failure() {
        let timeout = PostgresStorageError::from_sqlx(sqlx::Error::PoolTimedOut);
        let connection = PostgresStorageError::from_sqlx(sqlx::Error::Io(IoError::from(
            IoErrorKind::ConnectionRefused,
        )));
        let operation = PostgresStorageError::from_sqlx(sqlx::Error::Protocol("protocol".into()));

        assert!(matches!(timeout, PostgresStorageError::Timeout));
        assert!(matches!(connection, PostgresStorageError::Connection));
        assert!(matches!(operation, PostgresStorageError::Operation));
    }
}
