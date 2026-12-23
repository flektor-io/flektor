use thiserror::Error;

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
