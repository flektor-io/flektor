use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::path::PathBuf;

use crate::storage_postgres_implementation::{
    PostgresBase, PostgresModuleSet, PostgresStorageError,
};

pub const DEFAULT_MAX_CONNECTIONS: u32 = 32;
pub const MAX_POSTGRES_CONNECTIONS: u32 = 256;
pub const MIN_TIMEOUT_MS: u64 = 1;
pub const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 30_000;
pub const MAX_STATEMENT_TIMEOUT_MS: u64 = 3_600_000;
pub const DEFAULT_LOCK_TIMEOUT_MS: u64 = 5_000;
pub const MAX_LOCK_TIMEOUT_MS: u64 = 60_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PostgresSynchronousCommit {
    On,
    Local,
    RemoteWrite,
    RemoteApply,
    Off,
}

impl PostgresSynchronousCommit {
    pub(crate) const fn as_postgres_value(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Local => "local",
            Self::RemoteWrite => "remote_write",
            Self::RemoteApply => "remote_apply",
            Self::Off => "off",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresTls {
    pub mode: TlsMode,
    pub root_certificate: Option<PathBuf>,
    pub client_certificate: Option<PathBuf>,
    pub client_key: Option<PathBuf>,
}

impl Default for PostgresTls {
    fn default() -> Self {
        Self {
            mode: TlsMode::VerifyFull,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsMode {
    Disable,
    Require,
    VerifyCa,
    VerifyFull,
}

impl PostgresTls {
    pub(crate) fn validate(&self) -> Result<(), PostgresStorageError> {
        if self.client_certificate.is_some() != self.client_key.is_some() {
            return Err(PostgresStorageError::InvalidOption { name: "tls" });
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct PostgresOptions {
    pub(crate) dsn_handle: String,
    pub(crate) schema: Option<String>,
    pub(crate) max_connections: u32,
    pub(crate) statement_timeout_ms: u64,
    pub(crate) lock_timeout_ms: u64,
    pub(crate) synchronous_commit: PostgresSynchronousCommit,
    pub(crate) tls: PostgresTls,
    pub(crate) modules: PostgresModuleSet,
}

impl FmtDebug for PostgresOptions {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter
            .debug_struct("PostgresOptions")
            .field("dsn_handle", &"<secret handle>")
            .field("schema", &self.schema)
            .field("max_connections", &self.max_connections)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field("lock_timeout_ms", &self.lock_timeout_ms)
            .field("synchronous_commit", &self.synchronous_commit)
            .field("tls", &self.tls)
            .field("modules", &self.modules)
            .finish()
    }
}

impl PostgresOptions {
    #[must_use]
    pub fn new(dsn_handle: impl Into<String>) -> Self {
        Self {
            dsn_handle: dsn_handle.into(),
            schema: None,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            statement_timeout_ms: DEFAULT_STATEMENT_TIMEOUT_MS,
            lock_timeout_ms: DEFAULT_LOCK_TIMEOUT_MS,
            synchronous_commit: PostgresSynchronousCommit::On,
            tls: PostgresTls::default(),
            modules: PostgresBase::default().modules(),
        }
    }

    pub fn with_schema(mut self, schema: impl Into<String>) -> Result<Self, PostgresStorageError> {
        let schema = schema.into();
        if schema.is_empty()
            || schema.len() > 63
            || !schema
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            || schema.as_bytes()[0].is_ascii_digit()
        {
            return Err(PostgresStorageError::InvalidOption { name: "schema" });
        }
        self.schema = Some(schema);
        Ok(self)
    }

    /// Selects the schema modules that this Host requires. The default is the standard base.
    #[must_use]
    pub fn with_modules(mut self, modules: PostgresModuleSet) -> Self {
        self.modules = modules;
        self
    }

    /// Returns the schema modules that this Host requires.
    #[must_use]
    pub const fn modules(&self) -> PostgresModuleSet {
        self.modules
    }

    pub fn with_max_connections(mut self, value: u32) -> Result<Self, PostgresStorageError> {
        if !(1..=MAX_POSTGRES_CONNECTIONS).contains(&value) {
            return Err(PostgresStorageError::InvalidOption {
                name: "maxConnections",
            });
        }
        self.max_connections = value;
        Ok(self)
    }

    pub fn with_statement_timeout_ms(mut self, value: u64) -> Result<Self, PostgresStorageError> {
        if !(MIN_TIMEOUT_MS..=MAX_STATEMENT_TIMEOUT_MS).contains(&value) {
            return Err(PostgresStorageError::InvalidOption {
                name: "statementTimeoutMs",
            });
        }
        self.statement_timeout_ms = value;
        Ok(self)
    }

    pub fn with_lock_timeout_ms(mut self, value: u64) -> Result<Self, PostgresStorageError> {
        if !(MIN_TIMEOUT_MS..=MAX_LOCK_TIMEOUT_MS).contains(&value) {
            return Err(PostgresStorageError::InvalidOption {
                name: "lockTimeoutMs",
            });
        }
        self.lock_timeout_ms = value;
        Ok(self)
    }

    #[must_use]
    pub fn with_synchronous_commit(mut self, value: PostgresSynchronousCommit) -> Self {
        self.synchronous_commit = value;
        self
    }

    pub fn with_tls(mut self, value: PostgresTls) -> Result<Self, PostgresStorageError> {
        value.validate()?;
        self.tls = value;
        Ok(self)
    }

    pub(crate) fn validate(&self) -> Result<(), PostgresStorageError> {
        if !(1..=MAX_POSTGRES_CONNECTIONS).contains(&self.max_connections) {
            return Err(PostgresStorageError::InvalidOption {
                name: "maxConnections",
            });
        }
        if !(MIN_TIMEOUT_MS..=MAX_STATEMENT_TIMEOUT_MS).contains(&self.statement_timeout_ms) {
            return Err(PostgresStorageError::InvalidOption {
                name: "statementTimeoutMs",
            });
        }
        if !(MIN_TIMEOUT_MS..=MAX_LOCK_TIMEOUT_MS).contains(&self.lock_timeout_ms) {
            return Err(PostgresStorageError::InvalidOption {
                name: "lockTimeoutMs",
            });
        }
        if self.schema.as_deref().is_some_and(|schema| {
            schema.is_empty()
                || schema.len() > 63
                || !schema
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                || schema.as_bytes()[0].is_ascii_digit()
        }) {
            return Err(PostgresStorageError::InvalidOption { name: "schema" });
        }
        self.tls.validate()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use crate::storage_postgres_implementation::{
        DEFAULT_LOCK_TIMEOUT_MS, DEFAULT_MAX_CONNECTIONS, DEFAULT_STATEMENT_TIMEOUT_MS,
        MAX_LOCK_TIMEOUT_MS, MAX_POSTGRES_CONNECTIONS, MAX_STATEMENT_TIMEOUT_MS, MIN_TIMEOUT_MS,
        PostgresOptions, PostgresStorageError, PostgresSynchronousCommit, PostgresTls, TlsMode,
    };

    #[test]
    fn postgres_options_use_bounded_durable_defaults() {
        // Arrange
        let options = PostgresOptions::new("storage/database-dsn");

        // Act
        let debug = format!("{options:?}");

        // Assert
        assert_eq!(options.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(options.statement_timeout_ms, DEFAULT_STATEMENT_TIMEOUT_MS);
        assert_eq!(options.lock_timeout_ms, DEFAULT_LOCK_TIMEOUT_MS);
        assert_eq!(options.synchronous_commit, PostgresSynchronousCommit::On);
        assert!(!debug.contains("storage/database-dsn"));
        assert!(debug.contains("<secret handle>"));
    }

    #[test]
    fn postgres_options_reject_out_of_range_values() {
        // Arrange
        let base = PostgresOptions::new("dsn");

        // Act
        let errors = [
            base.clone().with_max_connections(0).unwrap_err(),
            base.clone()
                .with_max_connections(MAX_POSTGRES_CONNECTIONS + 1)
                .unwrap_err(),
            base.clone().with_statement_timeout_ms(0).unwrap_err(),
            base.clone()
                .with_statement_timeout_ms(MAX_STATEMENT_TIMEOUT_MS + 1)
                .unwrap_err(),
            base.clone().with_lock_timeout_ms(0).unwrap_err(),
            base.with_lock_timeout_ms(MAX_LOCK_TIMEOUT_MS + 1)
                .unwrap_err(),
        ];

        // Assert
        assert!(
            errors
                .iter()
                .all(|error| matches!(error, PostgresStorageError::InvalidOption { .. }))
        );
    }

    #[test]
    fn postgres_options_accept_inclusive_bounds() {
        // Arrange
        let options = PostgresOptions::new("dsn");

        // Act
        let result = options
            .with_max_connections(1)
            .and_then(|value| value.with_max_connections(MAX_POSTGRES_CONNECTIONS))
            .and_then(|value| value.with_statement_timeout_ms(MIN_TIMEOUT_MS))
            .and_then(|value| value.with_statement_timeout_ms(MAX_STATEMENT_TIMEOUT_MS))
            .and_then(|value| value.with_lock_timeout_ms(MIN_TIMEOUT_MS))
            .and_then(|value| value.with_lock_timeout_ms(MAX_LOCK_TIMEOUT_MS));

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn synchronous_commit_modes_map_to_postgres_values() {
        // Arrange
        let modes = [
            (PostgresSynchronousCommit::Local, "local"),
            (PostgresSynchronousCommit::RemoteWrite, "remote_write"),
            (PostgresSynchronousCommit::RemoteApply, "remote_apply"),
            (PostgresSynchronousCommit::Off, "off"),
        ];

        // Act
        let values = modes.map(|(mode, _)| mode.as_postgres_value());

        // Assert
        assert_eq!(values, ["local", "remote_write", "remote_apply", "off"]);
    }

    #[test]
    fn client_tls_requires_a_certificate_and_key_pair() {
        // Arrange
        let tls = PostgresTls {
            mode: TlsMode::VerifyFull,
            root_certificate: None,
            client_certificate: Some("client.crt".into()),
            client_key: None,
        };

        // Act
        let result = PostgresOptions::new("dsn").with_tls(tls);

        // Assert
        assert!(matches!(
            result,
            Err(PostgresStorageError::InvalidOption { name: "tls" })
        ));
    }

    proptest! {
        #[test]
        fn timeout_options_accept_only_values_inside_their_configured_ranges(value in any::<u64>()) {
            // Arrange
            let options = PostgresOptions::new("dsn");

            // Act
            let statement_timeout = options.clone().with_statement_timeout_ms(value);
            let lock_timeout = options.with_lock_timeout_ms(value);

            // Assert
            prop_assert_eq!(
                statement_timeout.is_ok(),
                (MIN_TIMEOUT_MS..=MAX_STATEMENT_TIMEOUT_MS).contains(&value)
            );
            prop_assert_eq!(
                lock_timeout.is_ok(),
                (MIN_TIMEOUT_MS..=MAX_LOCK_TIMEOUT_MS).contains(&value)
            );
        }
    }
}
