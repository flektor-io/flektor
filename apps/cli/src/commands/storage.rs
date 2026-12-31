use std::path::PathBuf;

use clap::{Args, Subcommand};
use flektor_contracts::ports::{SecretProvider, SecretRef, SecretString};
use flektor_host::secrets::file::FileSecretProvider;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_sdk::host::{HostDurabilityOptions, HostStorage, HostStorageBase, HostStorageModule};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::operation_error::OperationError;

#[derive(Clone, Debug, Subcommand)]
pub enum StorageCommand {
    /// Create or upgrade the storage schema
    Migrate {
        #[command(subcommand)]
        backend: StorageBackendCommand,
    },
    /// Show which schema modules are installed
    Status {
        #[command(subcommand)]
        backend: StorageBackendCommand,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum StorageBackendCommand {
    /// Use a PostgreSQL database
    Postgres(StoragePostgresArgs),
}

#[derive(Clone, Debug, Args)]
pub struct StoragePostgresArgs {
    /// Reference to the connection string, such as env:NAME or file:NAME
    #[arg(long = "connection-ref")]
    pub connection_ref: String,
    /// PostgreSQL schema that holds the tables
    #[arg(long)]
    pub schema: Option<String>,
    /// Group of schema modules to start from: `standard` (the default) or `minimal`.
    #[arg(long, value_parser = StoragePostgresArgs::parse_name::<HostStorageBase>)]
    pub base: Option<HostStorageBase>,
    /// Schema module to add to the base, such as `promises`. Repeat it for more modules. The
    /// output lists in `unconnected` the modules that create tables but add no SDK feature yet.
    #[arg(long = "module", value_parser = StoragePostgresArgs::parse_name::<HostStorageModule>)]
    pub modules: Vec<HostStorageModule>,
    /// Directory that holds the files of file: references
    #[arg(long)]
    pub secrets_dir: Option<PathBuf>,
}

impl StorageCommand {
    pub async fn execute(self) -> Result<Value, OperationError> {
        let (backend, migrate) = match self {
            Self::Migrate { backend } => (backend, true),
            Self::Status { backend } => (backend, false),
        };
        let resolved_secret = match &backend {
            StorageBackendCommand::Postgres(args) => args.resolve_file_secret().await?,
        };
        let resolver = resolved_secret
            .as_ref()
            .map(|secret| secret as &dyn SecretHandleResolver);
        let durability = backend.into_durability();
        let value = if migrate {
            serde_json::to_value(HostStorage::migrate(&durability, resolver).await?)
        } else {
            serde_json::to_value(HostStorage::status(&durability, resolver).await?)
        };
        value.map_err(|_| OperationError::Internal)
    }
}

impl StorageCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Migrate { .. } => "storage migrate",
            Self::Status { .. } => "storage status",
        }
    }
}

impl StorageBackendCommand {
    fn into_durability(self) -> HostDurabilityOptions {
        match self {
            Self::Postgres(args) => HostDurabilityOptions::Postgres {
                connection: SecretRef::new(args.connection_ref),
                schema: args.schema,
                base: args.base,
                modules: args.modules,
                promise_escrow_key: None,
                visibility: None,
            },
        }
    }
}

impl StoragePostgresArgs {
    /// Parses a name as the Host configuration does, so both report the same accepted names.
    fn parse_name<T: DeserializeOwned>(value: &str) -> Result<T, String> {
        serde_json::from_value(Value::String(value.to_owned())).map_err(|error| error.to_string())
    }

    async fn resolve_file_secret(&self) -> Result<Option<ResolvedStorageSecret>, OperationError> {
        let Some(name) = self.connection_ref.strip_prefix("file:") else {
            return Ok(None);
        };
        let Some(root) = self.secrets_dir.as_ref() else {
            return Err(OperationError::Usage(
                "PostgreSQL file references require --secrets-dir",
            ));
        };
        let secret = FileSecretProvider::new(root)
            .resolve(name)
            .await
            .map_err(|_| OperationError::Usage("PostgreSQL file secret could not be resolved"))?;
        Ok(Some(ResolvedStorageSecret {
            handle: self.connection_ref.clone(),
            secret,
        }))
    }
}

struct ResolvedStorageSecret {
    handle: String,
    secret: SecretString,
}

impl SecretHandleResolver for ResolvedStorageSecret {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != self.handle {
            return Err(OperatorError::new(
                "secret.not_found",
                "secret is unavailable",
            ));
        }
        Ok(self.secret.expose().as_bytes().to_vec())
    }
}
