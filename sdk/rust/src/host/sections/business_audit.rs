#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use flektor_contracts::ports::AuditError;
use flektor_contracts::ports::SecretRef;
#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use flektor_host::business_audit::BusinessAudit;
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::{PostgresAuditStore, PostgresStorageError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::plugins::api::SecretHandleResolver;

/// The business audit store.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostBusinessAuditOptions {
    /// The `postgres` provider. It needs the `audit` module of the durable storage.
    #[non_exhaustive]
    Postgres {
        /// Key of the query cursors. It has at least 32 bytes, is stable across restarts, and is
        /// shared by every Host.
        #[serde(rename = "cursorKey")]
        cursor_key: SecretRef,
        /// The producers that workflows can append as.
        producers: Vec<HostAuditProducerOptions>,
        /// The external query route of `flektor-server`.
        #[serde(default)]
        query: HostAuditQueryOptions,
    },
}

/// One producer of audit events and the attributes that it accepts.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostAuditProducerOptions {
    /// Stable ASCII identifier, which scopes the idempotency of `eventKey`.
    pub producer_id: String,
    /// JSON Schema of the `attributes` object.
    pub attributes_schema: Value,
}

/// The external query route.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostAuditQueryOptions {
    /// Mounts `POST /audit/v1/events/query`.
    #[serde(default)]
    pub enabled: bool,
}

impl HostBusinessAuditOptions {
    pub(crate) fn cursor_key_reference(&self) -> &str {
        match self {
            Self::Postgres { cursor_key, .. } => &cursor_key.reference,
        }
    }

    /// Adds the provider to the adapters of the Host.
    #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
    pub(crate) fn compose(
        &self,
        adapters: AdapterBundle,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<AdapterBundle, CoreError> {
        match self {
            Self::Postgres {
                cursor_key,
                producers,
                query,
            } => {
                let storage = adapters
                    .configured_postgres_storage()
                    .ok_or_else(Self::unavailable)?
                    .clone();
                let key = secrets
                    .resolve(&cursor_key.reference)
                    .map_err(|_| CoreError::Store {
                        reason: "the audit cursor key secret is unavailable".into(),
                    })?;
                let store = PostgresAuditStore::new(storage, key).map_err(|error| match error {
                    PostgresStorageError::MissingModule { .. } => CoreError::from(error),
                    _ => CoreError::InvalidCommand {
                        reason: "businessAudit.cursorKey needs at least 32 bytes".into(),
                    },
                })?;
                BusinessAudit::compose(
                    adapters,
                    Arc::new(store),
                    producers.iter().map(|producer| {
                        (
                            producer.producer_id.clone(),
                            producer.attributes_schema.clone(),
                        )
                    }),
                    query.enabled,
                )
                .map_err(|error| CoreError::InvalidCommand {
                    reason: match error {
                        AuditError::Invalid(reason) => reason.into(),
                        error => error.to_string(),
                    },
                })
            }
        }
    }

    /// Adds the provider to the adapters of the Host.
    #[cfg(not(all(feature = "audit", not(target_arch = "wasm32"))))]
    pub(crate) fn compose(
        &self,
        _adapters: AdapterBundle,
        _secrets: &dyn SecretHandleResolver,
    ) -> Result<AdapterBundle, CoreError> {
        Err(Self::unavailable())
    }

    fn unavailable() -> CoreError {
        CoreError::CapabilityUnavailable {
            capability: "business audit".into(),
        }
    }
}
