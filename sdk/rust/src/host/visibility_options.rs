//! Options of the `visibility` PostgreSQL module.

use std::collections::BTreeSet;

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::sync::Arc;

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use chrono::Utc;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::domain::context::ProductScope;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SecretRef;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{
    ExecutionVisibilityQueryConnectorKey, ExecutionVisibilityQueryPort,
};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::{
    PostgresStorage, PostgresStorageError, PostgresVisibilityIndexer, PostgresVisibilityQuery,
    VisibilityCursorKeys, VisibilityOptions,
};
use serde::{Deserialize, Serialize};

/// Execution search settings of a PostgreSQL Host that selects the `visibility` module.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostVisibilityOptions {
    /// Secret with 64 hexadecimal characters that signs page cursors. Every Host of the database
    /// must use the same one.
    pub cursor_key: SecretRef,
    /// The previous cursor key, which stays valid for pages that are open during a key change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_cursor_key: Option<SecretRef>,
    /// The scopes that the Host indexes. Executions of other scopes cannot be searched.
    pub scopes: Vec<HostVisibilityScope>,
}

/// A scope that the Host indexes.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostVisibilityScope {
    /// Organization of the scope.
    pub organization: String,
    /// Namespace of the scope.
    pub namespace: String,
    /// Environment of the scope.
    pub environment: String,
}

impl HostVisibilityOptions {
    /// Reports whether the keys are secret references and every scope and workflow is distinct.
    pub(crate) fn is_valid(&self) -> bool {
        let keys_are_references = [Some(&self.cursor_key), self.previous_cursor_key.as_ref()]
            .into_iter()
            .flatten()
            .all(|key| key.r#type == "secret_ref" && !key.reference.trim().is_empty());
        let mut scopes = BTreeSet::new();
        keys_are_references
            && !self.scopes.is_empty()
            && self.scopes.iter().all(|scope| {
                scopes.insert((&scope.organization, &scope.namespace, &scope.environment))
            })
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
impl HostVisibilityOptions {
    /// Enables the configured scopes and adds the search port and the indexer to `adapters`.
    pub(crate) async fn compose(
        &self,
        adapters: AdapterBundle,
        storage: &PostgresStorage,
        keys: VisibilityCursorKeys,
    ) -> Result<AdapterBundle, CoreError> {
        let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
            .map_err(|error| Self::storage_error(&error))?;
        for configured in &self.scopes {
            let scope = ProductScope::new(
                &configured.organization,
                &configured.namespace,
                &configured.environment,
            )?;
            indexer
                .set_scope_enabled(&scope, true, Utc::now())
                .await
                .map_err(|error| Self::storage_error(&error))?;
        }
        let resource = indexer
            .resource(format!("host-{}", uuid::Uuid::new_v4()))
            .map_err(|error| Self::storage_error(&error))?;
        let query: Arc<dyn ExecutionVisibilityQueryPort> = Arc::new(
            PostgresVisibilityQuery::new(storage.clone(), keys)
                .map_err(|error| Self::storage_error(&error))?,
        );
        Ok(adapters
            .connector_port::<ExecutionVisibilityQueryConnectorKey>(query)
            .resource(Arc::new(resource)))
    }

    fn storage_error(error: &PostgresStorageError) -> CoreError {
        CoreError::Store {
            reason: format!("visibility setup failed: {error}"),
        }
    }
}
