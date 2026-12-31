use flektor_contracts::domain::context::ProductScope;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::embedded_host::WorkerBuildScopeConnectorKey;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::sync::Arc;

/// Worker builds of a PostgreSQL Host that selects the `deployments` module.
///
/// A served Host records the build of every remote worker that connects to it under this scope.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostDeploymentsOptions {
    /// Organization of the scope.
    pub organization: String,
    /// Namespace of the scope.
    pub namespace: String,
    /// Environment of the scope.
    pub environment: String,
}

impl HostDeploymentsOptions {
    /// Returns the scope, or `None` when one of its names is invalid.
    pub(crate) fn scope(&self) -> Option<ProductScope> {
        ProductScope::new(&self.organization, &self.namespace, &self.environment).ok()
    }

    /// Tells the served Host where it records worker builds.
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    pub(crate) fn compose(&self, adapters: AdapterBundle) -> AdapterBundle {
        match self.scope() {
            Some(scope) => adapters.connector_port::<WorkerBuildScopeConnectorKey>(Arc::new(scope)),
            None => adapters,
        }
    }
}
