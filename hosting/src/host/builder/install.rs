//! Adapter and connector-package installation methods for [`HostBuilder`].

use crate::contracts::ports::{ExecutionAuditConnectorKey, ExecutionAuditPort};
use crate::domain::error::CoreError;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::builder::adapters::{
    AdapterBundle, BoundedExecutionAuditPort, HostBuildError,
};
use flektor_plugin_sdk::ConnectorPackage;
use std::sync::Arc;

impl HostBuilder {
    /// Installs infrastructure adapters and applies their Host configuration.
    pub fn adapters(mut self, adapters: AdapterBundle) -> Result<Self, CoreError> {
        let audit_config = adapters.execution_audit_config;
        if let Some(persistence) = adapters.persistence {
            self = self.persistence(persistence);
        }
        if let Some(queue) = adapters.queue {
            self = self.queue_bundle(queue);
        }
        if let Some(observability) = adapters.observability {
            self = self.observability(observability);
        }
        if let Some(audit) = adapters.execution_audit {
            let audit: Arc<dyn ExecutionAuditPort> =
                Arc::new(BoundedExecutionAuditPort::new(audit, audit_config));
            self = self.connector_port::<ExecutionAuditConnectorKey>(audit);
        }
        self.packages.extend(adapters.packages);
        self.state.event_consumers.extend(adapters.event_consumers);
        #[cfg(feature = "ingress-http")]
        if let Some(http_ingress) = adapters.http_ingress {
            self.state.http_ingress = Some(http_ingress);
        }
        #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
        if let Some(archive) = adapters.archive {
            self.state.archive = Some(archive);
        }
        for resource in adapters.resources {
            self = self.resource(resource);
        }
        for install_port in adapters.ports {
            self = install_port(self)?;
        }
        Ok(self)
    }

    /// Adds a connector package to be validated when the Host is built.
    pub fn install<P>(mut self, package: P) -> Self
    where
        P: ConnectorPackage + 'static,
    {
        self.packages.push(Box::new(package));
        self
    }

    #[doc(hidden)]
    pub fn install_boxed(mut self, package: Box<dyn ConnectorPackage>) -> Self {
        self.packages.push(package);
        self
    }

    /// Validates and adds a connector package, returning its validation error immediately.
    pub fn try_install<P>(mut self, package: P) -> Result<Self, HostBuildError>
    where
        P: ConnectorPackage + 'static,
    {
        package.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        self.packages.push(Box::new(package));
        Ok(self)
    }
}
