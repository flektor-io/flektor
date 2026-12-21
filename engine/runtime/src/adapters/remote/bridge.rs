use crate::adapters::remote::REMOTE_PORT_NAMES;
use crate::adapters::remote::wire::invoke;
use crate::contracts::port_bridge::{PortBridgeRequest, PortBridgeStream, PortBridgeTransport};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Catalog of remotely invokable contract ports.
pub struct RemotePortCatalog {
    ports: BTreeMap<String, Arc<RemotePortAdapter>>,
}

impl RemotePortCatalog {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Each installed port adapter needs its own shared transport handle"
    )]
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        let ports = REMOTE_PORT_NAMES
            .iter()
            .map(|name| {
                (
                    (*name).to_owned(),
                    Arc::new(RemotePortAdapter::new(
                        (*name).to_owned(),
                        transport.clone(),
                    )),
                )
            })
            .collect();
        Self { ports }
    }

    pub fn get(&self, name: &str) -> Option<Arc<RemotePortAdapter>> {
        self.ports.get(name).cloned()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.ports.keys().map(String::as_str)
    }
}

/// Invokes one named contract port through a port-bridge transport.
pub struct RemotePortAdapter {
    name: String,
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemotePortAdapter {
    pub fn new(name: impl Into<String>, transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self {
            name: name.into(),
            transport,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn invoke(
        &self,
        context: &NodeContext,
        operation: &str,
        args: Value,
    ) -> Result<Value, CoreError> {
        invoke(&self.transport, context, &self.name, operation, args).await
    }

    pub async fn open_stream(
        &self,
        context: &NodeContext,
        operation: &str,
        args: Value,
        initial_credit: u32,
    ) -> Result<PortBridgeStream, CoreError> {
        if context.is_cancelled() {
            return Err(CoreError::Message {
                message: "remote port call was cancelled".into(),
            });
        }
        self.transport
            .open_stream(
                PortBridgeRequest::new(context, &self.name, operation, args),
                initial_credit,
            )
            .await
    }
}
