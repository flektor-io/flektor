//! Event, source, and awakeable ingress operations exposed by the facade.

use crate::contracts::ports::{
    EventIngressReceipt, EventIngressRequest, IngestReceipt, IngressEnvelope, IngressError,
    SourceBinding, SourceBindingRef,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::{ErrorEvent, PromiseReceipt, PromiseToken};
use crate::engine_core::host::product::FlektorRuntime;
use serde_json::Value;

impl FlektorRuntime {
    /// Publishes an event through the configured event ingress port.
    pub async fn publish_event(
        &self,
        request: EventIngressRequest,
    ) -> Result<EventIngressReceipt, CoreError> {
        let context = NodeContext::new();
        let ingress = self
            .host
            .event_ingress()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "EventIngressPort".into(),
            })?;
        ingress.publish(&context, request).await
    }

    /// Registers a source binding used to route external events.
    pub async fn register_source_binding(
        &self,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        let registry =
            self.host
                .source_bindings()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "SourceBindingRegistryPort".into(),
                })?;
        registry.register(&NodeContext::new(), binding).await
    }

    /// Ingests an external envelope for the selected source binding.
    pub async fn ingest_source(
        &self,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        let source = self.host.event_source().ok_or(IngressError::Unavailable)?;
        source.ingest(&NodeContext::new(), binding, envelope).await
    }

    /// Resolves a durable awakeable promise with a value.
    pub async fn resolve_awakeable(
        &self,
        token: &str,
        value: Value,
    ) -> Result<PromiseReceipt, CoreError> {
        let token = PromiseToken::parse(token)?;
        let promises =
            self.host
                .ports()
                .promises
                .as_ref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "DurablePromisePort".into(),
                })?;
        promises
            .resolve_external(&NodeContext::new(), &token, value)
            .await
    }

    /// Rejects a durable awakeable promise with an error event.
    pub async fn reject_awakeable(
        &self,
        token: &str,
        error: ErrorEvent,
    ) -> Result<PromiseReceipt, CoreError> {
        let token = PromiseToken::parse(token)?;
        let promises =
            self.host
                .ports()
                .promises
                .as_ref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "DurablePromisePort".into(),
                })?;
        promises
            .reject_external(&NodeContext::new(), &token, error)
            .await
    }

    /// Delivers source batches whose configured aggregation windows have elapsed.
    pub async fn flush_due_source_batches(&self) -> Result<usize, CoreError> {
        let context = NodeContext::new();
        let now = self
            .host
            .clock()
            .map(|clock| clock.now())
            .unwrap_or_else(chrono::Utc::now);
        let buffer = self.host.ports().batch_buffer.as_ref().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "BatchBufferPort".into(),
            }
        })?;
        let due = buffer.close_due(&context, now).await?;
        let source = self
            .host
            .event_source()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "RuntimeEventSource".into(),
            })?;
        let count = due.len();
        for delivery in due {
            source
                .deliver_closed_batch(&context, delivery)
                .await
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        Ok(count)
    }
}
