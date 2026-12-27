//! Remote secret, telemetry, configuration, cache, and placement ports.

use crate::adapters::remote::wire::{
    decode_worker_descriptors, from_value, invoke, invoke_unit, log_wire, metric_wire,
    selector_wire, serialize_error, worker_descriptor_from_wire, worker_descriptor_wire,
    worker_hello_wire, worker_hello_wire_for_engine,
};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    AssetResolverPort, CacheProvider, CircuitBreakerStore, ConfigProvider, DecisionTracePort,
    LogRecord, LogSink, MetricRecord, MetricsSink, PlacementPort, QueueHealth,
    QueueObservationPort, QueueObservationSnapshot, ResolvedAsset, ResolvedSchema, RuntimeEvent,
    RuntimeEventSink, SchemaRef, SchemaResolverPort, SecretProvider, StreamWorkerAdmission,
    WorkerHello,
};
use crate::contracts::telemetry::DecisionTraceEvent;
use crate::domain::context::{
    NodeContext, Scope, SelectorFingerprint, WorkerDescriptor, WorkerSelector,
};
use crate::domain::error::CoreError;
use crate::domain::node::CircuitBreakerPolicy;
use crate::domain::runtime::{SecretError, SecretString};
use crate::domain::state::AssetRef;
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

pub struct RemoteSecretProvider {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteSecretProvider {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl SecretProvider for RemoteSecretProvider {
    async fn resolve(&self, name: &str) -> Result<SecretString, SecretError> {
        let context = NodeContext::new();
        let value = invoke(
            &self.transport,
            &context,
            "secretProvider",
            "resolve",
            json!([{"name": name}]),
        )
        .await
        .map_err(|error| SecretError::Unavailable(error.to_string()))?;
        value
            .as_str()
            .map(SecretString::new)
            .ok_or_else(|| SecretError::NotFound(name.into()))
    }
}

pub struct RemoteLogSink {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteLogSink {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl LogSink for RemoteLogSink {
    async fn emit(&self, context: &NodeContext, record: LogRecord) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "logSink",
            "emit",
            json!([log_wire(&record)]),
        )
        .await
    }
}

pub struct RemoteMetricsSink {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteMetricsSink {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl MetricsSink for RemoteMetricsSink {
    async fn emit(&self, context: &NodeContext, record: MetricRecord) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "metricsSink",
            "emit",
            json!([metric_wire(&record)]),
        )
        .await
    }
}

pub struct RemoteRuntimeEventSink {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteRuntimeEventSink {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl RuntimeEventSink for RemoteRuntimeEventSink {
    async fn emit(&self, context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "runtimeEventSink",
            "emit",
            json!([serde_json::to_value(event).map_err(serialize_error)?]),
        )
        .await
    }
}

pub struct RemoteQueueObservation {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteQueueObservation {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl QueueObservationPort for RemoteQueueObservation {
    async fn observe_queue(
        &self,
        context: &NodeContext,
        queue: &str,
    ) -> Result<QueueObservationSnapshot, CoreError> {
        invoke(
            &self.transport,
            context,
            "queueObservation",
            "observeQueue",
            json!([queue]),
        )
        .await
        .and_then(from_value)
    }

    async fn deep_health(
        &self,
        context: &NodeContext,
        queue: &str,
    ) -> Result<QueueHealth, CoreError> {
        invoke(
            &self.transport,
            context,
            "queueObservation",
            "deepHealth",
            json!([queue]),
        )
        .await
        .and_then(from_value)
    }
}

pub struct RemoteCacheProvider {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteCacheProvider {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl CacheProvider for RemoteCacheProvider {
    async fn get(&self, context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "cacheProvider",
            "get",
            json!([key]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }

    async fn set(
        &self,
        context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        ttl: chrono::Duration,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "cacheProvider",
            "set",
            json!([key, value, ttl.num_milliseconds()]),
        )
        .await
    }

    async fn delete(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        invoke(
            &self.transport,
            context,
            "cacheProvider",
            "delete",
            json!([key]),
        )
        .await
        .and_then(from_value)
    }

    async fn exists(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        invoke(
            &self.transport,
            context,
            "cacheProvider",
            "exists",
            json!([key]),
        )
        .await
        .and_then(from_value)
    }
}

pub struct RemoteCircuitBreakerStore {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteCircuitBreakerStore {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl CircuitBreakerStore for RemoteCircuitBreakerStore {
    async fn allow(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
    ) -> Result<bool, CoreError> {
        invoke(
            &self.transport,
            context,
            "circuitBreakerStore",
            "allow",
            json!([key, policy]),
        )
        .await
        .and_then(from_value)
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        success: bool,
        policy: &CircuitBreakerPolicy,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "circuitBreakerStore",
            "record",
            json!([key, success, policy]),
        )
        .await
    }
}

pub struct RemoteConfigProvider {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteConfigProvider {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl ConfigProvider for RemoteConfigProvider {
    async fn load(&self, context: &NodeContext, workflow_id: &str) -> Result<JsonMap, CoreError> {
        invoke(
            &self.transport,
            context,
            "configProvider",
            "load",
            json!([workflow_id]),
        )
        .await
        .and_then(from_value)
    }
}

pub struct RemoteSchemaResolver {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteSchemaResolver {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl SchemaResolverPort for RemoteSchemaResolver {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &SchemaRef,
    ) -> Result<ResolvedSchema, CoreError> {
        invoke(
            &self.transport,
            context,
            "schemaResolverPort",
            "resolve",
            json!([reference]),
        )
        .await
        .and_then(|value| {
            Ok(ResolvedSchema {
                reference: from_value(value.get("reference").cloned().unwrap_or(Value::Null))?,
                schema: from_value(value.get("schema").cloned().unwrap_or_else(|| json!({})))?,
            })
        })
    }
}

pub struct RemoteAssetResolver {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteAssetResolver {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl AssetResolverPort for RemoteAssetResolver {
    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        invoke(
            &self.transport,
            context,
            "assetResolverPort",
            "resolve",
            json!([reference]),
        )
        .await
        .and_then(from_value)
    }
}

pub struct RemoteDecisionTracePort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteDecisionTracePort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl DecisionTracePort for RemoteDecisionTracePort {
    async fn emit(
        &self,
        context: &NodeContext,
        event: DecisionTraceEvent,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "decisionTracePort",
            "emit",
            json!([event]),
        )
        .await
    }
}

pub struct RemotePlacementPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemotePlacementPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl PlacementPort for RemotePlacementPort {
    async fn register(
        &self,
        context: &NodeContext,
        descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "register",
            json!([worker_descriptor_wire(&descriptor)]),
        )
        .await
    }

    async fn register_hello(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        scopes: &BTreeSet<Scope>,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "register",
            json!([worker_hello_wire(hello, scopes)]),
        )
        .await
    }

    async fn register_hello_for_engine(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        scopes: &BTreeSet<Scope>,
        engine_instance_id: &str,
        engine_epoch: u64,
    ) -> Result<(), CoreError> {
        let mut descriptor = hello.descriptor(Utc::now())?;
        descriptor.scopes.clone_from(scopes);
        descriptor.engine_instance_id = Some(engine_instance_id.to_owned());
        descriptor.engine_epoch = Some(engine_epoch);
        descriptor.validate()?;
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "register",
            json!([worker_hello_wire_for_engine(
                hello,
                scopes,
                engine_instance_id,
                engine_epoch,
            )]),
        )
        .await
    }

    async fn observe(
        &self,
        context: &NodeContext,
        worker_id: &str,
        at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "observe",
            json!([worker_id, at.timestamp_millis()]),
        )
        .await
    }

    async fn observe_capacity(
        &self,
        context: &NodeContext,
        worker_id: &str,
        available_slots: u32,
        active_leases: u32,
        draining: bool,
        at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "observeCapacity",
            json!([
                worker_id,
                available_slots,
                active_leases,
                draining,
                at.timestamp_millis()
            ]),
        )
        .await
    }

    async fn set_draining(
        &self,
        context: &NodeContext,
        worker_id: &str,
        draining: bool,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "setDraining",
            json!([worker_id, draining]),
        )
        .await
    }

    async fn candidates(
        &self,
        context: &NodeContext,
        selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        invoke(
            &self.transport,
            context,
            "placementPort",
            "candidates",
            json!([selector_wire(selector)]),
        )
        .await
        .and_then(|value| decode_worker_descriptors(&value))
    }

    async fn descriptor(
        &self,
        context: &NodeContext,
        worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "placementPort",
            "descriptor",
            json!([worker_id]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        worker_descriptor_from_wire(&value).map(Some)
    }

    async fn workers(&self, context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        invoke(
            &self.transport,
            context,
            "placementPort",
            "workers",
            json!([]),
        )
        .await
        .and_then(|value| decode_worker_descriptors(&value))
    }

    async fn scan_stale(
        &self,
        context: &NodeContext,
        now: DateTime<Utc>,
        threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "placementPort",
            "scanStale",
            json!([now.timestamp_millis(), threshold.as_millis()]),
        )
        .await?;
        if value.is_number() {
            return Ok(Vec::new());
        }
        decode_worker_descriptors(&value)
    }

    async fn recover_stale(
        &self,
        context: &NodeContext,
        worker_id: &str,
        expected_generation: u64,
        at: DateTime<Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        invoke(
            &self.transport,
            context,
            "placementPort",
            "recoverStale",
            json!([worker_id, expected_generation, at.timestamp_millis()]),
        )
        .await
        .and_then(|value| worker_descriptor_from_wire(&value))
    }

    async fn notify_on_compatible(
        &self,
        context: &NodeContext,
        fingerprint: &SelectorFingerprint,
        selector: &WorkerSelector,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "placementPort",
            "notifyOnCompatible",
            json!([fingerprint.as_str(), selector_wire(selector)]),
        )
        .await
    }

    async fn admit_stream_worker(
        &self,
        context: &NodeContext,
        hello: &WorkerHello,
        selector: &WorkerSelector,
        queue: &str,
    ) -> Result<Option<StreamWorkerAdmission>, CoreError> {
        let descriptor = self.descriptor(context, &hello.worker_id).await?;
        let Some(descriptor) = descriptor else {
            return Ok(None);
        };
        hello.admit_against(selector, &descriptor, queue)
    }
}
