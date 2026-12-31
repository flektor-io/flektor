use crate::adapters::plugin::slot_release::SlotReleasingCapabilities;
use crate::contracts::ports;
use crate::contracts::ports::{AssetResolverPort, ResolvedAsset};
use crate::contracts::telemetry::SpanName;
use crate::domain::context::{Baggage, ExecutionId, NodeContext, PrincipalKind};
use crate::domain::error::CoreError;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure, RetryHint};
use crate::domain::node::{
    ExecutionSnapshot, NodeDefinition, Operation, ResolvedInput, RunOutcome,
};
use crate::domain::runtime::TraceContext;
use crate::domain::state::AssetRef;
use crate::domain::state::PackagePin;
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use flektor_plugin_sdk as connector;
use flektor_plugin_sdk::{
    ArtifactReadStream, CapabilityInvocationContext, CapabilityInvocationRequest,
    ConnectorErrorKind, ConnectorHostContext, InvocationExecutionJournalProvider,
    InvocationJournalClaim, InvocationJournalOutcome, InvocationReservation,
    InvocationReservationProvider, OperatorError, PAYLOAD_HARD_MAX_BYTES, PayloadRef,
    ResourceResolver, StreamingArtifactStore, UploadSession,
};
use futures::future::ready as FutureReady;
use futures::{StreamExt, stream};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::mem::take as MemTake;
use std::sync::Arc;
use std::sync::atomic::AtomicU64 as SyncAtomicAtomicU64;
use std::sync::atomic::Ordering as SyncAtomicOrdering;
use std::time::Instant;
use tokio::runtime::Handle;
use tokio::sync::Mutex;
use tokio::task::JoinHandle as TaskJoinHandle;

#[derive(Clone)]
pub struct CoreOperatorBackend(pub ports::NodeFactory);

pub struct CapabilityConnectorKey;

impl ports::ConnectorKey for CapabilityConnectorKey {
    type Port = dyn connector::CapabilityInvoker;

    const NAME: &'static str = "capabilities";
}

pub struct EgressAuthorizerConnectorKey;

impl ports::ConnectorKey for EgressAuthorizerConnectorKey {
    type Port = dyn ports::EgressAuthorizer;

    const NAME: &'static str = "egress";
}

pub fn connector_registration(
    registration: ports::OperatorRegistration,
) -> connector::OperatorRegistration {
    let descriptor = descriptor_to_connector(&registration.descriptor);
    let factory = registration.factory;
    let backend = Arc::new(CoreOperatorBackend(factory.clone()));
    connector::OperatorRegistration::new(descriptor, Arc::new(CoreOperatorHandler { factory }))
        .with_backend(backend)
}

pub fn connector_operator_definition(
    registration: ports::OperatorRegistration,
) -> connector::ConnectorOperatorDefinition {
    connector::ConnectorOperatorDefinition::in_process(connector_registration(registration))
}

pub fn descriptor_to_connector(
    descriptor: &ports::OperatorDescriptor,
) -> connector::OperatorDescriptor {
    connector::OperatorDescriptor {
        kind: descriptor.kind.clone(),
        schema_version: descriptor.schema_version,
        label: descriptor.label.clone(),
        description: descriptor.description.clone(),
        category: descriptor.category.clone(),
        icon: descriptor.icon.clone(),
        config_schema: descriptor.config_schema.clone(),
        output_schema: descriptor.output_schema.clone(),
        graph_rules: descriptor.graph_rules.clone(),
        capabilities: descriptor.capabilities.clone(),
        effect: descriptor.effect.clone(),
        effect_variants: descriptor.effect_variants.clone(),
        required_ports: descriptor.required_ports.clone(),
        required_assets: descriptor.required_assets.clone(),
        ..Default::default()
    }
}

struct PluginUpload {
    artifact_handle: Option<ports::ArtifactWriteHandle>,
    metadata: Option<ports::ArtifactWriteMetadata>,
    parts: Vec<ports::ArtifactPart>,
    bytes: Vec<u8>,
}

struct ArtifactWriteGuard {
    store: Arc<dyn ports::ArtifactStorePort>,
    context: NodeContext,
    handle: Option<ports::ArtifactWriteHandle>,
}

impl ArtifactWriteGuard {
    fn new(
        store: Arc<dyn ports::ArtifactStorePort>,
        context: &NodeContext,
        handle: &ports::ArtifactWriteHandle,
    ) -> Self {
        Self {
            store,
            context: context.clone(),
            handle: Some(handle.clone()),
        }
    }

    fn disarm(&mut self) {
        self.handle = None;
    }

    async fn cancel(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = self.store.cancel_write(&self.context, &handle).await;
        }
    }
}

impl Drop for ArtifactWriteGuard {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let store = Arc::clone(&self.store);
        let context = self.context.clone();
        if let Ok(runtime) = Handle::try_current() {
            runtime.spawn(async move {
                let _ = store.cancel_write(&context, &handle).await;
            });
        }
    }
}

struct CoreStreamingArtifactStore {
    context: NodeContext,
    artifact_store: Option<Arc<dyn ports::ArtifactStorePort>>,
    blob_store: Option<Arc<dyn ports::BlobStorePort>>,
    max_upload_bytes: u64,
    max_download_bytes: u64,
    next_id: SyncAtomicAtomicU64,
    uploads: Mutex<HashMap<String, PluginUpload>>,
}

impl CoreStreamingArtifactStore {
    fn new(
        context: &NodeContext,
        artifact_store: Option<Arc<dyn ports::ArtifactStorePort>>,
        blob_store: Option<Arc<dyn ports::BlobStorePort>>,
        max_bytes: usize,
        payload_bounds: &connector::PayloadBounds,
    ) -> Self {
        let host_limit = (max_bytes as u64).min(PAYLOAD_HARD_MAX_BYTES);
        Self {
            context: context.clone(),
            artifact_store,
            blob_store,
            max_upload_bytes: payload_bounds.upload_max_bytes.min(host_limit),
            max_download_bytes: payload_bounds.download_max_bytes.min(host_limit),
            next_id: SyncAtomicAtomicU64::new(1),
            uploads: Mutex::new(HashMap::new()),
        }
    }

    fn error(kind: ConnectorErrorKind, message: impl Into<String>) -> OperatorError {
        OperatorError::new("FLEKTOR.PAYLOAD.STORE", message).with_kind(kind)
    }

    fn scope(&self) -> Result<ports::ArtifactScope, OperatorError> {
        ports::ArtifactScope::new(
            self.context.execution.scope.organization_id.clone(),
            self.context.execution.scope.project_id.clone(),
        )
        .map_err(|error| Self::error(ConnectorErrorKind::Configuration, error.to_string()))
    }

    fn artifact_metadata(
        &self,
        media_type: Option<&str>,
        max_bytes: u64,
    ) -> Result<ports::ArtifactWriteMetadata, OperatorError> {
        let scope = self.scope()?;
        let producer = ports::ArtifactProducer {
            workflow_id: self.context.execution.workflow_id.clone(),
            version: self.context.execution.version.clone(),
            execution_id: self.context.execution.execution.execution_id.to_string(),
            node_id: self.context.execution.invocation_id.clone(),
            attempt: self.context.execution.attempt.max(0) as u32,
        };
        Ok(ports::ArtifactWriteMetadata {
            scope,
            content_type: media_type
                .filter(|value| !value.trim().is_empty())
                .unwrap_or("application/octet-stream")
                .to_owned(),
            format: ports::ARROW_IPC_FORMAT.into(),
            schema_fingerprint: ports::ArtifactScope::content_hash(b"flektor-plugin-payload-v1"),
            producer,
            retention: ports::ArtifactRetention {
                class: "host".into(),
                expires_at: None,
            },
            idempotency_key: self.context.execution.idempotency_key.clone(),
            max_bytes,
            max_parts: ports::ARTIFACT_MAX_PARTS as u32,
        })
    }

    fn artifact_reference(reference: &ports::ArtifactRef) -> Result<String, OperatorError> {
        serde_json::to_string(reference)
            .map(|value| format!("artifact-json:{value}"))
            .map_err(|error| Self::error(ConnectorErrorKind::Integrity, error.to_string()))
    }

    fn blob_reference(reference: &ports::BlobRef) -> Result<String, OperatorError> {
        serde_json::to_string(reference)
            .map(|value| format!("blob-json:{value}"))
            .map_err(|error| Self::error(ConnectorErrorKind::Integrity, error.to_string()))
    }
}

#[async_trait]
impl StreamingArtifactStore for CoreStreamingArtifactStore {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        if self.context.cancellation.is_cancelled() {
            return Err(Self::error(
                ConnectorErrorKind::Cancelled,
                "artifact upload cancelled",
            ));
        }
        if size_hint.is_some_and(|size| size > self.max_upload_bytes) {
            return Err(Self::error(
                ConnectorErrorKind::Validation,
                "artifact upload exceeds its effective payload limit",
            ));
        }
        if self.artifact_store.is_none() && self.blob_store.is_none() {
            return Err(Self::error(
                ConnectorErrorKind::Configuration,
                "core artifact and blob stores are not configured",
            ));
        }
        let id = format!(
            "plugin-upload-{}",
            self.next_id.fetch_add(1, SyncAtomicOrdering::Relaxed)
        );
        let artifact_handle = if let Some(store) = &self.artifact_store {
            Some(
                store
                    .begin_write(
                        &self.context,
                        self.artifact_metadata(media_type.as_deref(), self.max_upload_bytes)?,
                    )
                    .await
                    .map_err(|error| {
                        Self::error(ConnectorErrorKind::Transient, error.to_string())
                    })?,
            )
        } else {
            None
        };
        let mut write_guard = match (&self.artifact_store, &artifact_handle) {
            (Some(store), Some(handle)) => Some(ArtifactWriteGuard::new(
                Arc::clone(store),
                &self.context,
                handle,
            )),
            _ => None,
        };
        let metadata = if artifact_handle.is_some() {
            Some(self.artifact_metadata(media_type.as_deref(), self.max_upload_bytes)?)
        } else {
            None
        };
        self.uploads.lock().await.insert(
            id.clone(),
            PluginUpload {
                artifact_handle,
                metadata,
                parts: Vec::new(),
                bytes: Vec::new(),
            },
        );
        if let Some(write_guard) = &mut write_guard {
            write_guard.disarm();
        }
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: Some("host-local".into()),
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        if self.context.cancellation.is_cancelled() {
            return Err(Self::error(
                ConnectorErrorKind::Cancelled,
                "artifact upload cancelled",
            ));
        }
        if chunk.is_empty() {
            return Err(Self::error(
                ConnectorErrorKind::Validation,
                "artifact chunks must not be empty",
            ));
        }
        let mut uploads = self.uploads.lock().await;
        let upload = uploads.get_mut(&session.id).ok_or_else(|| {
            Self::error(
                ConnectorErrorKind::NotFound,
                "artifact upload session is unknown",
            )
        })?;
        let received = upload.bytes.len() as u64;
        if transfer_limit_exceeded(received, chunk.len() as u64, self.max_upload_bytes) {
            return Err(Self::error(
                ConnectorErrorKind::Validation,
                "artifact upload exceeds its effective payload limit",
            ));
        }
        if let (Some(store), Some(handle)) = (&self.artifact_store, &upload.artifact_handle) {
            let mut write_guard = ArtifactWriteGuard::new(Arc::clone(store), &self.context, handle);
            match store
                .write_part(&self.context, handle, chunk.to_vec())
                .await
            {
                Ok(part) => {
                    write_guard.disarm();
                    upload.parts.push(part);
                }
                Err(error) => {
                    write_guard.disarm();
                    return Err(Self::error(
                        ConnectorErrorKind::Transient,
                        error.to_string(),
                    ));
                }
            }
        }
        upload.bytes.extend_from_slice(chunk);
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let mut upload = self
            .uploads
            .lock()
            .await
            .remove(&session.id)
            .ok_or_else(|| {
                Self::error(
                    ConnectorErrorKind::NotFound,
                    "artifact upload session is unknown",
                )
            })?;
        if upload.bytes.is_empty() {
            return Err(Self::error(
                ConnectorErrorKind::Validation,
                "artifact upload is empty",
            ));
        }
        if let (Some(store), Some(handle), Some(metadata)) = (
            &self.artifact_store,
            &upload.artifact_handle,
            &upload.metadata,
        ) {
            let mut write_guard = ArtifactWriteGuard::new(Arc::clone(store), &self.context, handle);
            let manifest = ports::ArtifactManifest {
                schema_version: ports::ARTIFACT_SCHEMA_VERSION,
                content_type: metadata.content_type.clone(),
                format: metadata.format.clone(),
                schema_fingerprint: metadata.schema_fingerprint.clone(),
                partitions: upload
                    .parts
                    .iter()
                    .map(|part| ports::ArtifactPartition {
                        digest: part.digest.clone(),
                        byte_size: part.byte_size,
                        format: metadata.format.clone(),
                        statistics: Default::default(),
                    })
                    .collect(),
            };
            let reference = match store.finish_write(&self.context, handle, manifest).await {
                Ok(reference) => reference,
                Err(error) => {
                    write_guard.cancel().await;
                    return Err(Self::error(
                        ConnectorErrorKind::Transient,
                        error.to_string(),
                    ));
                }
            };
            write_guard.disarm();
            if let Some(expected) = expected_digest {
                store
                    .verify_content_digest(&self.context, &reference, expected)
                    .await
                    .map_err(|error| {
                        Self::error(ConnectorErrorKind::Integrity, error.to_string())
                    })?;
            }
            let digest = expected_digest
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| ports::ArtifactScope::content_hash(&upload.bytes));
            return Ok(PayloadRef::Artifact {
                reference: Self::artifact_reference(&reference)?,
                digest,
                size_bytes: reference.byte_size,
                media_type: Some(reference.content_type),
            });
        }
        let store = self.blob_store.as_ref().ok_or_else(|| {
            Self::error(
                ConnectorErrorKind::Configuration,
                "core blob store is not configured",
            )
        })?;
        let reference = store
            .put_if_absent(
                &self.context,
                ports::BlobInput {
                    bytes: MemTake(&mut upload.bytes),
                    content_type: session
                        .media_type
                        .clone()
                        .unwrap_or_else(|| "application/octet-stream".into()),
                    schema_version: ports::BLOB_SCHEMA_VERSION,
                },
            )
            .await
            .map_err(|error| Self::error(ConnectorErrorKind::Transient, error.to_string()))?;
        if let Some(expected) = expected_digest
            && expected != reference.hash
        {
            return Err(Self::error(
                ConnectorErrorKind::Integrity,
                "blob content digest does not match the expected digest",
            ));
        }
        Ok(PayloadRef::Artifact {
            reference: Self::blob_reference(&reference)?,
            digest: expected_digest
                .map(ToOwned::to_owned)
                .unwrap_or(reference.hash.clone()),
            size_bytes: reference.size,
            media_type: Some(reference.content_type),
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        if let Some(upload) = self.uploads.lock().await.remove(&session.id)
            && let (Some(store), Some(handle)) = (&self.artifact_store, &upload.artifact_handle)
        {
            store
                .cancel_write(&self.context, handle)
                .await
                .map_err(|error| Self::error(ConnectorErrorKind::Transient, error.to_string()))?;
        }
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        if let Some(encoded) = reference.strip_prefix("artifact-json:") {
            let reference = serde_json::from_str::<ports::ArtifactRef>(encoded)
                .map_err(|error| Self::error(ConnectorErrorKind::Validation, error.to_string()))?;
            let store = self.artifact_store.as_ref().ok_or_else(|| {
                Self::error(
                    ConnectorErrorKind::Configuration,
                    "core artifact store is not configured",
                )
            })?;
            if reference.byte_size > self.max_download_bytes {
                return Err(Self::error(
                    ConnectorErrorKind::Validation,
                    "artifact download exceeds its effective payload limit",
                ));
            }
            let stream = store
                .open_read(&self.context, &reference)
                .await
                .map_err(|error| Self::error(ConnectorErrorKind::Transient, error.to_string()))?;
            let stream = Box::pin(stream.map(|chunk| {
                chunk.map_err(|error| Self::error(ConnectorErrorKind::Integrity, error.to_string()))
            }));
            return Ok(bounded_download_stream(stream, self.max_download_bytes));
        }
        if let Some(encoded) = reference.strip_prefix("blob-json:") {
            let reference = serde_json::from_str::<ports::BlobRef>(encoded)
                .map_err(|error| Self::error(ConnectorErrorKind::Validation, error.to_string()))?;
            let store = self.blob_store.as_ref().ok_or_else(|| {
                Self::error(
                    ConnectorErrorKind::Configuration,
                    "core blob store is not configured",
                )
            })?;
            if reference.size > self.max_download_bytes {
                return Err(Self::error(
                    ConnectorErrorKind::Validation,
                    "blob download exceeds its effective payload limit",
                ));
            }
            let bytes = store
                .get(&self.context, &reference)
                .await
                .map_err(|error| Self::error(ConnectorErrorKind::Transient, error.to_string()))?;
            if bytes.len() as u64 > self.max_download_bytes {
                return Err(Self::error(
                    ConnectorErrorKind::Integrity,
                    "blob store returned more bytes than declared",
                ));
            }
            return Ok(Box::pin(stream::once(async move { Ok(bytes) })));
        }
        Err(Self::error(
            ConnectorErrorKind::Validation,
            "artifact reference is not a core artifact or blob reference",
        ))
    }
}

fn bounded_download_stream(source: ArtifactReadStream, max_bytes: u64) -> ArtifactReadStream {
    // ArtifactRef metadata is checked before opening; count actual chunks too because a store
    // implementation must not be trusted to emit only the declared byte size.
    Box::pin(source.scan(0_u64, move |received, chunk| {
        let next = match chunk {
            Ok(bytes) => {
                let total = received.saturating_add(bytes.len() as u64);
                if total > max_bytes {
                    Err(OperatorError::new(
                        "FLEKTOR.PAYLOAD.STORE",
                        "artifact download exceeds its effective payload limit",
                    )
                    .with_kind(ConnectorErrorKind::Validation))
                } else {
                    *received = total;
                    Ok(bytes)
                }
            }
            Err(error) => Err(error),
        };
        FutureReady(Some(next))
    }))
}

fn transfer_limit_exceeded(received: u64, incoming: u64, maximum: u64) -> bool {
    received.saturating_add(incoming) > maximum
}

pub fn descriptor_to_core(descriptor: &connector::OperatorDescriptor) -> ports::OperatorDescriptor {
    ports::OperatorDescriptor {
        kind: descriptor.kind.clone(),
        schema_version: descriptor.schema_version,
        label: descriptor.label.clone(),
        description: descriptor.description.clone(),
        category: descriptor.category.clone(),
        icon: descriptor.icon.clone(),
        config_schema: descriptor.config_schema.clone(),
        output_schema: descriptor.output_schema.clone(),
        graph_rules: descriptor.graph_rules.clone(),
        capabilities: descriptor.capabilities.clone(),
        effect: descriptor.effect.clone(),
        effect_variants: descriptor.effect_variants.clone(),
        required_ports: descriptor.required_ports.clone(),
        required_assets: descriptor.required_assets.clone(),
    }
}

pub fn install_connector_package(
    package: &dyn connector::ConnectorPackage,
    registry: &dyn ports::OperatorRegistry,
) -> Result<(), CoreError> {
    install_connector_package_with_pin(package, registry, None)
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: checked above."
)]
pub fn install_connector_package_with_pin(
    package: &dyn connector::ConnectorPackage,
    registry: &dyn ports::OperatorRegistry,
    package_pin: Option<PackagePin>,
) -> Result<(), CoreError> {
    package.validate().map_err(|error| CoreError::Message {
        message: error.to_string(),
    })?;

    let mut executable = Vec::new();
    let mut catalog = Vec::new();
    for definition in package.operators() {
        let descriptor = descriptor_to_core(&definition.descriptor);
        if let Some(backend) = definition.backend()
            && let Some(native) = backend.downcast_ref::<CoreOperatorBackend>()
        {
            executable.push(ports::OperatorRegistration {
                descriptor,
                factory: native.0.clone(),
            });
            continue;
        }
        if definition.in_process.is_some() {
            let payload_bounds = definition.descriptor.payload_bounds.clone();
            executable.push(ports::OperatorRegistration {
                descriptor: descriptor.clone(),
                factory: Arc::new({
                    let handler = definition.in_process.clone().expect("checked above");
                    move || {
                        Box::new(NeutralNodeOperator::new(
                            descriptor.clone(),
                            handler.clone(),
                            payload_bounds.clone(),
                        )) as Box<dyn ports::NodeOperator>
                    }
                }),
            });
        } else {
            catalog.push(ports::CatalogEntry::new(
                descriptor,
                ports::ImplementationState::Available,
            ));
        }
    }

    registry.register_package_with_catalog(
        ports::ConnectorPackageRegistration {
            owner: package.manifest().package_id.clone(),
            operators: executable,
            package_pin,
        },
        catalog,
    )
}

struct CoreOperatorHandler {
    factory: ports::NodeFactory,
}

#[async_trait]
impl connector::OperatorHandler for CoreOperatorHandler {
    async fn invoke(
        &self,
        invocation: connector::Invocation,
    ) -> Result<connector::OperatorOutput, connector::OperatorError> {
        let node = (self.factory)();
        let runtime = invocation
            .services
            .host_context
            .as_ref()
            .and_then(|context| context.downcast_ref::<ports::NodeRuntime>())
            .cloned()
            .unwrap_or_default();
        run_native_node(node, invocation, runtime).await
    }
}

struct NeutralNodeOperator {
    spec: NodeDefinition,
    handler: Arc<dyn connector::OperatorHandler>,
    payload_bounds: connector::PayloadBounds,
    required_assets: Vec<String>,
}

impl NeutralNodeOperator {
    fn new(
        descriptor: ports::OperatorDescriptor,
        handler: Arc<dyn connector::OperatorHandler>,
        payload_bounds: connector::PayloadBounds,
    ) -> Self {
        let required_assets = descriptor.required_assets.clone();
        Self {
            spec: NodeDefinition {
                id: descriptor.kind.clone(),
                operation: Operation::Custom(descriptor.kind),
                ..NodeDefinition::default()
            },
            handler,
            payload_bounds,
            required_assets,
        }
    }
}

#[async_trait]
impl ports::NodeOperator for NeutralNodeOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &ports::NodeRuntime,
    ) -> Result<RunOutcome, ports::Error> {
        let egress = resolve_invocation_egress(context, runtime)
            .await
            .map_err(|_| ports::Error::Message("egress policy resolution failed".into()))?;
        let mut invocation = invocation_from_native_with_bounds_and_egress(
            &self.spec,
            context,
            &input,
            runtime,
            &self.payload_bounds,
            egress,
        );
        invocation.node_id = input.node.id.clone();
        let _cancellation_bridge = InvocationCancellationBridge::new(
            context,
            Arc::clone(&invocation.services.cancellation),
        );
        invocation.services.resources = CoreAssetResourceResolver::resolve_required_assets(
            &self.required_assets,
            &input.values,
            context,
            runtime.ports.asset_registry.as_deref(),
            Arc::clone(&invocation.services.resources),
        )
        .await;
        if context.is_cancelled() {
            invocation.services.cancellation.cancel();
        }
        let output = self
            .handler
            .invoke(invocation)
            .await
            .map_err(map_capability_operator_error)?;
        let encoded_output = output.output.clone();
        serde_json::from_value(encoded_output)
            .map_err(|error| {
                ports::Error::Message(format!("decode neutral operator output: {error}"))
            })
            .or_else(|_| {
                let _ = runtime;
                Ok(RunOutcome::complete(output_to_map(&output)))
            })
    }
}

struct CoreAssetResourceResolver {
    resolved: HashMap<String, Value>,
    fallback: Arc<dyn ResourceResolver>,
}

impl CoreAssetResourceResolver {
    async fn resolve_required_assets(
        required_assets: &[String],
        values: &Map<String, Value>,
        context: &NodeContext,
        registry: Option<&dyn AssetResolverPort>,
        fallback: Arc<dyn ResourceResolver>,
    ) -> Arc<dyn ResourceResolver> {
        let mut resolved = HashMap::with_capacity(required_assets.len());
        if context.is_cancelled()
            || context
                .execution
                .deadline_at
                .is_some_and(|deadline| deadline <= context.now())
        {
            return Arc::new(Self { resolved, fallback });
        }
        if let Some(registry) = registry {
            for asset_field in required_assets {
                let Some(pin) = values.get(asset_field).and_then(Self::asset_pin) else {
                    continue;
                };
                let Ok(asset) = registry.resolve(context, &pin).await else {
                    continue;
                };
                if asset.reference.id != pin.id || asset.reference.version != pin.version {
                    continue;
                }
                let Ok(digest) = ResolvedAsset::payload_digest(&asset.payload) else {
                    continue;
                };
                resolved.insert(
                    format!("asset:{}:{}", pin.id, pin.version),
                    json!({"digest": digest, "payload": asset.payload}),
                );
            }
        }
        Arc::new(Self { resolved, fallback })
    }

    fn asset_pin(value: &Value) -> Option<AssetRef> {
        let object = value.as_object()?;
        Some(AssetRef {
            id: object.get("id")?.as_str()?.to_owned(),
            version: object.get("version")?.as_u64()?,
            digest: object
                .get("digest")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
        })
    }
}

impl ResourceResolver for CoreAssetResourceResolver {
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
        self.resolved
            .get(resource)
            .cloned()
            .map(Ok)
            .unwrap_or_else(|| self.fallback.resolve(resource))
    }
}

async fn run_native_node(
    node: Box<dyn ports::NodeOperator>,
    invocation: connector::Invocation,
    mut runtime: ports::NodeRuntime,
) -> Result<connector::OperatorOutput, connector::OperatorError> {
    invocation.services.check_cancelled()?;
    let mut spec = node.spec().clone();
    let values = match invocation.input {
        Value::Object(values) => values,
        value => serde_json::Map::from_iter([(String::from("value"), value)]),
    };
    spec.input = values.clone();
    let state = match invocation.state {
        Value::Object(state) => state,
        value => serde_json::Map::from_iter([(String::from("value"), value)]),
    };
    let metadata = invocation.metadata;
    let traceparent = invocation.traceparent;
    let tracestate = invocation.tracestate;
    let baggage = invocation.baggage;
    let input = ResolvedInput {
        node: Arc::new(spec.clone()),
        values,
        snapshot: Arc::new(ExecutionSnapshot {
            config: state,
            context: Arc::new(metadata.clone().into_iter().collect()),
            ..ExecutionSnapshot::default()
        }),
        ..ResolvedInput::default()
    };
    let services = invocation.services;
    runtime.ports.limits.transport_bytes = services.limits.max_payload_bytes;
    runtime.ports.limits.state_bytes = services.limits.max_memory_bytes;
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(services.capabilities.clone());
    let mut context = NodeContext::new();
    let _cancellation_bridge =
        InvocationCancellationBridge::new(&context, Arc::clone(&services.cancellation));
    context.execution.execution.execution_id = ExecutionId::try_from(invocation.execution_id)
        .map_err(|_| connector::OperatorError::invalid("invocation execution id is invalid"))?;
    context.execution.invocation_id = invocation.invocation_id;
    context.execution.idempotency_key = invocation.idempotency_key;
    context.execution.attempt = invocation.attempt.max(0) as i64;
    context.execution.workflow_id = metadata_string(&metadata, "workflowId");
    context.execution.version = metadata_string(&metadata, "version");
    context.execution.namespace = metadata_string(&metadata, "namespace");
    context.execution.environment = metadata_string(&metadata, "environment");
    context.execution.metadata = metadata.into_iter().collect();
    let trace = TraceContext::adopt_or_start(
        (!traceparent.is_empty()).then_some(traceparent.as_str()),
        (!tracestate.is_empty()).then_some(tracestate.as_str()),
        &context.execution.invocation_id,
    );
    context.execution.set_trace_context(&trace);
    context.execution.baggage = Baggage::from_header(&baggage).0;
    if let Some(deadline) = services.deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        context.execution.deadline_at = Some(
            chrono::Utc::now()
                + chrono::Duration::from_std(remaining)
                    .unwrap_or_else(|_| chrono::Duration::zero()),
        );
    }
    let outcome = match node.run(&context, input, &runtime).await {
        Ok(outcome) => outcome,
        Err(error) => {
            return Err(connector::OperatorError::new(
                "FLEKTOR.OPERATOR.FAILED",
                error.to_string(),
            ));
        }
    };
    let output = serde_json::to_value(&outcome).map_err(|error| {
        connector::OperatorError::new("FLEKTOR.OPERATOR.OUTPUT_ENCODE_FAILED", error.to_string())
    })?;
    Ok(connector::OperatorOutput {
        output,
        ..Default::default()
    })
}

/// Ties the core token and the neutral plugin signal together for exactly one invocation.
/// Dropping the guard aborts its waiter so completed invocations do not leave idle tasks behind.
struct InvocationCancellationBridge {
    waiter: TaskJoinHandle<()>,
}

impl InvocationCancellationBridge {
    fn new(context: &NodeContext, plugin: Arc<connector::CancellationContext>) -> Self {
        let core = context.cancellation.clone();
        let waiter = tokio::spawn(async move {
            tokio::select! {
                _ = core.cancelled() => {}
                _ = plugin.cancelled() => {}
            }
            core.cancel();
            plugin.cancel();
        });
        Self { waiter }
    }
}

impl Drop for InvocationCancellationBridge {
    fn drop(&mut self) {
        self.waiter.abort();
    }
}

#[cfg(test)]
fn invocation_from_native(
    spec: &NodeDefinition,
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &ports::NodeRuntime,
) -> connector::Invocation {
    invocation_from_native_with_bounds(
        spec,
        context,
        input,
        runtime,
        &connector::PayloadBounds::default(),
    )
}

#[cfg(test)]
fn invocation_from_native_with_bounds(
    spec: &NodeDefinition,
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &ports::NodeRuntime,
    payload_bounds: &connector::PayloadBounds,
) -> connector::Invocation {
    let authorizer = runtime
        .ports
        .connector::<EgressAuthorizerConnectorKey>()
        .ok()
        .map(|authorizer| authorizer.snapshot_for_invocation().unwrap_or(authorizer));
    invocation_from_native_with_bounds_and_egress(
        spec,
        context,
        input,
        runtime,
        payload_bounds,
        InvocationEgressSnapshot {
            authorizer,
            policy_json: Vec::new(),
            revision: None,
        },
    )
}

struct InvocationEgressSnapshot {
    authorizer: Option<Arc<dyn ports::EgressAuthorizer>>,
    policy_json: Vec<u8>,
    revision: Option<u64>,
}

async fn resolve_invocation_egress(
    context: &NodeContext,
    runtime: &ports::NodeRuntime,
) -> Result<InvocationEgressSnapshot, CoreError> {
    let base = runtime
        .ports
        .connector::<EgressAuthorizerConnectorKey>()
        .ok();
    let tenant_policy = if let Some(port) = &runtime.ports.tenant_egress_policy {
        Some(
            port.load_policy(&context.execution.scope.organization_id)
                .await?,
        )
    } else {
        None
    };
    let (policy, authorizer, revision) = match tenant_policy {
        Some(snapshot) => match snapshot.policy.clone() {
            Some(policy) => {
                let authorizer = base
                    .as_ref()
                    .and_then(|authorizer| authorizer.for_policy(&policy));
                (Some(policy), authorizer, Some(snapshot.revision))
            }
            None if snapshot.inherits_host_default => {
                let policy = base
                    .as_ref()
                    .and_then(|authorizer| authorizer.policy_for_invocation());
                let authorizer = base
                    .map(|authorizer| authorizer.snapshot_for_invocation().unwrap_or(authorizer));
                (policy, authorizer, Some(snapshot.revision))
            }
            None => {
                let policy = ports::EgressPolicy {
                    deny_by_default: true,
                    ..ports::EgressPolicy::default()
                };
                let authorizer = base
                    .as_ref()
                    .and_then(|authorizer| authorizer.for_policy(&policy));
                (Some(policy), authorizer, Some(snapshot.revision))
            }
        },
        None => {
            let policy = base
                .as_ref()
                .and_then(|authorizer| authorizer.policy_for_invocation());
            let authorizer =
                base.map(|authorizer| authorizer.snapshot_for_invocation().unwrap_or(authorizer));
            (policy, authorizer, None)
        }
    };
    let policy_json = policy
        .map(|policy| {
            serde_json::to_vec(&policy).map_err(|_| CoreError::Store {
                reason: "egress policy encoding failed".into(),
            })
        })
        .transpose()?
        .unwrap_or_default();
    Ok(InvocationEgressSnapshot {
        authorizer,
        policy_json,
        revision,
    })
}

fn invocation_from_native_with_bounds_and_egress(
    spec: &NodeDefinition,
    context: &NodeContext,
    input: &ResolvedInput,
    runtime: &ports::NodeRuntime,
    payload_bounds: &connector::PayloadBounds,
    egress: InvocationEgressSnapshot,
) -> connector::Invocation {
    let cancellation = Arc::new(connector::CancellationContext::default());
    if context.is_cancelled() {
        cancellation.cancel();
    }
    let default_limits = connector::ResourceLimits::default();
    let deadline_duration = context.execution.deadline_at.map(|deadline| {
        deadline
            .signed_duration_since(context.now())
            .to_std()
            .unwrap_or_default()
    });
    let max_duration = deadline_duration.unwrap_or(default_limits.max_duration);
    let capabilities = runtime
        .ports
        .connector::<CapabilityConnectorKey>()
        .unwrap_or_else(|_| connector::ConnectorServices::default().capabilities);
    let capabilities = match &context.executor_slot {
        Some(slot) => Arc::new(SlotReleasingCapabilities::new(
            capabilities,
            Arc::clone(slot),
        )) as Arc<dyn connector::CapabilityInvoker>,
        None => capabilities,
    };
    let secret_handles = input
        .secret_scope
        .as_deref()
        .map(|scope| scope.handles().map(ToOwned::to_owned).collect::<Vec<_>>())
        .unwrap_or_default();
    let mut metadata = context_metadata(context, &spec.id);
    if let Some(revision) = egress.revision {
        metadata.insert("flektor.egressPolicyRevision".into(), json!(revision));
    }
    let invocation_context = CapabilityInvocationContext {
        request_id: context.execution.execution.execution_id.to_string(),
        invocation_id: context.execution.invocation_id.clone(),
        attempt: context.execution.attempt.max(0) as u32,
        deadline_unix_ms: context
            .execution
            .deadline_at
            .map(|value| value.timestamp_millis() as u64),
        idempotency_key: context.execution.idempotency_key.clone(),
        traceparent: context.execution.trace_context().traceparent.to_header(),
        tracestate: context
            .execution
            .trace_context()
            .tracestate
            .unwrap_or_default(),
        baggage: context.execution.baggage.to_header(),
        principal: String::new(),
        hermetic: context.execution.hermetic,
        egress_policy_json: egress.policy_json.clone(),
        metadata: metadata.clone(),
        secret_handles: secret_handles.clone(),
        resource_refs: Vec::new(),
    };
    let capabilities = Arc::new(EgressAwareCapabilityInvoker {
        inner: Arc::clone(&capabilities),
        authorizer: egress.authorizer,
        hermetic: context.execution.hermetic,
        invocation_context,
        cancellation: Arc::clone(&cancellation),
    }) as Arc<dyn connector::CapabilityInvoker>;
    let artifacts = Arc::new(CoreStreamingArtifactStore::new(
        context,
        runtime.ports.artifact_store.clone(),
        runtime.ports.blob_store.clone(),
        runtime.ports.limits.transport_bytes,
        payload_bounds,
    )) as Arc<dyn connector::StreamingArtifactStore>;
    connector::Invocation {
        operation_kind: spec.execution_kind().to_string(),
        schema_version: 1,
        execution_id: context.execution.execution.execution_id.to_string(),
        invocation_id: context.execution.invocation_id.clone(),
        node_id: spec.id.clone(),
        attempt: context
            .execution
            .attempt
            .clamp(i32::MIN as i64, i32::MAX as i64) as i32,
        idempotency_key: context.execution.idempotency_key.clone(),
        hermetic: context.execution.hermetic,
        egress_policy_json: egress.policy_json,
        traceparent: context
            .execution
            .trace_context()
            .child(&format!(
                "{}:{}:{}",
                SpanName::NodeExecute.as_str(),
                context.execution.invocation_id,
                context.execution.attempt
            ))
            .traceparent
            .to_header(),
        tracestate: context
            .execution
            .trace_context()
            .tracestate
            .unwrap_or_default(),
        baggage: context.execution.baggage.to_header(),
        input: Value::Object(input.values.clone()),
        state: Value::Object(input.snapshot.config.clone()),
        metadata,
        secret_handles,
        resource_refs: Vec::new(),
        services: connector::ConnectorServices {
            cancellation,
            deadline: deadline_duration.map(|duration| Instant::now() + duration),
            limits: connector::ResourceLimits {
                max_payload_bytes: runtime.ports.limits.transport_bytes,
                max_memory_bytes: runtime.ports.limits.state_bytes,
                max_cpu_millis: default_limits.max_cpu_millis,
                max_duration,
            },
            artifacts,
            capabilities,
            host_context: runtime
                .ports
                .connector::<ports::HostConnectorExecutionCatalogConnectorKey>()
                .ok()
                .and_then(|catalog| catalog.journaled_operation(&spec.id))
                .map(|descriptor| {
                    let reservation_port = runtime
                        .ports
                        .connector::<ports::ExternalExecutionReservationConnectorKey>()
                        .ok();
                    let journal_port = runtime
                        .ports
                        .connector::<ports::ExternalExecutionJournalConnectorKey>()
                        .ok();
                    let provider = Arc::new(RuntimeInvocationReservationProvider {
                        context: context.clone(),
                        invocation_id: context.execution.invocation_id.clone(),
                        connector: descriptor.connector,
                        reservation_port,
                        journal_port,
                    });
                    let reservation_provider = provider
                        .reservation_port
                        .as_ref()
                        .map(|_| Arc::clone(&provider) as Arc<dyn InvocationReservationProvider>);
                    let journal_provider = provider.journal_port.as_ref().map(|_| {
                        Arc::clone(&provider) as Arc<dyn InvocationExecutionJournalProvider>
                    });
                    Arc::new(
                        ConnectorHostContext::new(
                            context.execution.scope.canonical_key(),
                            reservation_provider,
                        )
                        .with_journal_provider(journal_provider),
                    ) as connector::OpaqueBackend
                }),
            ..connector::ConnectorServices::default()
        },
    }
}

struct RuntimeInvocationReservationProvider {
    context: NodeContext,
    invocation_id: String,
    connector: &'static str,
    reservation_port: Option<Arc<dyn ports::ExternalExecutionReservationPort>>,
    journal_port: Option<Arc<dyn ports::ExternalExecutionJournalPort>>,
}

#[async_trait]
impl InvocationReservationProvider for RuntimeInvocationReservationProvider {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        let port = self.reservation_port.as_ref().ok_or_else(|| {
            RuntimeInvocationReservationProvider::map_error(
                ports::ExternalExecutionReservationError::Unavailable,
            )
        })?;
        let lease = port
            .acquire(
                &self.context,
                ports::ExternalExecutionReservationRequest {
                    connector: connector.to_owned(),
                    invocation_id: self.invocation_id.clone(),
                    resource_scope: resource_scope.to_owned(),
                    max_concurrent,
                },
            )
            .await
            .map_err(Self::map_error)?;
        Ok(Box::new(RuntimeInvocationReservation {
            lease: Some(lease),
        }))
    }
}

#[async_trait]
impl InvocationExecutionJournalProvider for RuntimeInvocationReservationProvider {
    async fn claim(&self, fingerprint: &str) -> Result<InvocationJournalOutcome, OperatorError> {
        let port = self
            .journal_port
            .as_ref()
            .ok_or_else(Self::journal_unavailable)?;
        let outcome = port
            .claim(
                &self.context,
                ports::ExternalExecutionJournalRequest {
                    connector: self.connector.into(),
                    invocation_id: self.invocation_id.clone(),
                    fingerprint: fingerprint.into(),
                },
            )
            .await
            .map_err(|_| Self::journal_unavailable())?;
        match outcome {
            ports::ExternalExecutionJournalClaimOutcome::Claimed { claim } => {
                Ok(InvocationJournalOutcome::Claimed {
                    claim: InvocationJournalClaim {
                        claim_id: claim.claim_id,
                        fingerprint: claim.request.fingerprint,
                    },
                })
            }
            ports::ExternalExecutionJournalClaimOutcome::InProgress { claim } => {
                Ok(InvocationJournalOutcome::InProgress {
                    claim: InvocationJournalClaim {
                        claim_id: claim.claim_id,
                        fingerprint: claim.request.fingerprint,
                    },
                })
            }
            ports::ExternalExecutionJournalClaimOutcome::Completed { receipt } => {
                Ok(InvocationJournalOutcome::Completed { receipt })
            }
            ports::ExternalExecutionJournalClaimOutcome::Conflict => {
                Ok(InvocationJournalOutcome::Conflict)
            }
        }
    }

    async fn complete(
        &self,
        claim: InvocationJournalClaim,
        receipt: Vec<u8>,
    ) -> Result<(), OperatorError> {
        let port = self
            .journal_port
            .as_ref()
            .ok_or_else(Self::journal_unavailable)?;
        port.complete(
            &self.context,
            &ports::ExternalExecutionJournalClaim {
                claim_id: claim.claim_id,
                request: ports::ExternalExecutionJournalRequest {
                    connector: self.connector.into(),
                    invocation_id: self.invocation_id.clone(),
                    fingerprint: claim.fingerprint,
                },
            },
            &receipt,
        )
        .await
        .map_err(|_| Self::journal_unavailable())
    }

    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
        let port = self
            .journal_port
            .as_ref()
            .ok_or_else(Self::journal_unavailable)?;
        port.release(
            &self.context,
            &ports::ExternalExecutionJournalClaim {
                claim_id: claim.claim_id,
                request: ports::ExternalExecutionJournalRequest {
                    connector: self.connector.into(),
                    invocation_id: self.invocation_id.clone(),
                    fingerprint: claim.fingerprint,
                },
            },
        )
        .await
        .map_err(|_| Self::journal_unavailable())
    }
}

impl RuntimeInvocationReservationProvider {
    fn map_error(error: ports::ExternalExecutionReservationError) -> OperatorError {
        match error {
            ports::ExternalExecutionReservationError::LimitExceeded => OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "Host external execution capacity is exhausted",
            )
            .with_kind(connector::ConnectorErrorKind::RateLimited),
            ports::ExternalExecutionReservationError::Unavailable => OperatorError::new(
                "EXTERNAL_RESERVATION_UNAVAILABLE",
                "Host external execution reservation is unavailable",
            )
            .with_kind(connector::ConnectorErrorKind::Transient),
            ports::ExternalExecutionReservationError::PolicyDenied => OperatorError::new(
                "EXTERNAL_POLICY_DENIED",
                "Host rejected the external execution reservation request",
            )
            .with_kind(connector::ConnectorErrorKind::Policy),
        }
    }

    fn journal_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_JOURNAL_UNAVAILABLE",
            "Host external execution journal is unavailable",
        )
        .with_kind(connector::ConnectorErrorKind::Transient)
    }
}

struct RuntimeInvocationReservation {
    lease: Option<Box<dyn ports::ExternalExecutionLease>>,
}

#[async_trait]
impl InvocationReservation for RuntimeInvocationReservation {
    async fn release(mut self: Box<Self>) -> Result<(), OperatorError> {
        let lease = self.lease.take().ok_or_else(|| {
            RuntimeInvocationReservationProvider::map_error(
                ports::ExternalExecutionReservationError::Unavailable,
            )
        })?;
        lease
            .release()
            .await
            .map_err(RuntimeInvocationReservationProvider::map_error)
    }

    async fn retain_on_uncertain(mut self: Box<Self>) -> Result<(), OperatorError> {
        let lease = self.lease.take().ok_or_else(|| {
            RuntimeInvocationReservationProvider::map_error(
                ports::ExternalExecutionReservationError::Unavailable,
            )
        })?;
        lease
            .retain_on_uncertain()
            .await
            .map_err(RuntimeInvocationReservationProvider::map_error)
    }
}

impl Drop for RuntimeInvocationReservation {
    fn drop(&mut self) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        if let Ok(runtime) = Handle::try_current() {
            runtime.spawn(async move {
                let _ = lease.release().await;
            });
        }
    }
}

struct EgressAwareCapabilityInvoker {
    inner: Arc<dyn connector::CapabilityInvoker>,
    authorizer: Option<Arc<dyn ports::EgressAuthorizer>>,
    hermetic: bool,
    invocation_context: CapabilityInvocationContext,
    cancellation: Arc<connector::CancellationContext>,
}

impl EgressAwareCapabilityInvoker {
    async fn authorize_and_pin(
        &self,
        capability: &str,
        input: &Value,
        context: &mut CapabilityInvocationContext,
    ) -> Result<(), connector::OperatorError> {
        if !capability_uses_egress(self.inner.as_ref(), capability) {
            return Ok(());
        }
        if context.hermetic || self.hermetic {
            return Err(connector::OperatorError::new(
                "FLEKTOR.EGRESS.DENIED",
                "network egress is denied for a hermetic activity",
            ));
        }
        let authorizer = self.authorizer.as_ref().ok_or_else(|| {
            connector::OperatorError::new(
                "FLEKTOR.EGRESS.UNAVAILABLE",
                "network egress policy is unavailable",
            )
        })?;
        let mut pinned = ports::PinnedAddresses::default();
        for egress in egress_requests(capability, input)? {
            let authorized = authorizer.authorize(egress).await.map_err(|error| {
                connector::OperatorError::new("FLEKTOR.EGRESS.DENIED", error.to_string())
            })?;
            pinned.insert(&authorized).map_err(|error| {
                connector::OperatorError::new("FLEKTOR.EGRESS.DENIED", error.to_string())
            })?;
        }
        context.metadata.insert(
            ports::PINNED_ADDRESSES_METADATA_KEY.into(),
            pinned.to_metadata(),
        );
        Ok(())
    }
}

#[async_trait]
impl connector::CapabilityInvoker for EgressAwareCapabilityInvoker {
    async fn invoke(
        &self,
        capability: &str,
        input: Value,
    ) -> Result<Value, connector::OperatorError> {
        if !capability_uses_egress(self.inner.as_ref(), capability) {
            return self.inner.invoke(capability, input).await;
        }
        let descriptor = self.inner.capability_descriptor(capability);
        self.invoke_with_context(CapabilityInvocationRequest {
            capability: capability.into(),
            operation: descriptor.map_or_else(String::new, |value| value.operation.clone()),
            descriptor_digest: descriptor.map_or_else(String::new, |value| value.digest.clone()),
            request_schema_digest: descriptor
                .map_or_else(String::new, |value| value.request_schema_digest.clone()),
            response_schema_digest: descriptor
                .map_or_else(String::new, |value| value.response_schema_digest.clone()),
            input,
            context: self.invocation_context.clone(),
        })
        .await
    }

    async fn invoke_required(
        &self,
        requirement: &connector::CapabilityRequirement,
        input: Value,
    ) -> Result<Value, connector::OperatorError> {
        requirement.validate().map_err(|error| {
            connector::OperatorError::new("FLEKTOR.CAPABILITY.INVALID", error.to_string())
        })?;
        self.invoke_with_context(CapabilityInvocationRequest {
            capability: requirement.name.clone(),
            operation: String::new(),
            descriptor_digest: String::new(),
            request_schema_digest: requirement.request_schema_digest.clone(),
            response_schema_digest: requirement.response_schema_digest.clone(),
            input,
            context: self.invocation_context.clone(),
        })
        .await
    }

    async fn invoke_with_context(
        &self,
        mut request: CapabilityInvocationRequest,
    ) -> Result<Value, connector::OperatorError> {
        if self.cancellation.is_cancelled() {
            return Err(connector::OperatorError::cancelled());
        }
        if request.context.request_id.is_empty() {
            request.context = self.invocation_context.clone();
        }
        if let Some(trusted) = self
            .invocation_context
            .metadata
            .get(ports::AUDIT_TRUSTED_CONTEXT_METADATA_KEY)
        {
            request.context.metadata.insert(
                ports::AUDIT_TRUSTED_CONTEXT_METADATA_KEY.into(),
                trusted.clone(),
            );
        }
        self.authorize_and_pin(&request.capability, &request.input, &mut request.context)
            .await?;
        if request.capability == "flektor.cache.operation.v1" {
            if self.invocation_context.egress_policy_json.is_empty() {
                return Err(connector::OperatorError::new(
                    connector::EGRESS_UNAVAILABLE,
                    "cache provider requires an invocation egress policy",
                ));
            }
            request.context.egress_policy_json = self.invocation_context.egress_policy_json.clone();
        }
        let output = self.inner.invoke_with_context(request).await?;
        if self.cancellation.is_cancelled() {
            return Err(connector::OperatorError::cancelled());
        }
        Ok(output)
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&connector::CapabilityDescriptor> {
        self.inner.capability_descriptor(capability)
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.inner.max_in_flight(capability)
    }
}

fn map_capability_operator_error(error: connector::OperatorError) -> ports::Error {
    let code = match error.code.as_str() {
        connector::CAPABILITY_MISSING => ErrorCode::CapabilityUnavailable,
        connector::CAPABILITY_UNAUTHORIZED => ErrorCode::AuthorizationDenied,
        connector::CAPABILITY_SCHEMA_INCOMPATIBLE | connector::CAPABILITY_INVALID => {
            ErrorCode::CapabilityIncompatible
        }
        "AUDIT_EVENT_INVALID" => ErrorCode::AuditEventInvalid,
        "AUDIT_EVENT_CONFLICT" => ErrorCode::AuditEventConflict,
        "AUDIT_QUERY_INVALID" => ErrorCode::AuditQueryInvalid,
        "AUDIT_CURSOR_INVALID" => ErrorCode::AuditCursorInvalid,
        "AUDIT_STORAGE_UNAVAILABLE" => ErrorCode::AuditStorageUnavailable,
        "DEPENDENCY_SATURATED" => ErrorCode::DependencySaturated,
        "AUTHORIZATION_DENIED" => ErrorCode::AuthorizationDenied,
        "AUTHORIZATION_UNAVAILABLE" => ErrorCode::AuthorizationUnavailable,
        connector::CAPABILITY_PROVIDER_FAILED => ErrorCode::AdapterFailed,
        connector::EGRESS_DENIED => ErrorCode::PolicyRejected,
        connector::EGRESS_UNAVAILABLE => ErrorCode::AuthorizationUnavailable,
        _ => return map_application_operator_error(error),
    };
    let behavior = if code.class().retryable {
        FailureBehavior::retry()
    } else {
        FailureBehavior::Fail
    };
    ports::Error::Classified(Box::new(NodeFailure::new(code, error.message, behavior)))
}

/// Keeps the message, classification, and retry guidance of an error raised by an operator.
fn map_application_operator_error(error: connector::OperatorError) -> ports::Error {
    let code = match error.kind {
        ConnectorErrorKind::Timeout => ErrorCode::NodeTimeout,
        ConnectorErrorKind::Cancelled => ErrorCode::Cancelled,
        _ => ErrorCode::NodeFailed,
    };
    let retryable = error.retryable();
    let behavior = if retryable {
        FailureBehavior::retry()
    } else {
        FailureBehavior::Fail
    };
    let mut details = JsonMap::new();
    if NodeFailure::is_safe_operation_code(&error.code) {
        let field = if error.code.starts_with("APP.") {
            "applicationCode"
        } else {
            "operatorCode"
        };
        details.insert(field.into(), Value::String(error.code));
    }
    details.insert("transportKind".into(), Value::from(error.kind.as_str()));
    if let Some(status) = error
        .details
        .get("statusCode")
        .filter(|value| value.is_u64())
    {
        details.insert("statusCode".into(), status.clone());
    }
    let mut failure = NodeFailure::new(code, error.message, behavior).with_details(details);
    if retryable && let Some(delay_seconds) = error.retry_after_seconds {
        failure.retry_hint = Some(RetryHint::RetryAfter {
            delay_ms: delay_seconds.saturating_mul(1_000),
        });
    }
    ports::Error::Classified(Box::new(failure))
}

fn capability_uses_egress(invoker: &dyn connector::CapabilityInvoker, capability: &str) -> bool {
    match invoker.capability_descriptor(capability) {
        Some(descriptor) if descriptor.name == capability => descriptor.egress,
        // Missing or mismatched descriptors cannot safely classify the requested operation.
        Some(_) => true,
        None => true,
    }
}

fn egress_request(
    capability: &str,
    input: &Value,
) -> Result<Option<ports::EgressRequest>, connector::OperatorError> {
    if matches!(
        capability,
        "flektor.ssh.exec.v1"
            | "flektor.ssh.transfer.v1"
            | "flektor.kubernetes.run.v1"
            | "flektor.sql.query.v1"
            | "flektor.sql.execute.v1"
            | "flektor.sql.batch.v1"
            | "flektor.cache.operation.v1"
            | ports::AUDIT_APPEND_CAPABILITY
            | ports::AUDIT_QUERY_CAPABILITY
    ) {
        // These delegated providers enforce their destination policy at their own host boundary.
        return Ok(None);
    }
    let object = input.as_object().ok_or_else(|| {
        connector::OperatorError::new(
            connector::EGRESS_DENIED,
            "network capability input must be an object",
        )
    })?;
    let (field, default_method, is_s3) = match capability {
        connector::HTTP_REQUEST_CAPABILITY => ("url", "GET", false),
        connector::HTTP_GRAPHQL_CAPABILITY => ("endpoint", "POST", false),
        connector::S3_TRANSFER_CAPABILITY => ("endpoint", "GET", true),
        _ => ("endpoint", "GET", false),
    };
    let url = if is_s3 {
        s3_egress_url(object)?
    } else {
        let raw = object
            .get(field)
            .or_else(|| object.get("url"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                connector::OperatorError::new(
                    connector::EGRESS_DENIED,
                    "network capability URL or endpoint is required",
                )
            })?;
        url::Url::parse(raw).map_err(|error| {
            connector::OperatorError::new(
                connector::EGRESS_DENIED,
                format!("network URL is invalid: {error}"),
            )
        })?
    };
    let method = object
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or(default_method);
    Ok(Some(ports::EgressRequest::new(url, method)))
}

fn egress_requests(
    capability: &str,
    input: &Value,
) -> Result<Vec<ports::EgressRequest>, connector::OperatorError> {
    let mut requests = egress_request(capability, input)?
        .into_iter()
        .collect::<Vec<_>>();
    if capability.to_ascii_lowercase().contains("http")
        && let Some(token_url) = input
            .get("auth")
            .and_then(Value::as_object)
            .and_then(|auth| auth.get("tokenUrl").or_else(|| auth.get("token_url")))
            .and_then(Value::as_str)
    {
        let url = url::Url::parse(token_url).map_err(|error| {
            connector::OperatorError::new(
                connector::EGRESS_DENIED,
                format!("OAuth2 token URL is invalid: {error}"),
            )
        })?;
        requests.push(ports::EgressRequest::new(url, "POST"));
    }
    Ok(requests)
}

fn s3_egress_url(
    object: &serde_json::Map<String, Value>,
) -> Result<url::Url, connector::OperatorError> {
    if let Some(endpoint) = object
        .get("endpoint")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
    {
        return url::Url::parse(endpoint).map_err(|error| {
            connector::OperatorError::new(
                connector::EGRESS_DENIED,
                format!("network URL is invalid: {error}"),
            )
        });
    }
    let bucket = object
        .get("bucket")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            connector::OperatorError::new(
                connector::EGRESS_DENIED,
                "network capability URL is required",
            )
        })?;
    let region = object
        .get("region")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("us-east-1");
    let raw = format!("https://{bucket}.s3.{region}.amazonaws.com");
    url::Url::parse(&raw).map_err(|error| {
        connector::OperatorError::new(
            connector::EGRESS_DENIED,
            format!("network URL is invalid: {error}"),
        )
    })
}

fn metadata_string(metadata: &BTreeMap<String, Value>, key: &str) -> String {
    metadata
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn context_metadata(context: &NodeContext, node_id: &str) -> BTreeMap<String, Value> {
    let mut metadata = context
        .execution
        .metadata
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    metadata.insert(
        "workflowId".into(),
        Value::String(context.execution.workflow_id.clone()),
    );
    metadata.insert(
        "version".into(),
        Value::String(context.execution.version.clone()),
    );
    metadata.insert(
        "namespace".into(),
        Value::String(context.execution.namespace.clone()),
    );
    metadata.insert(
        "environment".into(),
        Value::String(context.execution.environment.clone()),
    );
    metadata.insert(
        "organizationId".into(),
        Value::String(context.execution.scope.organization_id.clone()),
    );
    metadata.insert(
        "flektor.scopeKey".into(),
        Value::String(context.execution.scope.canonical_key()),
    );
    let actor_type = match context.execution.principal.kind {
        PrincipalKind::User => "user",
        PrincipalKind::Service => "service",
        PrincipalKind::System => "system",
        PrincipalKind::Delegated => "delegated",
    };
    metadata.insert(
        ports::AUDIT_TRUSTED_CONTEXT_METADATA_KEY.into(),
        serde_json::json!({
            "tenantId": context.execution.scope.canonical_key(),
            "actor": {
                "type": actor_type,
                "id": context.execution.principal.subject,
            },
            "executionRef": {
                "executionId": context.execution.execution.execution_id,
                "runId": context.execution.execution.run_id,
            },
            "nodeId": node_id,
        }),
    );
    metadata
}

fn output_to_map(output: &connector::OperatorOutput) -> JsonMap {
    match &output.output {
        Value::Object(map) => map.clone(),
        value => JsonMap::from_iter([("value".into(), value.clone())]),
    }
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;
