//! Remote blob transfer capability negotiation and storage operations.

use crate::adapters::remote::REMOTE_BLOB_UNARY_LIMIT_BYTES;
use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    BLOB_TRANSFER_STREAM_CAPABILITY, BLOB_TRANSFER_UNARY_CAPABILITY, BlobInput, BlobRef,
    BlobStorePort, BlobTransferConfig, MAX_BLOB_TRANSFER_BYTES,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use serde_json::json;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

pub struct RemoteBlobStorePort {
    transport: Arc<dyn PortBridgeTransport>,
    capabilities: Arc<OnceCell<BTreeSet<String>>>,
    blob_transfer: BlobTransferConfig,
}

impl RemoteBlobStorePort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self::with_config(transport, BlobTransferConfig::default())
    }

    pub fn with_config(
        transport: Arc<dyn PortBridgeTransport>,
        blob_transfer: BlobTransferConfig,
    ) -> Self {
        Self {
            transport,
            capabilities: Arc::new(OnceCell::new()),
            blob_transfer,
        }
    }

    async fn supports_transfer(&self) -> bool {
        let capabilities = self
            .capabilities
            .get_or_init(|| async {
                self.transport
                    .capabilities_detailed()
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .collect()
            })
            .await;
        capabilities.contains(BLOB_TRANSFER_STREAM_CAPABILITY)
            || capabilities.contains(BLOB_TRANSFER_UNARY_CAPABILITY)
    }
}

#[async_trait]
impl BlobStorePort for RemoteBlobStorePort {
    async fn put_if_absent(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        if blob.bytes.len() > REMOTE_BLOB_UNARY_LIMIT_BYTES {
            self.blob_transfer.validate(MAX_BLOB_TRANSFER_BYTES)?;
            if blob.bytes.len() > self.blob_transfer.max_transfer_bytes {
                return Err(CoreError::Message {
                    message: "remote blob exceeds the configured transfer limit".into(),
                });
            }
            if !self.supports_transfer().await {
                return Err(CoreError::Message {
                    message: "remote blob transfer capability is unavailable".into(),
                });
            }
            return self.transport.put_blob(context, blob).await;
        }
        invoke(
            &self.transport,
            context,
            "blobStorePort",
            "putIfAbsent",
            json!([{
                "bytes": blob.bytes,
                "contentType": blob.content_type,
                "schemaVersion": blob.schema_version,
            }]),
        )
        .await
        .and_then(from_value)
    }

    async fn get(&self, context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        if reference.size > REMOTE_BLOB_UNARY_LIMIT_BYTES as u64 {
            self.blob_transfer.validate(MAX_BLOB_TRANSFER_BYTES)?;
            if reference.size > self.blob_transfer.max_transfer_bytes as u64 {
                return Err(CoreError::Message {
                    message: "remote blob exceeds the configured transfer limit".into(),
                });
            }
            if !self.supports_transfer().await {
                return Err(CoreError::Message {
                    message: "remote blob transfer capability is unavailable".into(),
                });
            }
            return self.transport.get_blob(context, reference).await;
        }
        invoke(
            &self.transport,
            context,
            "blobStorePort",
            "get",
            json!([reference]),
        )
        .await
        .and_then(from_value)
    }

    async fn delete(&self, context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "blobStorePort",
            "delete",
            json!([reference]),
        )
        .await
    }

    async fn sweep_unreferenced(
        &self,
        context: &NodeContext,
        live_hashes: &CollectionsBTreeSet<String>,
        minimum_age: Duration,
    ) -> Result<usize, CoreError> {
        invoke(
            &self.transport,
            context,
            "blobStorePort",
            "sweepUnreferenced",
            json!([live_hashes, minimum_age.as_millis()]),
        )
        .await
        .and_then(from_value)
    }
}
