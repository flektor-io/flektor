use crate::adapters::remote::RemoteArtifactStorePort;
use crate::adapters::remote::wire::{from_value, invoke, invoke_unit};
use futures::stream::iter as StreamIter;

use crate::contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactRef, ArtifactStorePort, ArtifactStream,
    ArtifactWriteHandle, ArtifactWriteMetadata,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use serde_json::json;

#[async_trait]
impl ArtifactStorePort for RemoteArtifactStorePort {
    async fn begin_write(
        &self,
        context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "beginWrite",
            json!([metadata]),
        )
        .await
        .and_then(from_value)
    }

    async fn write_part(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "writePart",
            json!([handle, bytes]),
        )
        .await
        .and_then(from_value)
    }

    async fn finish_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "finishWrite",
            json!([handle, manifest]),
        )
        .await
        .and_then(from_value)
    }

    async fn cancel_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "artifactStorePort",
            "cancelWrite",
            json!([handle]),
        )
        .await
    }

    async fn open_read(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "openRead",
            json!([reference]),
        )
        .await?;
        let chunks = from_value::<Vec<Vec<u8>>>(value)?;
        Ok(Box::pin(StreamIter(chunks.into_iter().map(Ok))))
    }

    async fn describe(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "describe",
            json!([reference]),
        )
        .await
        .and_then(from_value)
    }

    async fn pin(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "artifactStorePort",
            "pin",
            json!([reference, owner]),
        )
        .await
    }

    async fn release(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "artifactStorePort",
            "release",
            json!([reference, owner]),
        )
        .await
    }

    async fn collect_garbage(&self, context: &NodeContext, now: &str) -> Result<usize, CoreError> {
        invoke(
            &self.transport,
            context,
            "artifactStorePort",
            "collectGarbage",
            json!([now]),
        )
        .await
        .and_then(from_value)
    }
}
