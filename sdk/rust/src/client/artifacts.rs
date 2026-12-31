//! Artifact operations of a session.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use flektor_contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartition,
    ArtifactRef, ArtifactScope, ArtifactWriteHandle, ArtifactWriteMetadata,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, from_str, json, to_string};

use crate::client::FlektorError;
use crate::client::Worker;

const INVOKE_METHOD: &str = "/flektor.control.v1.ControlService/InvokeArtifact";
/// The bytes of one request or response, which leaves room for their encoding.
const CHUNK_BYTES: u64 = 1024 * 1024;

/// Writes, reads, and retains artifacts of the session scope.
///
/// The Host needs an artifact store, for example the `objectStorage` section.
#[non_exhaustive]
pub struct Artifacts<'a> {
    worker: &'a Worker,
}

impl<'a> Artifacts<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { worker }
    }

    /// Returns the scope that the artifacts of this session belong to.
    pub fn scope(&self) -> Result<ArtifactScope, FlektorError> {
        let scope = &self.worker.scope;
        ArtifactScope::new(&scope.organization, &scope.project)
            .map_err(|_| FlektorError::Host("artifact scope is invalid".into()))
    }

    /// Writes `bytes` as one artifact, in partitions of 1 MiB, and returns its reference.
    ///
    /// The write is cancelled when a partition fails. The content type, the format, the schema
    /// fingerprint, and the scope come from `metadata`.
    pub async fn write(
        &self,
        metadata: ArtifactWriteMetadata,
        bytes: &[u8],
    ) -> Result<ArtifactRef, FlektorError> {
        let content_type = metadata.content_type.clone();
        let format = metadata.format.clone();
        let schema_fingerprint = metadata.schema_fingerprint.clone();
        let handle = self.begin_write(metadata).await?;
        let mut partitions = Vec::new();
        for chunk in bytes.chunks(CHUNK_BYTES as usize) {
            match self.write_part(&handle, chunk).await {
                Ok(part) => partitions.push(ArtifactPartition {
                    digest: part.digest,
                    byte_size: part.byte_size,
                    format: format.clone(),
                    statistics: Default::default(),
                }),
                Err(error) => {
                    // The store also removes abandoned writes, so the first error is reported.
                    let _ = self.cancel_write(&handle).await;
                    return Err(error);
                }
            }
        }
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type,
            format,
            schema_fingerprint,
            partitions,
        };
        self.finish_write(&handle, manifest).await
    }

    /// Starts a write session on the Host.
    pub async fn begin_write(
        &self,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, FlektorError> {
        self.output("beginWrite", json!({ "metadata": metadata }), &[])
            .await
    }

    /// Appends one partition to a write session.
    pub async fn write_part(
        &self,
        handle: &ArtifactWriteHandle,
        bytes: &[u8],
    ) -> Result<ArtifactPart, FlektorError> {
        self.output("writePart", json!({ "handle": handle }), bytes)
            .await
    }

    /// Completes a write session and makes the artifact visible.
    pub async fn finish_write(
        &self,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, FlektorError> {
        self.output(
            "finishWrite",
            json!({ "handle": handle, "manifest": manifest }),
            &[],
        )
        .await
    }

    /// Discards a write session.
    pub async fn cancel_write(&self, handle: &ArtifactWriteHandle) -> Result<(), FlektorError> {
        self.invoke("cancelWrite", json!({ "handle": handle }), &[])
            .await
            .map(|_| ())
    }

    /// Confirms that the artifact exists and returns its stored reference.
    pub async fn describe(&self, reference: &ArtifactRef) -> Result<ArtifactRef, FlektorError> {
        self.output("describe", json!({ "reference": reference }), &[])
            .await
    }

    /// Reads `byte_count` bytes from `offset`, at most 8 MiB in one call.
    pub async fn read_range(
        &self,
        reference: &ArtifactRef,
        offset: u64,
        byte_count: u64,
    ) -> Result<Vec<u8>, FlektorError> {
        let response = self
            .invoke(
                "read",
                json!({ "reference": reference, "offset": offset, "byteCount": byte_count }),
                &[],
            )
            .await?;
        STANDARD
            .decode(response["data"].as_str().unwrap_or_default())
            .map_err(|_| FlektorError::MissingResponse("artifact bytes"))
    }

    /// Reads the whole artifact into memory.
    pub async fn read(&self, reference: &ArtifactRef) -> Result<Vec<u8>, FlektorError> {
        let mut bytes = Vec::new();
        let mut offset = 0;
        while offset < reference.byte_size {
            let count = CHUNK_BYTES.min(reference.byte_size - offset);
            bytes.extend(self.read_range(reference, offset, count).await?);
            offset += count;
        }
        Ok(bytes)
    }

    /// Protects the artifact from removal until `owner` releases it.
    pub async fn pin(
        &self,
        reference: &ArtifactRef,
        owner: &ArtifactOwner,
    ) -> Result<(), FlektorError> {
        self.invoke(
            "pin",
            json!({ "reference": reference, "owner": owner }),
            &[],
        )
        .await
        .map(|_| ())
    }

    /// Releases the pin of `owner`.
    pub async fn release(
        &self,
        reference: &ArtifactRef,
        owner: &ArtifactOwner,
    ) -> Result<(), FlektorError> {
        self.invoke(
            "release",
            json!({ "reference": reference, "owner": owner }),
            &[],
        )
        .await
        .map(|_| ())
    }

    async fn output<T: DeserializeOwned>(
        &self,
        operation: &str,
        input: Value,
        data: &[u8],
    ) -> Result<T, FlektorError> {
        let response = self.invoke(operation, input, data).await?;
        from_str(response["outputJson"].as_str().unwrap_or_default())
            .map_err(|_| FlektorError::MissingResponse("artifact result"))
    }

    async fn invoke(
        &self,
        operation: &str,
        input: Value,
        data: &[u8],
    ) -> Result<Value, FlektorError> {
        let input_json = to_string(&input)
            .map_err(|_| FlektorError::Host("artifact input is invalid".into()))?;
        self.worker
            .call(
                INVOKE_METHOD,
                json!({
                    "operation": operation,
                    "inputJson": input_json,
                    "data": STANDARD.encode(data),
                }),
            )
            .await
    }
}
