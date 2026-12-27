use async_trait::async_trait;
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::sync::Arc;

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::ports::artifact::{
    ArtifactAvailability, ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactRef,
    ArtifactResolution, ArtifactScope, ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata,
};

/// Stores, resolves, and retains workflow artifacts.
///
/// Implementations must make completed writes visible as a whole and preserve
/// the relationship between the stored bytes, declared size, and content
/// digest. Read and pin operations are scoped by the [`ArtifactScope`].
///
/// # Invariants
///
/// - A completed artifact's byte count matches its [`ArtifactRef::byte_size`].
/// - [`ArtifactStorePort::content_digest`] hashes the exact streamed bytes in
///   stream order using SHA-256.
/// - An owner pin protects an artifact until the matching release succeeds.
/// - Failed or cancelled write sessions are not returned as completed refs.
///
/// # Errors
///
/// Methods return [`CoreError`] for malformed references, size or digest
/// mismatches, invalid write sessions, storage failures, and unavailable
/// content.
///
/// # Panics
///
/// Implementations must not panic for malformed metadata or truncated streams.
///
/// # Examples
///
/// ```no_run
/// # async fn verify(
/// #     store: &dyn flektor_contracts::ports::ArtifactStorePort,
/// #     context: &flektor_contracts::domain::context::NodeContext,
/// #     reference: &flektor_contracts::ports::ArtifactRef,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// let digest = store.content_digest(context, reference).await?;
/// store.verify_content_digest(context, reference, &digest).await?;
/// # Ok(())
/// # }
/// ```
#[async_trait]
pub trait ArtifactStorePort: Send + Sync {
    /// Whether this store can enforce a caller-supplied upper bound on every streamed chunk.
    /// Stream-window adapters must fail preflight when this is false.
    fn supports_bounded_stream_reads(&self) -> bool {
        false
    }

    /// Whether this store supports bounded offset reads without replaying the full object.
    fn supports_bounded_stream_ranges(&self) -> bool {
        false
    }

    async fn begin_write(
        &self,
        context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError>;

    async fn write_part(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError>;

    async fn finish_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError>;

    async fn cancel_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError>;

    async fn open_read(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError>;

    /// Opens an artifact stream whose yielded chunks never exceed `max_chunk_bytes`.
    /// Implementations that cannot provide this guarantee must return an error.
    async fn open_read_bounded(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _max_chunk_bytes: usize,
    ) -> Result<ArtifactStream, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "bounded ArtifactStorePort reads".into(),
        })
    }

    /// Opens a bounded, replayable byte range from an artifact. Stream adapters use this to
    /// construct durable windows without seeking by rereading the entire object.
    async fn open_read_range(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _offset: u64,
        _byte_count: u64,
        _max_chunk_bytes: usize,
    ) -> Result<ArtifactStream, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "bounded ArtifactStorePort range reads".into(),
        })
    }

    async fn content_digest(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<String, CoreError> {
        reference.validate()?;
        let mut stream = self.open_read(context, reference).await?;
        let mut hasher = Sha256::new();
        let mut byte_size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            byte_size =
                byte_size
                    .checked_add(chunk.len() as u64)
                    .ok_or_else(|| CoreError::Message {
                        message: "artifact content size overflow".into(),
                    })?;
            hasher.update(&chunk);
        }
        if byte_size != reference.byte_size {
            return Err(CoreError::Message {
                message: format!(
                    "artifact content size mismatch: expected {}, got {}",
                    reference.byte_size, byte_size
                ),
            });
        }
        Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
    }

    async fn verify_content_digest(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        expected: &str,
    ) -> Result<(), CoreError> {
        ArtifactScope::validate_digest(expected, "artifact content digest")?;
        let actual = self.content_digest(context, reference).await?;
        if actual != expected {
            return Err(CoreError::Message {
                message: format!(
                    "artifact content digest mismatch: expected {expected}, got {actual}"
                ),
            });
        }
        Ok(())
    }

    async fn describe(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError>;

    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactResolution, CoreError> {
        Ok(ArtifactResolution {
            reference: self.describe(context, reference).await?,
            availability: ArtifactAvailability::Available,
        })
    }

    async fn pin(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError>;

    async fn release(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError>;

    async fn promote_pin(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        write_owner: ArtifactOwner,
        execution_owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        self.pin(context, reference, execution_owner).await?;
        self.release(context, reference, write_owner).await
    }

    async fn collect_garbage(&self, context: &NodeContext, now: &str) -> Result<usize, CoreError>;
}

/// Shared, dynamically dispatched artifact storage port.
pub type SharedArtifactStore = Arc<dyn ArtifactStorePort>;
