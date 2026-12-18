use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use flektor_plugin_sdk::{
    ArtifactReadStream, INLINE_MAX_BYTES, PayloadRef, StreamingArtifactStore, UploadSession,
};
use futures::TryStreamExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;

const ARTIFACT_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PayloadError {
    Invalid,
    TooLarge,
    Integrity,
    Unavailable,
}

pub(super) async fn read_payload(
    payload: &PayloadRef,
    max_bytes: usize,
    store: Option<&Arc<dyn StreamingArtifactStore>>,
) -> Result<Vec<u8>, PayloadError> {
    match payload {
        PayloadRef::Inline { value } => {
            let bytes = serde_json::to_vec(value).map_err(|_| PayloadError::Invalid)?;
            if bytes.len() > max_bytes {
                return Err(PayloadError::TooLarge);
            }
            Ok(bytes)
        }
        PayloadRef::Artifact {
            reference,
            digest,
            size_bytes,
            ..
        } => {
            if *size_bytes > max_bytes as u64 {
                return Err(PayloadError::TooLarge);
            }
            let store = store.ok_or(PayloadError::Unavailable)?;
            let mut stream: ArtifactReadStream = store
                .open_read(reference)
                .await
                .map_err(|_| PayloadError::Unavailable)?;
            let mut bytes = Vec::with_capacity(*size_bytes as usize);
            let mut hash = Sha256::new();
            while let Some(chunk) = stream
                .try_next()
                .await
                .map_err(|_| PayloadError::Unavailable)?
            {
                let next_size = bytes.len().saturating_add(chunk.len());
                if next_size > max_bytes || next_size as u64 > *size_bytes {
                    return Err(PayloadError::TooLarge);
                }
                hash.update(&chunk);
                bytes.extend_from_slice(&chunk);
            }
            if bytes.len() as u64 != *size_bytes
                || format!("sha256:{}", hex::encode(hash.finalize())) != *digest
            {
                return Err(PayloadError::Integrity);
            }
            Ok(bytes)
        }
    }
}

pub(super) async fn payload_ref_from_bytes(
    bytes: &[u8],
    media_type: Option<&str>,
    max_bytes: usize,
    store: Option<&Arc<dyn StreamingArtifactStore>>,
) -> Result<PayloadRef, PayloadError> {
    if bytes.len() > max_bytes {
        return Err(PayloadError::TooLarge);
    }
    if bytes.len() <= INLINE_MAX_BYTES {
        if let Ok(value) = serde_json::from_slice::<Value>(bytes) {
            return PayloadRef::inline(value).map_err(|_| PayloadError::Invalid);
        }
        let encoded = serde_json::json!({"encoding":"base64", "data": BASE64.encode(bytes)});
        if serde_json::to_vec(&encoded).is_ok_and(|encoded| encoded.len() <= INLINE_MAX_BYTES) {
            return PayloadRef::inline(encoded).map_err(|_| PayloadError::Invalid);
        }
    }
    let store = store.ok_or(PayloadError::Unavailable)?;
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
    let session = store
        .begin_upload(media_type.map(str::to_owned), Some(bytes.len() as u64))
        .await
        .map_err(|_| PayloadError::Unavailable)?;
    let mut upload = UploadGuard::new(Arc::clone(store), session);
    for chunk in bytes.chunks(ARTIFACT_CHUNK_BYTES) {
        if store.write_part(upload.session(), chunk).await.is_err() {
            upload.abort().await;
            return Err(PayloadError::Unavailable);
        }
    }
    let reference = match store.finish_upload(upload.session(), Some(&digest)).await {
        Ok(reference) => {
            upload.disarm();
            reference
        }
        Err(_) => {
            upload.abort().await;
            return Err(PayloadError::Unavailable);
        }
    };
    match &reference {
        PayloadRef::Artifact {
            digest: stored_digest,
            size_bytes,
            media_type: stored_media_type,
            ..
        } if stored_digest == &digest
            && *size_bytes == bytes.len() as u64
            && stored_media_type.as_deref() == media_type =>
        {
            Ok(reference)
        }
        _ => Err(PayloadError::Integrity),
    }
}

struct UploadGuard {
    store: Arc<dyn StreamingArtifactStore>,
    session: UploadSession,
    armed: bool,
}

impl UploadGuard {
    fn new(store: Arc<dyn StreamingArtifactStore>, session: UploadSession) -> Self {
        Self {
            store,
            session,
            armed: true,
        }
    }

    fn session(&self) -> &UploadSession {
        &self.session
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn abort(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = self.store.abort_upload(&self.session).await;
        }
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        let store = Arc::clone(&self.store);
        let session = self.session.clone();
        runtime.spawn(async move {
            let _ = store.abort_upload(&session).await;
        });
    }
}
