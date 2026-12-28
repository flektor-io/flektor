use super::*;

pub struct VolatileBlobStore {
    blobs: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl VolatileBlobStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            blobs: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn len(&self) -> usize {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    pub fn contains_hash(&self, hash: &str) -> bool {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(hash)
    }
}

#[async_trait]
impl BlobStorePort for VolatileBlobStore {
    async fn put_if_absent(
        &self,
        _context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        let hash = BlobRef::content_hash(&blob.bytes);
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(hash.clone())
            .or_insert(blob.bytes.clone());
        Ok(BlobRef {
            hash,
            size: blob.bytes.len() as u64,
            location: "memory://test".into(),
            content_type: blob.content_type,
            schema_version: blob.schema_version,
        })
    }

    async fn get(&self, _context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&reference.hash)
            .cloned()
            .ok_or_else(|| CoreError::Blob {
                reason: "blob not found".into(),
            })
    }

    async fn delete(&self, _context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError> {
        self.blobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&reference.hash);
        Ok(())
    }

    async fn sweep_unreferenced(
        &self,
        _context: &NodeContext,
        live_hashes: &BTreeSet<String>,
        _minimum_age: Duration,
    ) -> Result<usize, CoreError> {
        let mut blobs = self.blobs.lock().unwrap_or_else(PoisonError::into_inner);
        let before = blobs.len();
        blobs.retain(|hash, _| live_hashes.contains(hash));
        Ok(before.saturating_sub(blobs.len()))
    }
}
