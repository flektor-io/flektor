//! Parsed workflow definitions shared across view loads (PERF-18 WP3).
//!
//! Every PostgreSQL view load used to parse `definition_json` into a fresh `WorkflowDocument`,
//! which costs 0.13 ms at 40 nodes and 0.41 ms at 160 nodes per load. The cache keeps recently
//! parsed documents by definition hash. A hit also requires the stored bytes to match the cached
//! bytes exactly, because the definition hash leaves out trigger ids and is not a content digest;
//! equal bytes always decode to the same document, so a hit cannot differ from a fresh decode.

use std::sync::{Arc, Mutex, PoisonError};

use hashlink::LruCache;

use flektor_contracts::domain::context::DefinitionHash;
use flektor_contracts::domain::workflow::WorkflowDocument;

/// Parsed definitions kept per PostgreSQL store; each entry also holds its stored bytes.
pub(crate) const PARSED_DEFINITION_CACHE_CAPACITY: usize = 32;

struct CachedDefinition {
    bytes: Box<[u8]>,
    document: Arc<WorkflowDocument>,
}

pub(crate) struct ParsedDefinitionCache {
    entries: Mutex<LruCache<DefinitionHash, CachedDefinition>>,
}

impl ParsedDefinitionCache {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(LruCache::new(capacity)),
        }
    }

    /// Returns the cached document for `hash` when `bytes` match the bytes it was parsed from, and
    /// otherwise parses `bytes` with `decode` and caches the result. A legacy empty hash bypasses
    /// the cache.
    pub(crate) fn resolve<E>(
        &self,
        hash: &DefinitionHash,
        bytes: &[u8],
        decode: impl FnOnce(&[u8]) -> Result<WorkflowDocument, E>,
    ) -> Result<Arc<WorkflowDocument>, E> {
        if hash.as_ref().is_empty() {
            return decode(bytes).map(Arc::new);
        }
        if let Some(cached) = self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(hash)
            .filter(|cached| *cached.bytes == *bytes)
        {
            return Ok(Arc::clone(&cached.document));
        }
        let document = Arc::new(decode(bytes)?);
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                hash.clone(),
                CachedDefinition {
                    bytes: bytes.into(),
                    document: Arc::clone(&document),
                },
            );
        Ok(document)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::Arc;

    use serde_json::Value;

    use crate::storage_postgres_implementation::definition_cache::ParsedDefinitionCache;
    use flektor_contracts::domain::context::DefinitionHash;
    use flektor_contracts::domain::workflow::WorkflowDocument;

    const FIXTURES: [&str; 3] = [
        include_str!("../../../contracts/1.0.0/fixtures/authoring-parity.json"),
        include_str!("../../../contracts/1.0.0/fixtures/connector-pilot.json"),
        include_str!("../../../contracts/1.0.0/fixtures/authoring-structural.json"),
    ];

    fn stored_bytes(fixture: &str) -> Option<Vec<u8>> {
        let mut value: Value = serde_json::from_str(fixture).expect("fixture JSON");
        let object = value.as_object_mut()?;
        let api_version = object.remove("apiVersion")?;
        object.insert("api_version".into(), api_version);
        let document: WorkflowDocument = serde_json::from_value(value).ok()?;
        Some(serde_json::to_vec(&document).expect("stored definition"))
    }

    fn decode(bytes: &[u8]) -> Result<WorkflowDocument, serde_json::Error> {
        serde_json::from_value(serde_json::from_slice(bytes)?)
    }

    fn hash(value: &str) -> DefinitionHash {
        DefinitionHash::new(value).expect("definition hash")
    }

    #[test]
    fn cached_documents_match_a_fresh_decode_for_every_fixture_workflow() {
        // Arrange
        let cache = ParsedDefinitionCache::new(8);
        let stored: Vec<Vec<u8>> = FIXTURES.iter().filter_map(|f| stored_bytes(f)).collect();
        assert!(
            stored.len() >= 2,
            "at least two fixtures are workflow documents"
        );

        for (index, bytes) in stored.iter().enumerate() {
            let key = hash(&format!("fixture-{index}"));
            let first = cache.resolve(&key, bytes, decode).expect("first decode");

            // Act
            let cached = cache.resolve(&key, bytes, decode).expect("cached decode");

            // Assert
            let fresh = decode(bytes).expect("fresh decode");
            assert!(Arc::ptr_eq(&first, &cached), "fixture {index}");
            assert_eq!(
                serde_json::to_vec(&*cached).expect("cached bytes"),
                serde_json::to_vec(&fresh).expect("fresh bytes"),
                "fixture {index}"
            );
        }
    }

    #[test]
    fn differing_bytes_under_one_hash_are_decoded_again() {
        // Arrange
        let cache = ParsedDefinitionCache::new(8);
        let stored: Vec<Vec<u8>> = FIXTURES.iter().filter_map(|f| stored_bytes(f)).collect();
        let key = hash("shared-hash");
        let first = cache.resolve(&key, &stored[0], decode).expect("first");
        let decodes = Cell::new(0);

        // Act
        let second = cache
            .resolve(&key, &stored[1], |bytes| {
                decodes.set(decodes.get() + 1);
                decode(bytes)
            })
            .expect("second");

        // Assert
        assert_eq!(decodes.get(), 1);
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(
            serde_json::to_vec(&*second).expect("second bytes"),
            serde_json::to_vec(&decode(&stored[1]).expect("fresh")).expect("fresh bytes")
        );
    }

    #[test]
    fn legacy_empty_hash_bypasses_the_cache() {
        // Arrange
        let cache = ParsedDefinitionCache::new(8);
        let stored: Vec<Vec<u8>> = FIXTURES.iter().filter_map(|f| stored_bytes(f)).collect();
        let legacy = DefinitionHash::legacy_empty();

        // Act
        let first = cache.resolve(&legacy, &stored[0], decode).expect("first");
        let second = cache.resolve(&legacy, &stored[0], decode).expect("second");

        // Assert
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn capacity_bounds_the_number_of_cached_definitions() {
        // Arrange
        let cache = ParsedDefinitionCache::new(2);
        let stored: Vec<Vec<u8>> = FIXTURES.iter().filter_map(|f| stored_bytes(f)).collect();

        // Act
        for index in 0..5 {
            cache
                .resolve(&hash(&format!("hash-{index}")), &stored[0], decode)
                .expect("decode");
        }

        // Assert
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn decode_errors_are_returned_and_not_cached() {
        // Arrange
        let cache = ParsedDefinitionCache::new(2);
        let key = hash("broken");

        // Act
        let result = cache.resolve(&key, b"{not json", decode);

        // Assert
        assert!(result.is_err());
        assert_eq!(cache.len(), 0);
    }
}
