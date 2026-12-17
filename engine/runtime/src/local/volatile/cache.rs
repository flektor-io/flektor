use crate::contracts::ports::CacheProvider;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use chrono::Duration as ChronoDuration;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

pub struct VolatileCache {
    values: Mutex<HashMap<String, CacheEntry>>,
}

struct CacheEntry {
    value: Vec<u8>,
    expires_at: Instant,
}

impl VolatileCache {
    pub fn new(_config: Option<()>) -> Arc<Self> {
        Arc::new(Self {
            values: Mutex::new(HashMap::new()),
        })
    }
}

#[async_trait]
impl CacheProvider for VolatileCache {
    async fn get(&self, _context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError> {
        let mut values = self.values.lock().unwrap_or_else(PoisonError::into_inner);
        if values
            .get(key)
            .is_some_and(|entry| entry.expires_at <= Instant::now())
        {
            values.remove(key);
        }
        Ok(values.get(key).map(|entry| entry.value.clone()))
    }

    async fn set(
        &self,
        _context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        ttl: ChronoDuration,
    ) -> Result<(), CoreError> {
        let mut values = self.values.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(expires_at) = ttl
            .to_std()
            .ok()
            .and_then(|ttl| Instant::now().checked_add(ttl))
        else {
            values.remove(key);
            return Ok(());
        };
        values.insert(key.into(), CacheEntry { value, expires_at });
        Ok(())
    }

    async fn delete(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        Ok(self
            .values
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key)
            .is_some())
    }

    async fn exists(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        let mut values = self.values.lock().unwrap_or_else(PoisonError::into_inner);
        if values
            .get(key)
            .is_some_and(|entry| entry.expires_at <= Instant::now())
        {
            values.remove(key);
        }
        Ok(values.contains_key(key))
    }
}

#[cfg(test)]
mod tests {
    use super::VolatileCache;
    use crate::contracts::ports::CacheProvider;
    use crate::domain::context::NodeContext;
    use chrono::Duration as ChronoDuration;

    #[tokio::test]
    async fn volatile_cache_expires_values_at_zero_ttl() {
        let cache = VolatileCache::new(None);
        let context = NodeContext::new();
        cache
            .set(&context, "short-lived", vec![1], ChronoDuration::zero())
            .await
            .expect("set cache value");
        assert_eq!(cache.get(&context, "short-lived").await.expect("get"), None);
        assert!(!cache.exists(&context, "short-lived").await.expect("exists"));
    }
}
