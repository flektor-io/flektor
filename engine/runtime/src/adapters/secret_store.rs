use std::collections::BTreeMap;

use crate::contracts::ports::{BlobRef, SecretError, SecretRef, SecretStorePort, SecretString};
use crate::domain::context::NodeContext;
use async_trait::async_trait;
use tokio::sync::Mutex;

struct SecretStoreState {
    references: BTreeMap<String, SecretRef>,
    values: BTreeMap<String, SecretString>,
    revisions: u64,
}

pub struct InMemorySecretStore {
    state: Mutex<SecretStoreState>,
}

impl InMemorySecretStore {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(SecretStoreState {
                references: BTreeMap::new(),
                values: BTreeMap::new(),
                revisions: 0,
            }),
        }
    }

    pub async fn revisions(&self) -> u64 {
        self.state.lock().await.revisions
    }
}

impl Default for InMemorySecretStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SecretStorePort for InMemorySecretStore {
    async fn put(
        &self,
        _context: &NodeContext,
        idempotency_key: &str,
        secret: SecretString,
    ) -> Result<SecretRef, SecretError> {
        if idempotency_key.trim().is_empty() {
            return Err(SecretError::InvalidFormat(
                "secret idempotency key must not be empty".into(),
            ));
        }
        let mut state = self.state.lock().await;
        if let Some(reference) = state.references.get(idempotency_key) {
            return Ok(reference.clone());
        }
        let reference = SecretRef::new(format!(
            "memory:{}",
            BlobRef::content_hash(idempotency_key.as_bytes())
        ));
        state
            .references
            .insert(idempotency_key.into(), reference.clone());
        state.values.insert(reference.reference.clone(), secret);
        state.revisions = state.revisions.saturating_add(1);
        Ok(reference)
    }

    async fn resolve(
        &self,
        _context: &NodeContext,
        secret_ref: &SecretRef,
    ) -> Result<SecretString, SecretError> {
        let state = self.state.lock().await;
        state
            .values
            .get(&secret_ref.reference)
            .map(|secret| SecretString::new(secret.expose()))
            .ok_or_else(|| SecretError::NotFound(secret_ref.reference.clone()))
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::secret_store::InMemorySecretStore;
    use crate::contracts::ports::{PersistenceRedactor, SecretScope, SensitiveValue};
    use crate::contracts::ports::{SecretError, SecretStorePort, SecretString};
    use crate::domain::context::NodeContext;

    use serde_json::json;

    use std::collections::HashMap;

    #[tokio::test]
    async fn put_is_idempotent_and_only_one_revision_is_created() {
        let store = InMemorySecretStore::new();
        let context = NodeContext::new();

        let first = store
            .put(&context, "request-1", SecretString::new("first-value"))
            .await
            .expect("first put");
        let duplicate = store
            .put(&context, "request-1", SecretString::new("second-value"))
            .await
            .expect("duplicate put");
        let resolved = store.resolve(&context, &first).await.expect("resolve");
        let encoded = serde_json::to_value(&resolved).expect("serialize");

        assert_eq!(first, duplicate);
        assert_eq!(resolved.expose(), "first-value");
        assert_eq!(store.revisions().await, 1);
        assert_eq!(encoded, json!("*****"));
    }

    #[tokio::test]
    async fn invalid_idempotency_keys_are_rejected_without_storing_the_value() {
        let store = InMemorySecretStore::new();

        let result = store
            .put(&NodeContext::new(), " ", SecretString::new("secret"))
            .await;

        assert!(matches!(result, Err(SecretError::InvalidFormat(_))));
        assert_eq!(store.revisions().await, 0);
        let scope = SecretScope::new(HashMap::new());
        let redacted = scope.redact_for_persistence(SensitiveValue::Public(json!({
            "status": "rejected"
        })));
        assert_eq!(redacted["status"], "rejected");
    }
}
