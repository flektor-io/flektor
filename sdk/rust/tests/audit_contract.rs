#![cfg(feature = "testing")]

use async_trait::async_trait;
use flektor_sdk::audit::{
    AuditActor, AuditAppendContext, AuditDurability, AuditError, AuditEventInput, AuditEventPage,
    AuditQuery, AuditReceipt, AuditStorePort, InMemoryAuditStore,
};
use flektor_sdk::testing::conformance::assert_audit_store_conformance;

struct ConsumerAuditAdapter(InMemoryAuditStore);

#[async_trait]
impl AuditStorePort for ConsumerAuditAdapter {
    fn durability(&self) -> AuditDurability {
        self.0.durability()
    }

    async fn append(
        &self,
        context: AuditAppendContext,
        input: AuditEventInput,
    ) -> Result<AuditReceipt, AuditError> {
        self.0.append(context, input).await
    }

    async fn query(
        &self,
        tenant_id: &str,
        query: AuditQuery,
    ) -> Result<AuditEventPage, AuditError> {
        self.0.query(tenant_id, query).await
    }
}

#[tokio::test]
async fn published_audit_port_and_conformance_kit_are_usable_from_an_sdk_consumer() {
    // Arrange
    let store = ConsumerAuditAdapter(
        InMemoryAuditStore::new(b"consumer audit test key with at least 32 bytes")
            .expect("create explicitly volatile test store"),
    );
    let context = AuditAppendContext {
        tenant_id: "consumer/project/test".into(),
        producer_id: "consumer-test".into(),
        actor: AuditActor {
            r#type: "service".into(),
            id: "consumer-test".into(),
        },
    };

    // Act
    assert_audit_store_conformance(&store, context, "consumer-api-conformance").await;

    // Assert
    assert_eq!(store.durability(), AuditDurability::Volatile);
}
