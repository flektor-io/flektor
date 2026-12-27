//! Explicit process-local audit adapter for tests and development.

use crate::contracts::ports::{
    AuditAppendContext, AuditCursorSigner, AuditDurability, AuditError, AuditEvent,
    AuditEventInput, AuditEventPage, AuditQuery, AuditQueryFilter, AuditReceipt, AuditStorePort,
};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use std::collections::BTreeMap;
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Default)]
struct MemoryAuditState {
    events: BTreeMap<(String, u64), AuditEvent>,
    idempotency: BTreeMap<(String, String, String), ([u8; 32], AuditReceipt)>,
    last_sequence: BTreeMap<String, u64>,
}

/// Volatile append-only audit adapter. Its contents disappear when the process exits.
///
/// Construct this adapter explicitly in tests or development. Production composition should use
/// a durable adapter and a stable Host cursor key.
pub struct InMemoryAuditStore {
    state: Mutex<MemoryAuditState>,
    cursor_signer: AuditCursorSigner,
}

impl InMemoryAuditStore {
    pub fn new(cursor_key: impl AsRef<[u8]>) -> Result<Self, AuditError> {
        Ok(Self {
            state: Mutex::new(MemoryAuditState::default()),
            cursor_signer: AuditCursorSigner::new(cursor_key)?,
        })
    }
}

#[async_trait]
impl AuditStorePort for InMemoryAuditStore {
    fn durability(&self) -> AuditDurability {
        AuditDurability::Volatile
    }

    async fn append(
        &self,
        context: AuditAppendContext,
        mut input: AuditEventInput,
    ) -> Result<AuditReceipt, AuditError> {
        input.normalize()?;
        let digest =
            input.content_digest(&context.tenant_id, &context.producer_id, &context.actor)?;
        let idempotency_key = (
            context.tenant_id.clone(),
            context.producer_id.clone(),
            input.event_key.clone(),
        );
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuditError::StorageUnavailable)?;
        if let Some((stored_digest, receipt)) = state.idempotency.get(&idempotency_key) {
            return if stored_digest == &digest {
                Ok(receipt.clone())
            } else {
                Err(AuditError::EventConflict)
            };
        }
        let sequence = state
            .last_sequence
            .get(&context.tenant_id)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(AuditError::StorageUnavailable)?;
        let receipt = AuditReceipt {
            event_id: format!("audit_{}", Uuid::new_v4().simple()),
            sequence,
        };
        let event = AuditEvent {
            tenant_id: context.tenant_id.clone(),
            producer_id: context.producer_id,
            actor: context.actor,
            received_at: Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true),
            event_id: receipt.event_id.clone(),
            sequence,
            input,
        };
        state
            .events
            .insert((context.tenant_id.clone(), sequence), event);
        state.last_sequence.insert(context.tenant_id, sequence);
        state
            .idempotency
            .insert(idempotency_key, (digest, receipt.clone()));
        Ok(receipt)
    }

    async fn query(
        &self,
        tenant_id: &str,
        mut query: AuditQuery,
    ) -> Result<AuditEventPage, AuditError> {
        if tenant_id.trim().is_empty() || tenant_id.len() > 256 {
            return Err(AuditError::QueryInvalid(
                "tenantId must contain 1 to 256 UTF-8 bytes",
            ));
        }
        let page_size = query.normalize().map_err(AuditError::as_query_error)?;
        let filter_digest = query
            .filter
            .canonical_digest()
            .map_err(AuditError::as_query_error)?;
        let state = self
            .state
            .lock()
            .map_err(|_| AuditError::StorageUnavailable)?;
        let (last_sequence, high_water_sequence) = match query.cursor.as_deref() {
            Some(cursor) => {
                self.cursor_signer
                    .verify(cursor, tenant_id, filter_digest, page_size)?
            }
            None => (
                0,
                state
                    .last_sequence
                    .get(tenant_id)
                    .copied()
                    .unwrap_or_default(),
            ),
        };
        let mut events = state
            .events
            .range((tenant_id.to_owned(), 0)..=(tenant_id.to_owned(), u64::MAX))
            .filter(|((_, sequence), event)| {
                *sequence > last_sequence
                    && *sequence <= high_water_sequence
                    && event_matches(event, &query.filter)
            })
            .map(|(_, event)| event.clone())
            .take(usize::from(page_size) + 1)
            .collect::<Vec<_>>();
        let has_more = events.len() > usize::from(page_size);
        if has_more {
            events.pop();
        }
        let next_cursor = if has_more {
            let last = events.last().ok_or(AuditError::StorageUnavailable)?;
            Some(self.cursor_signer.sign(
                tenant_id,
                filter_digest,
                page_size,
                last.sequence,
                high_water_sequence,
            )?)
        } else {
            None
        };
        Ok(AuditEventPage {
            events,
            next_cursor,
        })
    }
}

fn event_matches(event: &AuditEvent, filter: &AuditQueryFilter) -> bool {
    filter.resource.as_ref().is_none_or(|resource| {
        event.input.resource.r#type == resource.r#type && event.input.resource.id == resource.id
    }) && filter
        .execution_ref
        .as_ref()
        .is_none_or(|execution_ref| event.input.execution_ref.as_ref() == Some(execution_ref))
        && (filter.event_types.is_empty()
            || filter
                .event_types
                .binary_search_by(|event_type| {
                    event_type.as_bytes().cmp(event.input.event_type.as_bytes())
                })
                .is_ok())
        && filter
            .occurred_at_from
            .as_ref()
            .is_none_or(|from| event.input.occurred_at.as_str() >= from.as_str())
        && filter
            .occurred_at_until
            .as_ref()
            .is_none_or(|until| event.input.occurred_at.as_str() < until.as_str())
}

#[cfg(test)]
mod tests {
    use super::InMemoryAuditStore;
    #[cfg(feature = "testing")]
    use crate::adapters::conformance::audit;
    use crate::contracts::ports::{
        AuditActor, AuditAppendContext, AuditDurability, AuditError, AuditEventInput, AuditQuery,
        AuditResource, AuditStorePort,
    };
    use serde_json::json;

    fn context() -> AuditAppendContext {
        AuditAppendContext {
            tenant_id: "org/project/prod".into(),
            producer_id: "checkout".into(),
            actor: AuditActor {
                r#type: "service".into(),
                id: "checkout-worker".into(),
            },
        }
    }

    fn event(event_key: &str) -> AuditEventInput {
        AuditEventInput {
            event_key: event_key.into(),
            event_type: "payment.authorization.requested".into(),
            occurred_at: "2026-09-27T14:20:03Z".into(),
            execution_ref: None,
            node_id: None,
            resource: AuditResource {
                r#type: "payment".into(),
                id: "pay-1".into(),
            },
            action: "authorize".into(),
            result: "requested".into(),
            attributes: json!({"amount_minor": 1299}),
        }
    }

    fn store() -> InMemoryAuditStore {
        InMemoryAuditStore::new(b"volatile audit test key of at least 32 bytes")
            .expect("create in-memory audit store")
    }

    #[tokio::test]
    async fn memory_store_is_explicitly_volatile_and_deduplicates_by_content() {
        // Arrange
        let store = store();
        assert_eq!(store.durability(), AuditDurability::Volatile);

        // Act
        let first = store
            .append(context(), event("pay-1:requested"))
            .await
            .expect("first append");
        let duplicate = store
            .append(context(), event("pay-1:requested"))
            .await
            .expect("duplicate append");
        let conflict = store
            .append(
                context(),
                AuditEventInput {
                    result: "declined".into(),
                    ..event("pay-1:requested")
                },
            )
            .await;

        // Assert
        assert_eq!(duplicate, first);
        assert_eq!(conflict, Err(AuditError::EventConflict));
    }

    #[tokio::test]
    async fn memory_query_is_tenant_scoped_and_rejects_a_tampered_cursor() {
        // Arrange
        let store = store();
        store
            .append(context(), event("pay-1:requested"))
            .await
            .expect("append first event");
        store
            .append(context(), event("pay-1:result"))
            .await
            .expect("append second event");

        // Act
        let first_page = store
            .query(
                "org/project/prod",
                AuditQuery {
                    page_size: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect("first page");
        let cursor = first_page.next_cursor.clone().expect("next page cursor");
        let wrong_tenant = store
            .query("other/project/prod", AuditQuery::default())
            .await;
        let tampered = store
            .query(
                "org/project/prod",
                AuditQuery {
                    cursor: Some(format!("{}x", cursor)),
                    page_size: Some(1),
                    ..Default::default()
                },
            )
            .await;
        let second_page = store
            .query(
                "org/project/prod",
                AuditQuery {
                    cursor: Some(cursor),
                    page_size: Some(1),
                    ..Default::default()
                },
            )
            .await;

        // Assert
        assert!(wrong_tenant.expect("isolated tenant").events.is_empty());
        assert_eq!(tampered, Err(AuditError::CursorInvalid));
        assert_eq!(second_page.expect("second page").events.len(), 1);
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn memory_audit_store_passes_shared_adapter_conformance() {
        // Arrange
        let store = store();

        // Act
        audit::assert_audit_store_conformance(&store, context(), "memory-audit-conformance").await;

        // Assert
        assert_eq!(store.durability(), AuditDurability::Volatile);
    }
}
