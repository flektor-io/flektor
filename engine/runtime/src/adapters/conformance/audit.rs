//! Reusable scenarios for adapters implementing the append-only audit port.

use crate::contracts::ports::AuditAppendContext;
use crate::contracts::ports::{
    AuditError, AuditEventInput, AuditExecutionRef, AuditQuery, AuditQueryFilter, AuditResource,
    AuditStorePort,
};
use serde_json::json;

/// Checks the portable append, idempotency, tenant isolation, filtering, and cursor guarantees.
///
/// Run against a fresh tenant and producer scope. `case_id` must be unique within that scope so
/// the scenarios can be repeated without changing adapter state or deleting audit data.
pub async fn assert_audit_store_conformance(
    store: &dyn AuditStorePort,
    context: AuditAppendContext,
    case_id: &str,
) {
    assert!(!case_id.trim().is_empty(), "case_id must be non-empty");

    // Arrange
    let resource = AuditResource {
        r#type: "conformance".into(),
        id: case_id.into(),
    };
    let execution_ref = AuditExecutionRef {
        execution_id: format!("{case_id}-execution"),
        run_id: format!("{case_id}-run"),
    };
    let created = event(
        case_id,
        "created",
        "conformance.created",
        "2026-09-27T14:20:03Z",
        resource.clone(),
        Some(execution_ref.clone()),
    );
    let updated = event(
        case_id,
        "updated",
        "conformance.updated",
        "2026-09-27T14:20:04Z",
        resource.clone(),
        Some(execution_ref.clone()),
    );
    let ignored_type = event(
        case_id,
        "ignored-type",
        "conformance.ignored",
        "2026-09-27T14:20:05Z",
        resource.clone(),
        Some(execution_ref.clone()),
    );
    let ignored_resource = event(
        case_id,
        "ignored-resource",
        "conformance.created",
        "2026-09-27T14:20:03Z",
        AuditResource {
            r#type: "conformance".into(),
            id: format!("{case_id}-other"),
        },
        Some(execution_ref.clone()),
    );
    let filter = AuditQueryFilter {
        resource: Some(resource),
        execution_ref: Some(execution_ref),
        event_types: vec!["conformance.updated".into(), "conformance.created".into()],
        occurred_at_from: Some("2026-09-27T14:20:03Z".into()),
        occurred_at_until: Some("2026-09-27T14:20:06Z".into()),
    };

    // Act
    let first_receipt = store
        .append(context.clone(), created.clone())
        .await
        .expect("audit adapter must append an event");
    let duplicate_receipt = store
        .append(context.clone(), created.clone())
        .await
        .expect("repeating identical audit input must return its receipt");
    let conflicting_event = store
        .append(
            context.clone(),
            AuditEventInput {
                result: "conflict".into(),
                ..created.clone()
            },
        )
        .await;
    let second_receipt = store
        .append(context.clone(), updated)
        .await
        .expect("audit adapter must append a distinct event");
    store
        .append(context.clone(), ignored_type)
        .await
        .expect("audit adapter must append an event outside the type filter");
    store
        .append(context.clone(), ignored_resource)
        .await
        .expect("audit adapter must append an event outside the resource filter");
    let first_page = store
        .query(
            &context.tenant_id,
            AuditQuery {
                filter: filter.clone(),
                page_size: Some(1),
                cursor: None,
            },
        )
        .await
        .expect("audit adapter must apply all query filters");
    let cursor = first_page
        .next_cursor
        .clone()
        .expect("two matching events require a next-page cursor");
    let late_event = event(
        case_id,
        "late",
        "conformance.created",
        "2026-09-27T14:20:04Z",
        AuditResource {
            r#type: "conformance".into(),
            id: case_id.into(),
        },
        Some(AuditExecutionRef {
            execution_id: format!("{case_id}-execution"),
            run_id: format!("{case_id}-run"),
        }),
    );
    store
        .append(context.clone(), late_event)
        .await
        .expect("audit adapter must accept events after a page snapshot");
    let second_page = store
        .query(
            &context.tenant_id,
            AuditQuery {
                filter: filter.clone(),
                page_size: Some(1),
                cursor: Some(cursor.clone()),
            },
        )
        .await;
    let wrong_page_size = store
        .query(
            &context.tenant_id,
            AuditQuery {
                filter: filter.clone(),
                page_size: Some(2),
                cursor: Some(cursor.clone()),
            },
        )
        .await;
    let wrong_filter = store
        .query(
            &context.tenant_id,
            AuditQuery {
                filter: AuditQueryFilter {
                    event_types: vec!["conformance.created".into()],
                    ..filter.clone()
                },
                page_size: Some(1),
                cursor: Some(cursor.clone()),
            },
        )
        .await;
    let wrong_tenant = store
        .query(
            &format!("{}-other", context.tenant_id),
            AuditQuery {
                filter: filter.clone(),
                page_size: Some(1),
                cursor: Some(cursor.clone()),
            },
        )
        .await;
    let tampered_cursor = store
        .query(
            &context.tenant_id,
            AuditQuery {
                filter: filter.clone(),
                page_size: Some(1),
                cursor: Some(format!("{cursor}x")),
            },
        )
        .await;
    let other_tenant_events = store
        .query(
            &format!("{}-other", context.tenant_id),
            AuditQuery {
                filter: AuditQueryFilter {
                    resource: filter.resource.clone(),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("a tenant without matching events must return an empty page");

    // Assert
    assert_eq!(duplicate_receipt, first_receipt);
    assert_eq!(conflicting_event, Err(AuditError::EventConflict));
    assert_eq!(first_page.events.len(), 1);
    assert_eq!(first_page.events[0].input.event_type, "conformance.created");
    let second_page = second_page.expect("cursor must continue the original page snapshot");
    assert_eq!(second_page.events.len(), 1);
    assert_eq!(
        second_page.events[0].input.event_type,
        "conformance.updated"
    );
    assert!(second_page.next_cursor.is_none());
    assert!(first_receipt.sequence < second_receipt.sequence);
    assert_eq!(wrong_page_size, Err(AuditError::CursorInvalid));
    assert_eq!(wrong_filter, Err(AuditError::CursorInvalid));
    assert_eq!(wrong_tenant, Err(AuditError::CursorInvalid));
    assert_eq!(tampered_cursor, Err(AuditError::CursorInvalid));
    assert!(other_tenant_events.events.is_empty());
}

fn event(
    case_id: &str,
    suffix: &str,
    event_type: &str,
    occurred_at: &str,
    resource: AuditResource,
    execution_ref: Option<AuditExecutionRef>,
) -> AuditEventInput {
    AuditEventInput {
        event_key: format!("{case_id}:{suffix}"),
        event_type: event_type.into(),
        occurred_at: occurred_at.into(),
        execution_ref,
        node_id: Some("audit-conformance".into()),
        resource,
        action: suffix.into(),
        result: "recorded".into(),
        attributes: json!({ "caseId": case_id, "stage": suffix }),
    }
}
