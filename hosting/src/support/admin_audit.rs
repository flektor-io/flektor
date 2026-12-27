use std::sync::Arc;

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use serde_json::{Value, json};

use flektor_contracts::domain::context::PrincipalKind;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::{AdminScope, AdminState};
use flektor_contracts::ports::{
    AdminAuditEvent, AdminAuditKind, AdminAuditPolicy, AdminAuditPort, AuditActor,
    AuditAppendContext, AuditAttributesSchema, AuditEventInput, AuditResource, AuditStorePort,
};

pub const HOST_ADMIN_AUDIT_PRODUCER: &str = "flektor.host-admin";
pub const HOST_ADMIN_AUDIT_SCHEMA: &str = "flektor.admin.audit.v1";

pub struct HostAdminAuditStore {
    store: Arc<dyn AuditStorePort>,
    host_tenant_id: String,
    attributes_schema: AuditAttributesSchema,
}

impl HostAdminAuditStore {
    pub fn new(
        store: Arc<dyn AuditStorePort>,
        host_tenant_id: impl Into<String>,
    ) -> Result<Self, CoreError> {
        let host_tenant_id = host_tenant_id.into();
        let attributes_schema =
            AuditAttributesSchema::new(Self::schema_document()).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "admin audit schema is invalid".into(),
                }
            })?;
        let host_tenant_id =
            AdminScope::tenant(host_tenant_id).map_err(|_| CoreError::InvalidCommand {
                reason: "admin audit tenant is invalid".into(),
            })?;
        let AdminScope::Tenant { tenant_id } = host_tenant_id else {
            return Err(CoreError::InvalidCommand {
                reason: "admin audit tenant is invalid".into(),
            });
        };
        Ok(Self {
            store,
            host_tenant_id: tenant_id,
            attributes_schema,
        })
    }

    fn schema_document() -> Value {
        json!({
            "type": "object",
            "properties": {
                "schema": {"type": "string"},
                "kind": {"type": "string"},
                "scope": {"type": "string"},
                "scopeKind": {"type": "string"},
                "selector": {"type": "string"},
                "permission": {"type": "string"},
                "commandId": {"type": "string"},
                "expectedRevision": {"type": "integer"},
                "appliedRevision": {"type": "integer"},
                "state": {"type": "string"}
            },
            "required": [
                "schema", "kind", "scope", "scopeKind", "selector", "permission", "commandId", "state"
            ],
            "additionalProperties": false
        })
    }

    fn audit_record(
        &self,
        event: &AdminAuditEvent,
    ) -> Result<(AuditAppendContext, AuditEventInput), CoreError> {
        event.validate().map_err(|_| CoreError::InvalidCommand {
            reason: "admin audit event is invalid".into(),
        })?;
        let tenant_id = match &event.scope {
            AdminScope::Host => self.host_tenant_id.clone(),
            AdminScope::Tenant { tenant_id } => tenant_id.clone(),
            AdminScope::Workflow { scope, .. } => scope.organization_id.clone(),
        };
        let actor = AuditActor {
            r#type: match event.actor.kind {
                PrincipalKind::System => "system",
                PrincipalKind::User => "user",
                PrincipalKind::Service => "service",
                PrincipalKind::Delegated => "delegated",
            }
            .into(),
            id: event.actor.subject.clone(),
        };
        let kind = match event.kind {
            AdminAuditKind::Requested => "requested",
            AdminAuditKind::Result => "result",
            AdminAuditKind::Denied => "denied",
        };
        let scope_kind = match &event.scope {
            AdminScope::Host => "global",
            AdminScope::Tenant { .. } | AdminScope::Workflow { .. } => "tenant",
        };
        let state = match event.state {
            AdminState::Requested => "requested",
            AdminState::Validated => "validated",
            AdminState::Accepted => "accepted",
            AdminState::Applying => "applying",
            AdminState::Applied => "applied",
            AdminState::PendingRestart => "pending_restart",
            AdminState::Rejected => "rejected",
            AdminState::Failed => "failed",
            AdminState::RolledBack => "rolled_back",
        };
        let mut attributes = json!({
            "schema": HOST_ADMIN_AUDIT_SCHEMA,
            "kind": kind,
            "scope": event.scope.canonical_key(),
            "scopeKind": scope_kind,
            "selector": event.selector.canonical_key(),
            "permission": event.permission.as_str(),
            "commandId": event.command_id.as_str(),
            "expectedRevision": event.expected_revision,
            "appliedRevision": event.applied_revision,
            "state": state,
        });
        let Some(attributes) = attributes.as_object_mut() else {
            return Err(CoreError::AdminAuditUnavailable);
        };
        for (key, revision) in [
            ("expectedRevision", event.expected_revision),
            ("appliedRevision", event.applied_revision),
        ] {
            match revision {
                Some(revision) => {
                    attributes.insert(key.into(), Value::from(revision));
                }
                None => {
                    attributes.remove(key);
                }
            }
        }
        let attributes = Value::Object(attributes.clone());
        self.attributes_schema
            .validate(&attributes)
            .map_err(|_| CoreError::InvalidCommand {
                reason: "admin audit event is invalid".into(),
            })?;
        let input = AuditEventInput {
            event_key: format!("{}:{kind}", event.command_id.as_str()),
            event_type: HOST_ADMIN_AUDIT_SCHEMA.into(),
            occurred_at: Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true),
            execution_ref: None,
            node_id: None,
            resource: AuditResource {
                r#type: "admin_scope".into(),
                id: event.scope.canonical_key(),
            },
            action: event.permission.as_str().into(),
            result: state.into(),
            attributes,
        };
        input
            .canonical_bytes(&tenant_id, HOST_ADMIN_AUDIT_PRODUCER, &actor)
            .map_err(|_| CoreError::InvalidCommand {
                reason: "admin audit event is invalid".into(),
            })?;
        Ok((
            AuditAppendContext {
                tenant_id,
                producer_id: HOST_ADMIN_AUDIT_PRODUCER.into(),
                actor,
            },
            input,
        ))
    }
}

#[async_trait]
impl AdminAuditPort for HostAdminAuditStore {
    async fn record(
        &self,
        event: AdminAuditEvent,
        _policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        let (context, input) = self.audit_record(&event)?;
        self.store
            .append(context, input)
            .await
            .map(|_| ())
            .map_err(|_| CoreError::AdminAuditUnavailable)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flektor_contracts::domain::context::{Principal, PrincipalKind, ProductScope};
    use flektor_contracts::domain::runtime::{
        AdminCommandId, AdminScope, AdminSelector, AdminState,
    };
    use flektor_contracts::ports::{
        AdminAuditEvent, AdminAuditKind, AdminAuditPolicy, AdminAuditPort, AuditQuery,
        AuditStorePort, AuthorizationPermission,
    };
    use flektor_runtime::adapters::audit::InMemoryAuditStore;

    use super::{HOST_ADMIN_AUDIT_PRODUCER, HOST_ADMIN_AUDIT_SCHEMA, HostAdminAuditStore};

    #[tokio::test]
    async fn tenant_cannot_read_another_tenants_audit() {
        // Arrange
        let store = Arc::new(
            InMemoryAuditStore::new(b"admin-audit-cursor-key-for-tests-0000").expect("store"),
        );
        let audit = HostAdminAuditStore::new(store.clone(), "host-a").expect("admin audit");
        let event = AdminAuditEvent {
            kind: AdminAuditKind::Requested,
            scope: AdminScope::Workflow {
                scope: ProductScope::new("tenant-a", "orders", "prod").expect("scope"),
                workflow_id: "checkout".into(),
            },
            command_id: AdminCommandId::new("pause-1").expect("command id"),
            actor: Principal {
                subject: "operator-1".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            permission: AuthorizationPermission::HostAdmissionControl,
            selector: AdminSelector::Workflow {
                scope: ProductScope::new("tenant-a", "orders", "prod").expect("scope"),
                workflow_id: "checkout".into(),
            },
            expected_revision: Some(3),
            applied_revision: None,
            state: AdminState::Requested,
        };

        // Act
        audit
            .record(event, AdminAuditPolicy::Required)
            .await
            .expect("record admin audit");
        let page = store
            .query("tenant-a", AuditQuery::default())
            .await
            .expect("query tenant events");
        let other_tenant = store
            .query("tenant-b", AuditQuery::default())
            .await
            .expect("query another tenant");

        // Assert
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].producer_id, HOST_ADMIN_AUDIT_PRODUCER);
        assert_eq!(page.events[0].input.event_type, HOST_ADMIN_AUDIT_SCHEMA);
        assert_eq!(
            page.events[0].input.attributes["scope"],
            "workflow:tenant-a/orders/prod:checkout"
        );
        assert!(other_tenant.events.is_empty());
    }

    #[test]
    fn host_admin_actions_are_marked_global_in_the_audit() {
        // Arrange
        let store = Arc::new(
            InMemoryAuditStore::new(b"admin-audit-cursor-key-for-tests-0000").expect("store"),
        );
        let audit = HostAdminAuditStore::new(store, "host-a").expect("admin audit");
        let event = AdminAuditEvent {
            kind: AdminAuditKind::Result,
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("pause-1").expect("command id"),
            actor: Principal {
                subject: "operator-1".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            permission: AuthorizationPermission::HostAdmissionControl,
            selector: AdminSelector::Host,
            expected_revision: Some(3),
            applied_revision: Some(4),
            state: AdminState::Applied,
        };

        // Act
        let (context, input) = audit.audit_record(&event).expect("audit record");
        // Assert
        assert_eq!(context.tenant_id, "host-a");
        assert_eq!(context.producer_id, HOST_ADMIN_AUDIT_PRODUCER);
        assert_eq!(input.event_type, HOST_ADMIN_AUDIT_SCHEMA);
        assert_eq!(input.attributes["scopeKind"], "global");
        assert_eq!(input.attributes["commandId"], "pause-1");
        assert!(
            input
                .canonical_bytes(&context.tenant_id, &context.producer_id, &context.actor)
                .is_ok()
        );
    }
}
