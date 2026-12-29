use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use flektor_contracts::domain::context::{Principal, PrincipalKind};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::{
    AdminCommand, AdminCommandBody, AdminCommandId, AdminSelector, RedactedAdminValue,
};
use flektor_contracts::ports::{
    AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
    AuthorizationPermission, EgressPolicy, EgressPolicyChange, EgressPolicyControlPort,
    EgressPolicyStatus, HostAdminCommandsPort, TenantOperatorGrant, VerifiedIdentity,
};
use flektor_host::admin::HostAdminCommands;
use flektor_host::host::product::FlektorRuntime;
use tokio::sync::{Mutex, RwLock};

struct AllowAdmin;

#[async_trait]
impl AdminAuthorizerPort for AllowAdmin {
    async fn authorize(
        &self,
        _identity: &VerifiedIdentity,
        _permission: AuthorizationPermission,
        _selector: &AdminSelector,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[derive(Default)]
struct RecordingAudit {
    events: Mutex<Vec<AdminAuditEvent>>,
    policies: Mutex<Vec<AdminAuditPolicy>>,
}

#[async_trait]
impl AdminAuditPort for RecordingAudit {
    async fn record(
        &self,
        event: AdminAuditEvent,
        policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        self.events.lock().await.push(event);
        self.policies.lock().await.push(policy);
        Ok(())
    }
}

struct RecordingEgressControl;

#[async_trait]
impl EgressPolicyControlPort for RecordingEgressControl {
    fn revision(&self) -> Result<u64, CoreError> {
        Ok(0)
    }

    async fn apply_policy(
        &self,
        _next: EgressPolicy,
        expected_revision: u64,
    ) -> Result<EgressPolicyStatus, CoreError> {
        Ok(EgressPolicyStatus {
            revision: expected_revision + 1,
            change: EgressPolicyChange::Restricted,
        })
    }

    async fn validate_policy(&self, _policy: &EgressPolicy) -> Result<(), CoreError> {
        Ok(())
    }
}

fn identity() -> VerifiedIdentity {
    VerifiedIdentity {
        principal: Principal {
            subject: "tenant-admin-test".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        },
        issuer: "test-issuer".into(),
        key_id: "test-key".into(),
        expires_at: Utc::now() + TimeDelta::minutes(10),
    }
}

#[expect(
    clippy::expect_used,
    reason = "The test helper requires the in-memory Host runtime to initialize before admin assertions run."
)]
fn commands(audit: Arc<RecordingAudit>) -> HostAdminCommands {
    let runtime = FlektorRuntime::create(Default::default()).expect("in-memory Host");
    HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit),
        None,
    )
    .with_egress_control(Arc::new(RecordingEgressControl))
}

#[tokio::test]
async fn tenant_operator_allow_set_uses_cas_and_audits_reads_and_writes() {
    let audit = Arc::new(RecordingAudit::default());
    let commands = commands(audit.clone());
    let selector = AdminSelector::Tenant {
        tenant_id: "acme".into(),
    };
    let grant = TenantOperatorGrant {
        kind: "FLEKTOR.HTTP:REQUEST".into(),
        package_id: Some("flektor.http".into()),
    };
    let command = AdminCommand {
        command_id: AdminCommandId::new("tenant-operators-1").expect("command id"),
        expected_revision: Some(0),
        reason: "limit tenant workflow operators".into(),
        body: AdminCommandBody::SetTenantOperatorAllowSet {
            operators: serde_json::to_value([grant.clone()]).expect("grant JSON"),
        },
    };

    let receipt = commands
        .execute(&identity(), &selector, command)
        .await
        .expect("allow-set update");
    let observed = commands
        .tenant_operator_allow_set(&identity(), &selector)
        .await
        .expect("allow-set read");
    let events = audit.events.lock().await;
    let policies = audit.policies.lock().await;

    assert_eq!(receipt.applied_revision, Some(1));
    assert_eq!(observed.revision, 1);
    assert_eq!(observed.operators, Some(BTreeSet::from([grant])));
    assert_eq!(events.len(), 4);
    assert_eq!(
        policies.as_slice(),
        &[
            AdminAuditPolicy::Required,
            AdminAuditPolicy::Required,
            AdminAuditPolicy::BestEffort,
            AdminAuditPolicy::BestEffort,
        ]
    );
    assert!(events.iter().all(|event| {
        event.selector == selector
            && event.permission
                == if event.command_id.as_str() == "tenant-operators-1" {
                    AuthorizationPermission::PluginActivate
                } else {
                    AuthorizationPermission::HostStatusRead
                }
    }));
}

#[tokio::test]
async fn tenant_egress_policy_uses_cas_and_audits_reads_and_writes() {
    let audit = Arc::new(RecordingAudit::default());
    let commands = commands(audit.clone());
    let selector = AdminSelector::Tenant {
        tenant_id: "acme".into(),
    };
    let command = AdminCommand {
        command_id: AdminCommandId::new("tenant-egress-1").expect("command id"),
        expected_revision: Some(0),
        reason: "restrict tenant network access".into(),
        body: AdminCommandBody::ApplyEgressPolicy {
            policy: RedactedAdminValue::new(serde_json::json!({
                "denyByDefault": true,
                "allowedOrigins": [{"scheme": "https", "host": "api.acme.example"}]
            })),
        },
    };

    let receipt = commands
        .execute(&identity(), &selector, command)
        .await
        .expect("tenant egress update");
    let observed = commands
        .tenant_egress_policy(&identity(), &selector)
        .await
        .expect("tenant egress read");
    let events = audit.events.lock().await;
    let policies = audit.policies.lock().await;

    assert_eq!(receipt.applied_revision, Some(1));
    assert_eq!(observed.revision, 1);
    assert!(observed.policy.expect("tenant policy").deny_by_default);
    assert_eq!(events.len(), 4);
    assert_eq!(
        policies.as_slice(),
        &[
            AdminAuditPolicy::Required,
            AdminAuditPolicy::Required,
            AdminAuditPolicy::BestEffort,
            AdminAuditPolicy::BestEffort,
        ]
    );
    assert!(events.iter().all(|event| {
        event.selector == selector
            && event.permission
                == if event.command_id.as_str() == "tenant-egress-1" {
                    AuthorizationPermission::EgressControl
                } else {
                    AuthorizationPermission::HostStatusRead
                }
    }));
}
