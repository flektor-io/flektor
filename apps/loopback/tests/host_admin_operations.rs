//! Administration operations of the Rust client against a live managed Host.
//!
//! The Host accepts ten administrative requests per second and credential, so every test uses its
//! own Host and stays below that limit.
#![expect(
    clippy::expect_used,
    reason = "Fixtures and helpers stop the test with context when the managed Host is not usable."
)]

use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::deployment::{BuildState, DeploymentId, RolloutPolicy};
use flektor_contracts::domain::runtime::{
    AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminScope, AdminSelector,
    AdminState, OffboardingArchivePolicy, OffboardingRunningPolicy, QuarantineState,
    RedactedAdminValue, SecretToken, TenantQuotaLimits, TenantUsageWindow,
};
use flektor_contracts::domain::utils::Version;
use flektor_host_loopback::BridgeSession;
use flektor_sdk::client::{HostAdminClient, HostAdminClientOptions, WorkflowVersionStatus};
use flektor_sdk::{Flektor, FlektorConnection, FlektorError, Scope};
use serde_json::{Value, json};
use tokio::sync::{Mutex, MutexGuard};

const STOP_DEADLINE_MS: u64 = 10_000;

/// The process accepts a bounded number of Hosts, so the tests take turns.
static HOST_TURN: Mutex<()> = Mutex::const_new(());

struct AdminHost {
    _turn: MutexGuard<'static, ()>,
    host: BridgeSession,
    admin: HostAdminClient,
}

impl AdminHost {
    async fn start() -> Self {
        let turn = HOST_TURN.lock().await;
        let options = json!({
            "managedScope": Self::scope(),
            "hostConfig": {"admin": {"enabled": true, "policy": {
                "token": "a".repeat(64),
                "roles": {"host": "host_administrator"},
            }}},
        });
        let host =
            BridgeSession::start(options.to_string().as_bytes()).expect("start managed Host");
        let admin = HostAdminClient::connect(HostAdminClientOptions::new(
            host.admin_endpoint().expect("admin endpoint"),
            host.admin_token().expect("admin token"),
        ))
        .await
        .expect("connect admin client");
        Self {
            _turn: turn,
            host,
            admin,
        }
    }

    /// Registers `checkout` and runs it once.
    async fn run_checkout(&self) {
        let session = Flektor::connect(
            FlektorConnection::new(self.host.endpoint().expect("endpoint"), Self::scope())
                .expect("connection")
                .with_token(self.host.token().expect("token")),
        )
        .await
        .expect("connect client");
        session
            .register(json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "checkout", "entry": ["finish"]},
                "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}],
            }))
            .await
            .expect("register workflow");
        session
            .run("checkout", json!({}))
            .await
            .expect("run workflow");
        session.close().await.expect("close client");
    }

    fn stop(self) {
        self.host.stop(STOP_DEADLINE_MS).expect("stop managed Host");
    }

    fn scope() -> Scope {
        Scope::new("acme", "orders", "test")
    }

    fn product_scope() -> ProductScope {
        ProductScope::new("acme", "orders", "test").expect("product scope")
    }

    fn tenant() -> AdminSelector {
        AdminSelector::Tenant {
            tenant_id: "acme".into(),
        }
    }

    fn workflow() -> AdminSelector {
        AdminSelector::Workflow {
            scope: Self::product_scope(),
            workflow_id: "checkout".into(),
        }
    }

    fn deployment() -> DeploymentId {
        DeploymentId::new(Self::product_scope(), "api").expect("deployment id")
    }
}

fn command(id: &str, revision: u64, body: AdminCommandBody) -> AdminCommand<AdminCommandBody> {
    AdminCommand {
        command_id: AdminCommandId::new(id).expect("command id"),
        expected_revision: Some(revision),
        reason: "administration test".into(),
        body,
    }
}

fn egress(policy: Value) -> AdminCommandBody {
    AdminCommandBody::ApplyEgressPolicy {
        policy: RedactedAdminValue::new(policy),
    }
}

/// Returns the stable error code that a rejected request reports.
fn code<T>(result: Result<T, FlektorError>) -> String {
    result.err().expect("the request is rejected").code()
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_quotas_appear_in_every_usage_window() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    fixture.run_checkout().await;
    let limits = TenantQuotaLimits {
        max_concurrent_executions: Some(5),
        max_starts_per_minute: Some(60),
        max_concurrent_activations: None,
    };

    // Act
    let receipt = fixture
        .admin
        .set_tenant_quota(
            AdminHost::tenant(),
            command("quota-1", 0, AdminCommandBody::SetTenantQuota { limits }),
        )
        .await
        .expect("set quota");
    let mut usages = Vec::new();
    for window in [
        TenantUsageWindow::Hour,
        TenantUsageWindow::Day,
        TenantUsageWindow::Week,
        TenantUsageWindow::Month,
    ] {
        let usage = fixture
            .admin
            .get_tenant_usage(AdminHost::tenant(), window)
            .await
            .expect("tenant usage");
        assert_eq!(usage.window, window);
        usages.push(usage);
    }
    let stored = fixture
        .admin
        .receipt(
            AdminScope::tenant("acme").expect("scope"),
            receipt.command_id.clone(),
        )
        .await
        .expect("stored receipt");
    fixture.stop();

    // Assert
    assert_eq!(receipt.applied_revision, Some(1));
    assert_eq!(stored, receipt);
    for usage in usages {
        let executions = usage
            .quotas
            .max_concurrent_executions
            .expect("execution quota");
        let starts = usage.quotas.max_starts_per_minute.expect("start quota");
        assert_eq!(usage.organization, "acme");
        assert_eq!(executions.limit, 5);
        assert_eq!(starts.limit, 60);
        assert!(usage.quotas.max_concurrent_activations.is_none());
        assert!(usage.window_start < usage.window_end);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_policies_are_replaced_with_their_revision() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    let host_policy = json!({
        "denyByDefault": true,
        "allowPrivateNetworks": true,
        "allowedOrigins": [{"scheme": "https", "host": "127.0.0.1", "port": 8443}],
    });
    let grants = json!([{"kind": "FLEKTOR.HTTP:REQUEST", "packageId": "flektor.http"}]);

    // Act
    let initial = fixture
        .admin
        .get_tenant_operator_allow_set(AdminHost::tenant())
        .await
        .expect("initial operators");
    let operators = fixture
        .admin
        .set_tenant_operator_allow_set(
            AdminHost::tenant(),
            command(
                "operators-1",
                0,
                AdminCommandBody::SetTenantOperatorAllowSet { operators: grants },
            ),
        )
        .await
        .expect("set operators");
    let granted = fixture
        .admin
        .get_tenant_operator_allow_set(AdminHost::tenant())
        .await
        .expect("granted operators");
    let host_egress = fixture
        .admin
        .apply_egress_policy(
            AdminSelector::Host,
            command("egress-host-1", 0, egress(host_policy.clone())),
        )
        .await
        .expect("set Host egress");
    let tenant_egress = fixture
        .admin
        .apply_egress_policy(
            AdminHost::tenant(),
            command("egress-tenant-1", 0, egress(host_policy)),
        )
        .await
        .expect("set tenant egress");
    let policy = fixture
        .admin
        .get_tenant_egress_policy(AdminHost::tenant())
        .await
        .expect("tenant egress");
    let stale = code(
        fixture
            .admin
            .apply_egress_policy(
                AdminHost::tenant(),
                command("egress-tenant-2", 0, egress(json!({"denyByDefault": true}))),
            )
            .await,
    );
    fixture.stop();

    // Assert
    assert_eq!(initial.revision, 0);
    assert_eq!(operators.applied_revision, Some(1));
    assert_eq!(granted.revision, 1);
    assert_eq!(granted.operators.expect("operator grants").len(), 1);
    assert_eq!(host_egress.applied_revision, Some(1));
    assert_eq!(tenant_egress.applied_revision, Some(1));
    let origins = policy.policy.expect("tenant policy").allowed_origins;
    assert_eq!(policy.revision, 1);
    assert_eq!(origins.len(), 1);
    assert_eq!(origins.first().and_then(|origin| origin.port), Some(8443));
    assert_eq!(stale, "ADMIN_REVISION_CONFLICT");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_version_can_be_disabled_until_a_tag_selects_it() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    fixture.run_checkout().await;
    let version = Version::new(1, 0, 0);

    // Act
    let initial = fixture
        .admin
        .workflow_versions(AdminHost::workflow(), None, 1)
        .await
        .expect("initial versions");
    let disabled = fixture
        .admin
        .disable_workflow_version(
            AdminHost::workflow(),
            command(
                "disable-1",
                initial.revision,
                AdminCommandBody::DisableWorkflowVersion { version },
            ),
        )
        .await
        .expect("disable version");
    let while_disabled = fixture
        .admin
        .workflow_versions(AdminHost::workflow(), None, 100)
        .await
        .expect("disabled versions");
    let enabled = fixture
        .admin
        .enable_workflow_version(
            AdminHost::workflow(),
            command(
                "enable-1",
                disabled.applied_revision.expect("disable revision"),
                AdminCommandBody::EnableWorkflowVersion { version },
            ),
        )
        .await
        .expect("enable version");
    let tagged = fixture
        .admin
        .move_workflow_tag(
            AdminHost::workflow(),
            command(
                "tag-1",
                enabled.applied_revision.expect("enable revision"),
                AdminCommandBody::MoveWorkflowTag {
                    tag: "stable".into(),
                    target_version: version,
                },
            ),
        )
        .await
        .expect("move tag");
    let in_use = code(
        fixture
            .admin
            .disable_workflow_version(
                AdminHost::workflow(),
                command(
                    "disable-2",
                    tagged.applied_revision.expect("tag revision"),
                    AdminCommandBody::DisableWorkflowVersion { version },
                ),
            )
            .await,
    );
    let versions = fixture
        .admin
        .workflow_versions(AdminHost::workflow(), None, 100)
        .await
        .expect("tagged versions");
    fixture.stop();

    // Assert
    let summary = while_disabled.items.first().expect("disabled summary");
    assert_eq!(
        initial.items.first().expect("initial summary").status,
        WorkflowVersionStatus::Active
    );
    assert_eq!(summary.version, version);
    assert!(matches!(
        &summary.status,
        WorkflowVersionStatus::Disabled { reason, .. } if reason == "administration test"
    ));
    let current = versions.items.first().expect("tagged summary");
    assert_eq!(current.status, WorkflowVersionStatus::Active);
    assert_eq!(current.tags, ["stable"]);
    assert_eq!(in_use, "WORKFLOW_VERSION_TAG_IN_USE");
}

#[tokio::test(flavor = "multi_thread")]
async fn configuration_and_credentials_change_without_a_restart() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    let snapshot = |revision: &str, values: Value| AdminCommandBody::ApplyConfig {
        snapshot: json!({"schemaVersion": 1, "revision": revision, "values": values}),
    };
    let next_not_after = chrono::Utc::now() + chrono::TimeDelta::minutes(5);

    // Act
    let applied = fixture
        .admin
        .apply_config(command(
            "config-1",
            0,
            snapshot(
                "config-2",
                json!({"telemetry": {"spans": {"enabled": true}}}),
            ),
        ))
        .await
        .expect("apply config");
    let rejected = fixture
        .admin
        .apply_config(command(
            "config-2",
            1,
            snapshot("config-3", json!({"limits": {"documentBytes": 0}})),
        ))
        .await
        .expect("reject config");
    let rolled_back = fixture
        .admin
        .rollback_config(command(
            "config-3",
            1,
            AdminCommandBody::RollbackConfig {
                revision: "static".into(),
            },
        ))
        .await
        .expect("roll back config");
    let tokens = fixture
        .admin
        .set_accepted_tokens(
            AdminSelector::Host,
            command(
                "tokens-1",
                0,
                AdminCommandBody::SetAcceptedTokens {
                    scope: AcceptedTokenScope::Engine,
                    current: SecretToken::new("e".repeat(64)),
                    next: Some(SecretToken::new("f".repeat(64))),
                    next_not_after: Some(next_not_after),
                },
            ),
        )
        .await
        .expect("rotate engine tokens");
    let status = fixture
        .admin
        .status(AdminSelector::Host)
        .await
        .expect("status");
    fixture.stop();

    // Assert
    assert_eq!(applied.state, AdminState::PendingRestart);
    assert!(!applied.pending_restart_paths.is_empty());
    assert_eq!(rejected.state, AdminState::Rejected);
    assert_eq!(rejected.applied_revision, None);
    assert!(rejected.rejection.is_some());
    assert_eq!(rolled_back.state, AdminState::RolledBack);
    assert_eq!(tokens.applied_revision, Some(1));
    assert!(status.engine_token_overlap_active);
    assert_eq!(
        status
            .engine_next_token_not_after
            .map(|deadline| deadline.timestamp_millis()),
        Some(next_not_after.timestamp_millis())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn offboarding_applies_its_preview_and_keeps_a_receipt() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    fixture.run_checkout().await;
    let offboard = |preview_id: &str, digest: &str| AdminCommandBody::OffboardOrganization {
        preview_id: preview_id.into(),
        preview_digest: digest.into(),
        running_policy: OffboardingRunningPolicy::Cancel,
        archive_policy: OffboardingArchivePolicy::Purge,
        wait_timeout_ms: None,
    };

    // Act
    let preview = fixture
        .admin
        .preview_organization_offboarding(
            AdminHost::tenant(),
            OffboardingRunningPolicy::Cancel,
            OffboardingArchivePolicy::Purge,
        )
        .await
        .expect("offboarding preview");
    let missing = fixture
        .admin
        .get_organization_offboarding_receipt(AdminHost::tenant(), preview.preview_id.clone())
        .await;
    // An execution that still owes lifecycle events makes the first attempt report a retryable
    // conflict, so the operator repeats the command with the same preview.
    let mut attempts = Vec::new();
    for id in ["offboard-1", "offboard-2"] {
        let body = offboard(&preview.preview_id, &preview.digest);
        let attempt = fixture
            .admin
            .offboard_organization(AdminHost::tenant(), command(id, 0, body))
            .await;
        let retry = attempt.as_ref().is_err_and(FlektorError::retryable);
        attempts.push(attempt);
        if !retry {
            break;
        }
    }
    let applied = attempts
        .pop()
        .expect("offboarding attempt")
        .expect("offboard organization");
    let receipt = fixture
        .admin
        .get_organization_offboarding_receipt(AdminHost::tenant(), preview.preview_id.clone())
        .await
        .expect("offboarding receipt");
    fixture.stop();

    // Assert
    assert_eq!(preview.organization_id, "acme");
    assert_eq!(preview.counts.workflows, 1);
    assert!(missing.is_err());
    assert_eq!(applied.state, AdminState::Applied);
    assert_eq!(receipt.preview_id, preview.preview_id);
    assert!(!receipt.stages.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_host_reports_the_services_it_does_not_have() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    let admin = &mut fixture.admin;
    let rollout = AdminCommandBody::SetRolloutPolicy {
        scope: AdminHost::product_scope(),
        workflow_id: "checkout".into(),
        policy: RolloutPolicy::Pinned {
            build_id: "build-1".into(),
        },
    };
    let build = AdminCommandBody::SetBuildState {
        deployment: AdminHost::deployment(),
        build_id: "build-1".into(),
        state: BuildState::Ready,
    };
    let revoke = AdminCommandBody::RevokeSession {
        worker_id: "worker-1".into(),
        session_id: "session-1".into(),
    };
    let reprocess = AdminCommandBody::ReprocessQuarantined {
        quarantine_ids: vec!["quarantine-1".into()],
        expected_state: QuarantineState::Quarantined,
    };

    // Act
    let codes = [
        code(admin.list_workers(AdminSelector::Host, 1, None).await),
        code(
            admin
                .get_deployment(AdminHost::tenant(), AdminHost::deployment())
                .await,
        ),
        code(
            admin
                .list_deployments(AdminHost::tenant(), AdminHost::product_scope(), 10, None)
                .await,
        ),
        code(
            admin
                .set_rollout_policy(AdminHost::tenant(), command("rollout-1", 0, rollout))
                .await,
        ),
        code(
            admin
                .set_build_state(AdminHost::tenant(), command("build-1", 0, build))
                .await,
        ),
        code(
            admin
                .revoke_session(AdminSelector::Host, command("revoke-1", 0, revoke))
                .await,
        ),
        code(
            admin
                .reprocess_quarantined(AdminHost::tenant(), command("reprocess-1", 0, reprocess))
                .await,
        ),
    ];
    fixture.stop();

    // Assert
    assert_eq!(
        codes,
        [
            "ADAPTER_NOT_CONFIGURED",
            "DEPLOYMENT_REGISTRY_UNAVAILABLE",
            "DEPLOYMENT_REGISTRY_UNAVAILABLE",
            "DEPLOYMENT_REGISTRY_UNAVAILABLE",
            "DEPLOYMENT_REGISTRY_UNAVAILABLE",
            "ADMIN_UNAVAILABLE",
            "ADAPTER_NOT_CONFIGURED",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_client_rejects_a_command_of_another_operation_before_it_sends_it() {
    // Arrange
    let mut fixture = AdminHost::start().await;
    let admin = &mut fixture.admin;
    let other = || command("other-1", 0, AdminCommandBody::ResumeAdmission);
    let host = || AdminSelector::Host;

    // Act
    let codes = [
        code(admin.set_tenant_quota(host(), other()).await),
        code(admin.set_tenant_operator_allow_set(host(), other()).await),
        code(admin.offboard_organization(host(), other()).await),
        code(admin.set_accepted_tokens(host(), other()).await),
        code(admin.revoke_session(host(), other()).await),
        code(admin.apply_egress_policy(host(), other()).await),
        code(admin.reprocess_quarantined(host(), other()).await),
        code(admin.pause(host(), other()).await),
        code(admin.drain(host(), other()).await),
        code(admin.move_workflow_tag(host(), other()).await),
        code(admin.disable_workflow_version(host(), other()).await),
        code(admin.enable_workflow_version(host(), other()).await),
        code(admin.apply_config(other()).await),
        code(admin.rollback_config(other()).await),
        code(admin.set_rollout_policy(host(), other()).await),
        code(admin.set_build_state(host(), other()).await),
        code(
            admin
                .get_tenant_usage(host(), TenantUsageWindow::Hour)
                .await,
        ),
        code(admin.get_tenant_operator_allow_set(host()).await),
        code(admin.get_tenant_egress_policy(host()).await),
        code(admin.workflow_versions(host(), None, 1).await),
        code(admin.list_workers(AdminHost::workflow(), 1, None).await),
    ];
    let status = admin.status(host()).await.expect("status");
    fixture.stop();

    // Assert
    assert!(
        codes.iter().all(|code| code == "INVALID_INPUT"),
        "{codes:?}"
    );
    assert_eq!(status.admission_revision, 0);
}
