use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::Mutex as StdSyncMutex;
use std::time::Duration as TimeDuration;
use tokio::sync::Mutex as TokioSyncMutex;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use tokio::sync::RwLock;

use super::{AdminOperationOutcome, HostAdminCommands};
use crate::adapters::engine_membership::InMemoryEngineMembership;
use crate::contracts::ports::{
    AcceptedTokens, AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
    AdminCommandClaimOutcome, AuthorizationPermission, DeploymentBuildCursor, DeploymentBuildPage,
    DeploymentBuildPageRequest, DeploymentMutationIdentity, DeploymentRegistryConnectorKey,
    DeploymentRegistryPort, EgressPolicy, EgressPolicyChange, EgressPolicyControlPort,
    EgressPolicyStatus, EngineMembershipConfig, EngineMembershipState, HostAdminCommandsPort,
    HostAdminStorePort, PlacementPort, QuarantineReprocessItemResult, QuarantineReprocessPort,
    QuarantineReprocessReceipt, QuarantineReprocessRequest, RevocationList, VerifiedIdentity,
    WorkerSessionRevocationPort,
};
use crate::core_runtime::execution::SystemClock;
use crate::domain::context::{
    NodeContext, Principal, PrincipalKind, ProductScope, Scope, SelectorFingerprint,
    WorkerDescriptor, WorkerSelector, WorkerState,
};
use crate::domain::deployment::{
    BuildState, DeploymentBuild, DeploymentId, RolloutDecision, RolloutPolicyRecord,
    SetRolloutPolicyRequest, SupportedWorkflow,
};
use crate::domain::error::{CoreError, ErrorCode};
use crate::domain::runtime::{
    AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminCommandIdentity,
    AdminOperationKind, AdminSelector, AdminState, AdmissionSelector, AdmissionSnapshot,
    OffboardingArchivePolicy, OffboardingRunningPolicy, QuarantineState, RedactedAdminValue,
    SecretToken, TenantOffboardingStage,
};
use crate::domain::utils::VersionRange;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::product::FlektorRuntime;
use crate::engine_core::host::product::RuntimeConfigAdminOutcome;

#[test]
fn pending_restart_receipt_keeps_the_deferred_key_paths() {
    // Arrange
    let paths = vec!["worker.ownerId".into()];
    let outcome = RuntimeConfigAdminOutcome {
        revision: Some(4),
        pending_restart_paths: paths.clone(),
        rejection: None,
        rolled_back: false,
    };

    // Act
    let receipt = AdminOperationOutcome::config(outcome);

    // Assert
    assert_eq!(receipt.state, Some(AdminState::PendingRestart));
    assert_eq!(receipt.pending_restart_paths, paths);
}

#[test]
fn deployment_admin_scope_is_limited_to_the_tenant_or_exact_workflow() {
    // Arrange
    let deployment_fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../resources/contract-fixtures/deployment-admin-conformance.json"
    ))
    .expect("deployment lifecycle fixture");
    let scope = ProductScope::new("org-a", "project-a", "prod").expect("scope");
    let tenant = AdminSelector::Tenant {
        tenant_id: "org-a".into(),
    };
    let other_tenant = AdminSelector::Tenant {
        tenant_id: deployment_fixture["rejections"]["foreignScope"]["tenantId"]
            .as_str()
            .expect("foreign-scope fixture tenant")
            .into(),
    };
    let workflow = AdminSelector::Workflow {
        scope: scope.clone(),
        workflow_id: "orders".into(),
    };
    let other_workflow = AdminSelector::Workflow {
        scope: scope.clone(),
        workflow_id: "payments".into(),
    };

    // Act
    let tenant_access = HostAdminCommands::validate_deployment_scope(&tenant, &scope, None);
    let tenant_denial = HostAdminCommands::validate_deployment_scope(&other_tenant, &scope, None);
    let workflow_access =
        HostAdminCommands::validate_deployment_scope(&workflow, &scope, Some("orders"));
    let workflow_denial =
        HostAdminCommands::validate_deployment_scope(&other_workflow, &scope, Some("orders"));

    // Assert
    assert!(tenant_access.is_ok());
    let tenant_denial = tenant_denial.expect_err("foreign tenant scope must be rejected");
    assert_eq!(
        ErrorCode::from(&tenant_denial).as_str(),
        deployment_fixture["rejections"]["foreignScope"]["errorCode"]
            .as_str()
            .expect("foreign-scope fixture error code")
    );
    assert!(matches!(tenant_denial, CoreError::InvalidCommand { .. }));
    assert!(workflow_access.is_ok());
    assert!(workflow_denial.is_err());
    assert_eq!(
        HostAdminCommands::permission(AdminOperationKind::SetRolloutPolicy),
        AuthorizationPermission::DeploymentRollout
    );
    assert_eq!(
        HostAdminCommands::audit_policy(AdminOperationKind::SetRolloutPolicy),
        AdminAuditPolicy::Required
    );
    assert_eq!(
        HostAdminCommands::permission(AdminOperationKind::SetBuildState),
        AuthorizationPermission::DeploymentRollout
    );
    assert_eq!(
        HostAdminCommands::audit_policy(AdminOperationKind::SetBuildState),
        AdminAuditPolicy::Required
    );
}

struct PagedDeploymentRegistry {
    scope: ProductScope,
    first_page: Vec<DeploymentBuild>,
    second_page: Vec<DeploymentBuild>,
    external_cursor: String,
    requests: StdSyncMutex<Vec<Option<String>>>,
}

#[async_trait]
impl DeploymentRegistryPort for PagedDeploymentRegistry {
    async fn register_worker_build(
        &self,
        _context: &NodeContext,
        _build: DeploymentBuild,
        _worker_id: &str,
        _session_id: &str,
        _identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn list_builds(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn list_builds_page(
        &self,
        _context: &NodeContext,
        request: &DeploymentBuildPageRequest,
    ) -> Result<DeploymentBuildPage, CoreError> {
        self.requests
            .lock()
            .expect("deployment page request lock")
            .push(request.page_token.clone());
        if request.scope != self.scope {
            return Err(CoreError::InvalidCommand {
                reason: "deployment test scope does not match".into(),
            });
        }
        match request.page_token.as_deref() {
            None => Ok(DeploymentBuildPage {
                builds: self.first_page.clone(),
                next_page_token: Some("internal-page-2".into()),
            }),
            Some(token) if token == "internal-page-2" || token == self.external_cursor => {
                Ok(DeploymentBuildPage {
                    builds: self.second_page.clone(),
                    next_page_token: None,
                })
            }
            Some(_) => Err(CoreError::InvalidCommand {
                reason: "deployment test cursor does not match".into(),
            }),
        }
    }

    async fn list_all_builds(
        &self,
        _context: &NodeContext,
        _organization_id: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn get_builds(
        &self,
        _context: &NodeContext,
        _deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn get_rollout_policy(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _workflow_id: &str,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError> {
        Ok(None)
    }

    async fn set_rollout_policy(
        &self,
        _context: &NodeContext,
        _request: &SetRolloutPolicyRequest,
        _identity: &DeploymentMutationIdentity,
    ) -> Result<RolloutPolicyRecord, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn select_build(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _workflow_id: &str,
        _key: &str,
    ) -> Result<Option<RolloutDecision>, CoreError> {
        Ok(None)
    }
}

fn deployment_build(scope: &ProductScope, build_id: &str, workflow_id: &str) -> DeploymentBuild {
    let now = Utc::now();
    DeploymentBuild {
        deployment: DeploymentId::new(scope.clone(), "payments").expect("deployment"),
        build_id: build_id.into(),
        contract_digest: "contract-digest".into(),
        capabilities: BTreeSet::new(),
        workflows: vec![SupportedWorkflow {
            workflow_id: workflow_id.into(),
            version: "1.0.0".into(),
            manifest_digest: "manifest-digest".into(),
        }],
        protocol_range: VersionRange::default(),
        state: BuildState::Ready,
        revision: 1,
        connected_workers: 0,
        created_at: now,
        updated_at: now,
    }
}

#[tokio::test]
async fn workflow_deployment_pages_filter_across_registry_pages_and_resume_from_last_returned_build()
 {
    // Arrange
    let scope = ProductScope::new("org-a", "project-a", "prod").expect("scope");
    let other_workflow = deployment_build(&scope, "build-a", "invoices");
    let first_order_build = deployment_build(&scope, "build-b", "orders");
    let second_order_build = deployment_build(&scope, "build-c", "orders");
    let external_cursor = DeploymentBuildCursor::after(&scope, &first_order_build)
        .encode()
        .expect("external cursor");
    let registry = Arc::new(PagedDeploymentRegistry {
        scope: scope.clone(),
        first_page: vec![other_workflow, first_order_build],
        second_page: vec![second_order_build],
        external_cursor: external_cursor.clone(),
        requests: StdSyncMutex::new(Vec::new()),
    });
    let registry_port: Arc<dyn DeploymentRegistryPort> = registry.clone();
    let runtime_host = HostBuilder::in_memory()
        .connector_port::<DeploymentRegistryConnectorKey>(registry_port)
        .build()
        .expect("build Host with deployment registry");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("build runtime");
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    );
    let selector = AdminSelector::Workflow {
        scope: scope.clone(),
        workflow_id: "orders".into(),
    };

    // Act
    let first_page = commands
        .list_deployments(&identity(), &selector, &scope, 1, None)
        .await
        .expect("first filtered deployment page");
    let second_page = commands
        .list_deployments(
            &identity(),
            &selector,
            &scope,
            1,
            first_page.next_page_token.as_deref(),
        )
        .await
        .expect("second filtered deployment page");
    let requests = registry
        .requests
        .lock()
        .expect("deployment page request lock")
        .clone();

    // Assert
    assert_eq!(first_page.builds.len(), 1);
    assert_eq!(first_page.builds[0].build_id, "build-b");
    assert_eq!(
        first_page.next_page_token.as_deref(),
        Some(external_cursor.as_str())
    );
    assert_eq!(second_page.builds.len(), 1);
    assert_eq!(second_page.builds[0].build_id, "build-c");
    assert!(second_page.next_page_token.is_none());
    assert_eq!(
        requests,
        vec![None, Some("internal-page-2".into()), Some(external_cursor)]
    );
}

#[test]
fn tenant_admission_commands_target_the_organization_scope() {
    // Arrange
    let selector = AdminSelector::Tenant {
        tenant_id: "org-a".into(),
    };
    let command = AdminCommandBody::PauseAdmission {
        max_duration_ms: None,
    };

    // Act
    let admission_selector = HostAdminCommands::admission_selector(&selector, &command)
        .expect("tenant admission selector");

    // Assert
    assert_eq!(
        admission_selector,
        AdmissionSelector::Organization {
            organization_id: "org-a".into()
        }
    );
}

#[tokio::test]
async fn tenant_offboarding_export_requires_archive_control_before_recording_progress() {
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit),
        None,
    );
    let selector = AdminSelector::Tenant {
        tenant_id: "org-export".into(),
    };
    let preview = commands
        .preview_organization_offboarding(
            &identity(),
            &selector,
            OffboardingRunningPolicy::Cancel,
            OffboardingArchivePolicy::Export,
        )
        .await
        .expect("organization preview");
    let command = AdminCommand {
        command_id: AdminCommandId::new("offboard-export-1").expect("command id"),
        expected_revision: None,
        reason: "export organization archive before removal".into(),
        body: AdminCommandBody::OffboardOrganization {
            preview_id: preview.preview_id.clone(),
            preview_digest: preview.digest,
            running_policy: OffboardingRunningPolicy::Cancel,
            archive_policy: OffboardingArchivePolicy::Export,
            wait_timeout_ms: None,
        },
    };

    let result = commands
        .offboard_organization(&selector, &command, &identity(), None)
        .await;
    let receipt = commands
        .organization_offboarding_receipt(&identity(), &selector, &preview.preview_id)
        .await;

    assert!(matches!(
        result,
        Err(CoreError::AdapterNotConfigured { adapter: name }) if name == "TenantArchiveControlPort"
    ));
    assert!(matches!(receipt, Err(CoreError::ExecutionNotFound)));
}

#[tokio::test]
async fn tenant_offboarding_records_each_stage_and_keeps_audited_receipt() {
    let clock = Arc::new(SystemClock);
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let host = HostBuilder::in_memory()
        .clock(clock)
        .engine_membership_port(membership)
        .builtins_all()
        .build()
        .expect("Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime.serve().expect("start runtime");
    TimeTimeout(TimeDuration::from_secs(2), async {
        loop {
            let status = runtime.read_handle().host_status().await;
            if status
                .is_ok_and(|status| status.membership.state == Some(EngineMembershipState::Active))
            {
                break;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("runtime membership becomes active");
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    );
    let selector = AdminSelector::Tenant {
        tenant_id: "org-offboard".into(),
    };

    let preview = commands
        .preview_organization_offboarding(
            &identity(),
            &selector,
            OffboardingRunningPolicy::Cancel,
            OffboardingArchivePolicy::Purge,
        )
        .await
        .expect("organization preview");
    assert_eq!(preview.counts.executions, 0);

    let command_id = AdminCommandId::new("offboard-org-1").expect("command id");
    commands
        .execute(
            &identity(),
            &selector,
            AdminCommand {
                command_id: command_id.clone(),
                expected_revision: None,
                reason: "remove organization test data".into(),
                body: AdminCommandBody::OffboardOrganization {
                    preview_id: preview.preview_id.clone(),
                    preview_digest: preview.digest.clone(),
                    running_policy: OffboardingRunningPolicy::Cancel,
                    archive_policy: OffboardingArchivePolicy::Purge,
                    wait_timeout_ms: None,
                },
            },
        )
        .await
        .expect("organization offboarding");

    let receipt = commands
        .organization_offboarding_receipt(&identity(), &selector, &preview.preview_id)
        .await
        .expect("organization offboarding receipt");
    assert_eq!(receipt.command_id, command_id);
    assert!(receipt.completed);
    assert_eq!(receipt.stages.len(), 8);
    assert_eq!(
        receipt.stages.last().map(|stage| stage.stage),
        Some(TenantOffboardingStage::SecretAllowlistRemoved)
    );
    assert!(
        audit
            .policies
            .lock()
            .await
            .iter()
            .all(|policy| { *policy == AdminAuditPolicy::Required })
    );
    commands
        .runtime
        .write()
        .await
        .shutdown(TimeDuration::from_secs(1))
        .await
        .expect("stop runtime");
}

#[tokio::test]
async fn set_build_state_requires_an_expected_revision_before_registry_access() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    );
    let command = AdminCommand {
        command_id: AdminCommandId::new("build-state-1").expect("command id"),
        expected_revision: None,
        reason: "drain deployment build".into(),
        body: AdminCommandBody::SetBuildState {
            deployment: DeploymentId::new(
                ProductScope::new("org-a", "project-a", "prod").expect("scope"),
                "payments",
            )
            .expect("deployment"),
            build_id: "build-a".into(),
            state: BuildState::Draining,
        },
    };

    // Act
    let result = commands
        .apply_operation(&AdminSelector::Host, &command, &identity(), None)
        .await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::InvalidCommand { reason: message })
            if message == "admin mutation requires an expected revision"
    ));
}

struct DenyAdmin;
struct AllowAdmin;
struct ConflictingAdminStore;
struct FailingAdminAudit;

struct ListingPlacement {
    workers: Vec<WorkerDescriptor>,
}

#[async_trait]
impl PlacementPort for ListingPlacement {
    async fn register(
        &self,
        _context: &NodeContext,
        _descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn observe(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _at: chrono::DateTime<Utc>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn set_draining(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _draining: bool,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn candidates(
        &self,
        _context: &NodeContext,
        _selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(self.workers.clone())
    }

    async fn descriptor(
        &self,
        _context: &NodeContext,
        worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        Ok(self
            .workers
            .iter()
            .find(|worker| worker.worker_id == worker_id)
            .cloned())
    }

    async fn workers(&self, _context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(self.workers.clone())
    }

    async fn scan_stale(
        &self,
        _context: &NodeContext,
        _now: chrono::DateTime<Utc>,
        _threshold: TimeDuration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        worker_id: &str,
        _expected_generation: u64,
        _at: chrono::DateTime<Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        self.descriptor(_context, worker_id)
            .await?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "worker is not registered".into(),
            })
    }

    async fn notify_on_compatible(
        &self,
        _context: &NodeContext,
        _fingerprint: &SelectorFingerprint,
        _selector: &WorkerSelector,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

fn worker_descriptor(
    worker_id: &str,
    scopes: impl IntoIterator<Item = Scope>,
    state: WorkerState,
) -> WorkerDescriptor {
    WorkerDescriptor {
        worker_id: worker_id.into(),
        generation: 3,
        engine_instance_id: None,
        engine_epoch: None,
        build_id: "build-2026-10".into(),
        available_slots: 8,
        active_leases: 2,
        labels: BTreeMap::new(),
        capabilities: BTreeSet::new(),
        ports: BTreeSet::new(),
        protocol_range: VersionRange::default(),
        scopes: scopes.into_iter().collect(),
        capacity_class: "default".into(),
        last_observed_at: Utc::now(),
        state,
    }
}

fn runtime_with_workers(workers: Vec<WorkerDescriptor>) -> FlektorRuntime {
    let host = HostBuilder::in_memory()
        .builtins_all()
        .placement_port(Arc::new(ListingPlacement { workers }))
        .build()
        .expect("host");
    FlektorRuntime::from_host(host).expect("runtime")
}

#[derive(Default)]
struct RecordingEgressControl(TokioSyncMutex<Vec<EgressPolicy>>);

#[derive(Default)]
struct RecordingSessionRevoker(TokioSyncMutex<Vec<(String, String)>>);

#[derive(Default)]
struct RecordingQuarantineReprocessor(TokioSyncMutex<Vec<QuarantineReprocessRequest>>);

#[derive(Default)]
struct RecordingAdminAudit {
    events: TokioSyncMutex<Vec<AdminAuditEvent>>,
    policies: TokioSyncMutex<Vec<AdminAuditPolicy>>,
}

#[async_trait]
impl AdminAuditPort for RecordingAdminAudit {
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

#[async_trait]
impl AdminAuditPort for FailingAdminAudit {
    async fn record(
        &self,
        _event: AdminAuditEvent,
        _policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdminAuditUnavailable)
    }
}

#[async_trait]
impl EgressPolicyControlPort for RecordingEgressControl {
    fn revision(&self) -> Result<u64, CoreError> {
        Ok(0)
    }

    async fn apply_policy(
        &self,
        next: EgressPolicy,
        expected_revision: u64,
    ) -> Result<EgressPolicyStatus, CoreError> {
        self.0.lock().await.push(next);
        Ok(EgressPolicyStatus {
            revision: expected_revision + 1,
            change: EgressPolicyChange::Restricted,
        })
    }
}

#[async_trait]
impl WorkerSessionRevocationPort for RecordingSessionRevoker {
    async fn invalidate_session(&self, worker_id: &str, session_id: &str) -> Result<(), CoreError> {
        self.0
            .lock()
            .await
            .push((worker_id.into(), session_id.into()));
        Ok(())
    }
}

#[async_trait]
impl QuarantineReprocessPort for RecordingQuarantineReprocessor {
    async fn reprocess(
        &self,
        request: QuarantineReprocessRequest,
    ) -> Result<QuarantineReprocessReceipt, CoreError> {
        self.0.lock().await.push(request.clone());
        Ok(QuarantineReprocessReceipt {
            revision: request.expected_revision + 1,
            items: request
                .quarantine_ids
                .into_iter()
                .map(|quarantine_id| QuarantineReprocessItemResult {
                    quarantine_id,
                    state: QuarantineState::Reprocessed,
                    failure_code: None,
                })
                .collect(),
        })
    }
}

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

#[async_trait]
impl AdminAuthorizerPort for DenyAdmin {
    async fn authorize(
        &self,
        _identity: &VerifiedIdentity,
        _permission: AuthorizationPermission,
        _selector: &AdminSelector,
    ) -> Result<(), CoreError> {
        Err(CoreError::AuthorizationDenied {
            permission: "host.status.read".into(),
            decision_id: "denied".into(),
        })
    }
}

#[async_trait]
impl HostAdminStorePort for ConflictingAdminStore {
    async fn load_admission_snapshot(&self) -> Result<Option<AdmissionSnapshot>, CoreError> {
        Ok(None)
    }

    async fn compare_and_set_admission_snapshot(
        &self,
        _expected_revision: u64,
        _snapshot: &AdmissionSnapshot,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn claim_admin_command(
        &self,
        _identity: AdminCommandIdentity,
        _owner_id: String,
        _lease_ms: u64,
    ) -> Result<AdminCommandClaimOutcome, CoreError> {
        Err(CoreError::AdminCommandConflict)
    }
}

fn identity() -> VerifiedIdentity {
    VerifiedIdentity {
        principal: Principal {
            subject: "operator-1".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        },
        issuer: "issuer-1".into(),
        key_id: "key-1".into(),
        expires_at: Utc
            .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
            .single()
            .expect("expiry"),
    }
}

#[tokio::test]
async fn list_workers_returns_details_in_pages_of_at_most_one_hundred() {
    // Arrange
    let runtime = runtime_with_workers(vec![
        worker_descriptor("worker-c", [], WorkerState::Draining),
        worker_descriptor("worker-a", [], WorkerState::Active),
        worker_descriptor("worker-b", [], WorkerState::Stale),
    ]);
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    );

    // Act
    let first = commands
        .list_workers(&identity(), &AdminSelector::Host, 2, None)
        .await
        .expect("first page");
    let second = commands
        .list_workers(
            &identity(),
            &AdminSelector::Host,
            2,
            first.next_page_token.as_deref(),
        )
        .await
        .expect("second page");

    // Assert
    assert_eq!(
        first
            .items
            .iter()
            .map(|worker| worker.worker_id.as_str())
            .collect::<Vec<_>>(),
        ["worker-a", "worker-b"]
    );
    assert_eq!(first.items[0].generation, 3);
    assert_eq!(first.items[0].build_id, "build-2026-10");
    assert_eq!(first.items[0].available_slots, 8);
    assert_eq!(first.items[0].active_leases, 2);
    assert_eq!(first.items[1].state, WorkerState::Stale);
    assert!(first.next_page_token.is_some());
    assert_eq!(second.items[0].worker_id, "worker-c");
    assert_eq!(second.items[0].state, WorkerState::Draining);
    assert!(second.next_page_token.is_none());
}

#[tokio::test]
async fn tenant_operator_sees_only_workers_in_its_scope() {
    // Arrange
    let tenant_scope = Scope::new("tenant-1").expect("scope");
    let runtime = runtime_with_workers(vec![
        worker_descriptor("worker-visible", [tenant_scope], WorkerState::Active),
        worker_descriptor(
            "worker-hidden",
            [Scope::new("tenant-2").expect("other scope")],
            WorkerState::Active,
        ),
    ]);
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    );
    let selector = AdminSelector::Tenant {
        tenant_id: "tenant-1".into(),
    };

    // Act
    let page = commands
        .list_workers(&identity(), &selector, 100, None)
        .await
        .expect("tenant worker page");

    // Assert
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].worker_id, "worker-visible");
}

#[tokio::test]
async fn administrative_status_denies_when_authorization_is_denied() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(DenyAdmin),
        None,
        None,
    );

    // Act
    let result = commands.status(&identity(), &AdminSelector::Host).await;

    // Assert
    assert!(matches!(result, Err(CoreError::AuthorizationDenied { .. })));
}

#[tokio::test]
async fn accepted_token_rotation_is_required_audited_and_redacts_token_values() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let accepted_tokens = Arc::new(AcceptedTokens::new("old-token-sentinel").expect("tokens"));
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    )
    .with_accepted_tokens(Arc::clone(&accepted_tokens));
    let now = Utc::now();
    let command = AdminCommand {
        command_id: AdminCommandId::new("rotate-1").expect("command id"),
        expected_revision: Some(0),
        reason: "rotate administrative credential".into(),
        body: AdminCommandBody::SetAcceptedTokens {
            scope: AcceptedTokenScope::Admin,
            current: SecretToken::new("old-token-sentinel"),
            next: Some(SecretToken::new("new-token-sentinel")),
            next_not_after: Some(now + chrono::Duration::minutes(15)),
        },
    };

    // Act
    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;
    let token_status = accepted_tokens.status(Utc::now()).expect("token status");
    let old_is_accepted = accepted_tokens.accepts("old-token-sentinel", Utc::now());
    let new_is_accepted = accepted_tokens.accepts("new-token-sentinel", Utc::now());
    let events = audit.events.lock().await;
    let policies = audit.policies.lock().await;
    let audit_json = serde_json::to_string(&*events).expect("audit json");

    // Assert
    assert!(result.is_ok());
    assert_eq!(token_status.revision, 1);
    assert!(token_status.overlap_active);
    assert!(old_is_accepted && new_is_accepted);
    assert_eq!(events.len(), 2);
    assert!(
        policies
            .iter()
            .all(|policy| *policy == AdminAuditPolicy::Required)
    );
    assert!(!audit_json.contains("old-token-sentinel"));
    assert!(!audit_json.contains("new-token-sentinel"));
}

#[tokio::test]
async fn session_revocation_is_required_audited_and_invalidates_the_broker_session() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let revocations = Arc::new(RevocationList::default());
    let revoker = Arc::new(RecordingSessionRevoker::default());
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    )
    .with_session_revocation(Arc::clone(&revocations), revoker.clone());
    let command = AdminCommand {
        command_id: AdminCommandId::new("revoke-session-1").expect("command id"),
        expected_revision: Some(0),
        reason: "contain compromised worker credentials".into(),
        body: AdminCommandBody::RevokeSession {
            worker_id: "worker-1".into(),
            session_id: "session-secret-sentinel".into(),
        },
    };

    // Act
    let receipt = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await
        .expect("revocation receipt");
    let is_revoked = revocations
        .is_revoked("worker-1", "session-secret-sentinel", Utc::now())
        .expect("revocation lookup");
    let events = audit.events.lock().await;
    let audit_json = serde_json::to_string(&*events).expect("audit JSON");
    let policies = audit.policies.lock().await;

    // Assert
    assert_eq!(receipt.applied_revision, Some(1));
    assert!(is_revoked);
    assert_eq!(
        revoker.0.lock().await.as_slice(),
        &[("worker-1".into(), "session-secret-sentinel".into())]
    );
    assert_eq!(policies.as_slice(), &[AdminAuditPolicy::Required; 2]);
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| {
        event.permission == AuthorizationPermission::CredentialRotate
            && event.actor.subject == "operator-1"
    }));
    assert_eq!(events[0].expected_revision, Some(0));
    assert_eq!(events[1].applied_revision, Some(1));
    assert!(audit_json.contains("revoke-session-1"));
    assert!(!audit_json.contains("session-secret-sentinel"));
}

#[tokio::test]
async fn session_revocation_does_not_apply_when_required_audit_is_down() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let revocations = Arc::new(RevocationList::default());
    let revoker = Arc::new(RecordingSessionRevoker::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(Arc::new(FailingAdminAudit)),
        None,
    )
    .with_session_revocation(Arc::clone(&revocations), revoker.clone());
    let command = AdminCommand {
        command_id: AdminCommandId::new("revoke-session-audit-down").expect("command id"),
        expected_revision: Some(0),
        reason: "contain compromised worker credentials".into(),
        body: AdminCommandBody::RevokeSession {
            worker_id: "worker-1".into(),
            session_id: "session-1".into(),
        },
    };

    // Act
    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::AdminAuditUnavailable)));
    assert_eq!(revocations.revision(), 0);
    assert!(revoker.0.lock().await.is_empty());
}

#[tokio::test]
async fn quarantine_reprocessing_requires_authorized_tenant_scope_and_audit() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let audit = Arc::new(RecordingAdminAudit::default());
    let reprocessor = Arc::new(RecordingQuarantineReprocessor::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    )
    .with_quarantine_reprocessor(reprocessor.clone());
    let command = AdminCommand {
        command_id: AdminCommandId::new("reprocess-audit-1").expect("command id"),
        expected_revision: Some(0),
        reason: "retry after correcting the source schema".into(),
        body: AdminCommandBody::ReprocessQuarantined {
            quarantine_ids: vec!["quarantine-1".into()],
            expected_state: QuarantineState::Quarantined,
        },
    };

    // Act
    let result = commands
        .execute(
            &identity(),
            &AdminSelector::Tenant {
                tenant_id: "org-a".into(),
            },
            command,
        )
        .await;
    let events = audit.events.lock().await;
    let policies = audit.policies.lock().await;
    let requests = reprocessor.0.lock().await;

    // Assert
    assert!(result.is_ok());
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].tenant_id, "org-a");
    assert_eq!(requests[0].actor.subject, "operator-1");
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| {
        event.permission == AuthorizationPermission::IngressReprocess
            && event.selector
                == AdminSelector::Tenant {
                    tenant_id: "org-a".into(),
                }
            && event.actor.subject == "operator-1"
    }));
    assert_eq!(policies.as_slice(), &[AdminAuditPolicy::Required; 2]);
}

#[tokio::test]
async fn quarantine_reprocessing_does_not_run_when_required_audit_is_unavailable() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let reprocessor = Arc::new(RecordingQuarantineReprocessor::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(Arc::new(FailingAdminAudit)),
        None,
    )
    .with_quarantine_reprocessor(reprocessor.clone());
    let command = AdminCommand {
        command_id: AdminCommandId::new("reprocess-audit-down").expect("command id"),
        expected_revision: Some(0),
        reason: "retry after correcting the source schema".into(),
        body: AdminCommandBody::ReprocessQuarantined {
            quarantine_ids: vec!["quarantine-1".into()],
            expected_state: QuarantineState::Quarantined,
        },
    };

    // Act
    let result = commands
        .execute(
            &identity(),
            &AdminSelector::Tenant {
                tenant_id: "org-a".into(),
            },
            command,
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::AdminAuditUnavailable)));
    assert!(reprocessor.0.lock().await.is_empty());
}

#[tokio::test]
async fn quarantine_reprocessing_rejects_reused_command_ids_with_different_content() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let reprocessor = Arc::new(RecordingQuarantineReprocessor::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(Arc::new(RecordingAdminAudit::default())),
        None,
    )
    .with_quarantine_reprocessor(reprocessor.clone());
    let selector = AdminSelector::Tenant {
        tenant_id: "org-a".into(),
    };
    let command = |quarantine_id: &str| AdminCommand {
        command_id: AdminCommandId::new("reprocess-content-conflict").expect("command id"),
        expected_revision: Some(0),
        reason: "retry after correcting the source schema".into(),
        body: AdminCommandBody::ReprocessQuarantined {
            quarantine_ids: vec![quarantine_id.into()],
            expected_state: QuarantineState::Quarantined,
        },
    };

    // Act
    let first = commands
        .execute(&identity(), &selector, command("quarantine-1"))
        .await;
    let conflict = commands
        .execute(&identity(), &selector, command("quarantine-2"))
        .await;

    // Assert
    assert!(first.is_ok());
    assert!(matches!(conflict, Err(CoreError::AdminCommandConflict)));
    assert_eq!(reprocessor.0.lock().await.len(), 1);
}

#[tokio::test]
async fn accepted_token_rotation_keeps_admin_and_engine_windows_separate() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let admin_tokens = Arc::new(AcceptedTokens::new("admin-old-sentinel").expect("admin"));
    let engine_tokens = Arc::new(AcceptedTokens::new("engine-old-sentinel").expect("engine"));
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    )
    .with_accepted_tokens(Arc::clone(&admin_tokens))
    .with_engine_accepted_tokens(Arc::clone(&engine_tokens));
    let command = AdminCommand {
        command_id: AdminCommandId::new("rotate-engine-token").expect("command id"),
        expected_revision: Some(0),
        reason: "rotate engine credential".into(),
        body: AdminCommandBody::SetAcceptedTokens {
            scope: AcceptedTokenScope::Engine,
            current: SecretToken::new("engine-old-sentinel"),
            next: Some(SecretToken::new("engine-new-sentinel")),
            next_not_after: Some(Utc::now() + chrono::Duration::minutes(10)),
        },
    };

    // Act
    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;
    let now = Utc::now();
    let admin_still_accepts_old = admin_tokens.accepts("admin-old-sentinel", now);
    let admin_rejects_engine_new = !admin_tokens.accepts("engine-new-sentinel", now);
    let engine_accepts_both = engine_tokens.accepts("engine-old-sentinel", now)
        && engine_tokens.accepts("engine-new-sentinel", now);
    let admin_status = admin_tokens.status(now).expect("admin token status");
    let engine_status = engine_tokens.status(now).expect("engine token status");
    let audit_json = serde_json::to_string(&*audit.events.lock().await).expect("audit json");

    // Assert
    assert!(result.is_ok());
    assert!(admin_still_accepts_old);
    assert!(admin_rejects_engine_new);
    assert!(engine_accepts_both);
    assert_eq!(admin_status.revision, 0);
    assert_eq!(engine_status.revision, 1);
    assert!(engine_status.overlap_active);
    assert!(engine_status.next_not_after.is_some());
    assert!(!audit_json.contains("engine-old-sentinel"));
    assert!(!audit_json.contains("engine-new-sentinel"));
}

#[tokio::test]
async fn accepted_token_rotation_does_not_apply_when_required_audit_is_unavailable() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let accepted_tokens = Arc::new(AcceptedTokens::new("old-token").expect("tokens"));
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    )
    .with_accepted_tokens(Arc::clone(&accepted_tokens));
    let command = AdminCommand {
        command_id: AdminCommandId::new("rotate-2").expect("command id"),
        expected_revision: Some(0),
        reason: "rotate administrative credential".into(),
        body: AdminCommandBody::SetAcceptedTokens {
            scope: AcceptedTokenScope::Admin,
            current: SecretToken::new("old-token"),
            next: Some(SecretToken::new("new-token")),
            next_not_after: Some(Utc::now() + chrono::Duration::minutes(15)),
        },
    };

    // Act
    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;
    let old_is_accepted = accepted_tokens.accepts("old-token", Utc::now());
    let new_is_rejected = !accepted_tokens.accepts("new-token", Utc::now());

    // Assert
    assert!(matches!(result, Err(CoreError::AdminAuditUnavailable)));
    assert!(old_is_accepted);
    assert!(new_is_rejected);
}

#[tokio::test]
async fn egress_policy_does_not_apply_when_required_audit_is_unavailable() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let egress = Arc::new(RecordingEgressControl::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(Arc::new(FailingAdminAudit)),
        None,
    )
    .with_egress_control(egress.clone());
    let sentinel = "secret-policy-sentinel.example";
    let policy = serde_json::json!({
        "allowedOrigins": [{"scheme": "https", "host": sentinel}]
    });
    let command = AdminCommand {
        command_id: AdminCommandId::new("apply-egress-audit-down").expect("command id"),
        expected_revision: Some(0),
        reason: "restrict outbound destinations".into(),
        body: AdminCommandBody::ApplyEgressPolicy {
            policy: RedactedAdminValue::new(policy),
        },
    };
    let command_debug = format!("{command:?}");

    // Act
    let error = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await
        .expect_err("required audit failure must reject the mutation");
    let error_message = error.to_string();

    // Assert
    assert!(matches!(error, CoreError::AdminAuditUnavailable));
    assert!(command_debug.contains("[REDACTED]"));
    assert!(!command_debug.contains(sentinel));
    assert!(!error_message.contains(sentinel));
    assert!(egress.0.lock().await.is_empty());
}

#[tokio::test]
async fn egress_policy_audit_records_metadata_without_policy_values() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let egress = Arc::new(RecordingEgressControl::default());
    let audit = Arc::new(RecordingAdminAudit::default());
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        Some(audit.clone()),
        None,
    )
    .with_egress_control(egress.clone());
    let sentinel = "secret-policy-sentinel.example";
    let command = AdminCommand {
        command_id: AdminCommandId::new("apply-egress-redaction").expect("command id"),
        expected_revision: Some(0),
        reason: "restrict outbound destinations".into(),
        body: AdminCommandBody::ApplyEgressPolicy {
            policy: RedactedAdminValue::new(serde_json::json!({
                "allowedOrigins": [{"scheme": "https", "host": sentinel}]
            })),
        },
    };
    let command_debug = format!("{command:?}");

    // Act
    let receipt = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await
        .expect("egress policy receipt");
    let events = audit.events.lock().await;
    let audit_json = serde_json::to_string(&*events).expect("audit JSON");
    let policies = audit.policies.lock().await;

    // Assert
    assert_eq!(receipt.applied_revision, Some(1));
    assert_eq!(egress.0.lock().await.len(), 1);
    assert_eq!(policies.as_slice(), &[AdminAuditPolicy::Required; 2]);
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| {
        event.permission == AuthorizationPermission::EgressControl
            && event.actor.subject == "operator-1"
    }));
    assert_eq!(events[0].expected_revision, Some(0));
    assert_eq!(events[1].applied_revision, Some(1));
    assert!(command_debug.contains("[REDACTED]"));
    assert!(!command_debug.contains(sentinel));
    assert!(audit_json.contains("apply-egress-redaction"));
    assert!(!audit_json.contains(sentinel));
}

#[tokio::test]
async fn administrative_mutation_rejects_a_host_without_active_membership() {
    // Arrange
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        None,
    );
    let command = AdminCommand {
        command_id: AdminCommandId::new("pause-1").expect("command id"),
        expected_revision: Some(0),
        reason: "maintenance".into(),
        body: AdminCommandBody::PauseAdmission {
            max_duration_ms: None,
        },
    };

    // Act
    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::AdminUnavailable)));
}

#[tokio::test]
async fn durable_command_conflicts_never_fall_back_to_volatile_execution() {
    let runtime = FlektorRuntime::in_memory().expect("runtime");
    let commands = HostAdminCommands::new(
        Arc::new(RwLock::new(runtime)),
        Arc::new(AllowAdmin),
        None,
        Some(Arc::new(ConflictingAdminStore)),
    );
    let command = AdminCommand {
        command_id: AdminCommandId::new("pause-2").expect("command id"),
        expected_revision: Some(0),
        reason: "maintenance".into(),
        body: AdminCommandBody::PauseAdmission {
            max_duration_ms: None,
        },
    };

    let result = commands
        .execute(&identity(), &AdminSelector::Host, command)
        .await;

    assert!(matches!(result, Err(CoreError::AdminCommandConflict)));
}
