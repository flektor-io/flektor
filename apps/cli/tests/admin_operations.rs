use std::env::temp_dir as EnvTempDir;
use std::fs::remove_file as FsRemoveFile;
use std::fs::write as FsWrite;
use std::io::Result as IoResult;
use std::path::PathBuf as PathPathBuf;
use tokio::task::JoinHandle as TaskJoinHandle;
use tonic::transport::Error as TransportError;
mod support;
use support::TestExpect;

use std::sync::{Arc, Mutex, PoisonError};

use clap::Parser;
use flektor_app_cli::operations::{Cli, execute_with_color};
use flektor_host::protocol_impl::flektor_admin_v1 as pb;
use flektor_host::protocol_impl::flektor_admin_v1::host_admin_service_server::{
    HostAdminService, HostAdminServiceServer,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};
use uuid::Uuid;

fn versioned_data(output: &str) -> serde_json::Value {
    let envelope: serde_json::Value = serde_json::from_str(output).test_expect("versioned JSON");
    envelope.get("data").cloned().unwrap_or(envelope)
}

#[derive(Clone, Default)]
struct FixtureHostAdmin {
    token: Arc<Mutex<String>>,
    pause_request: Arc<Mutex<Option<pb::PauseAdmissionRequest>>>,
    resume_request: Arc<Mutex<Option<pb::ResumeAdmissionRequest>>>,
    drain_request: Arc<Mutex<Option<pb::DrainHostRequest>>>,
    move_workflow_tag_request: Arc<Mutex<Option<pb::MoveWorkflowTagRequest>>>,
    disable_workflow_version_request: Arc<Mutex<Option<pb::DisableWorkflowVersionRequest>>>,
    enable_workflow_version_request: Arc<Mutex<Option<pb::EnableWorkflowVersionRequest>>>,
    list_workflow_versions_request: Arc<Mutex<Option<pb::ListWorkflowVersionsRequest>>>,
    list_workers_request: Arc<Mutex<Option<pb::ListWorkersRequest>>>,
    apply_config_request: Arc<Mutex<Option<pb::ApplyConfigRequest>>>,
    rollback_config_request: Arc<Mutex<Option<pb::RollbackConfigRequest>>>,
    apply_egress_policy_request: Arc<Mutex<Option<pb::ApplyEgressPolicyRequest>>>,
    get_tenant_egress_policy_request: Arc<Mutex<Option<pb::GetTenantEgressPolicyRequest>>>,
    get_tenant_operator_allow_set_request: Arc<Mutex<Option<pb::GetTenantOperatorAllowSetRequest>>>,
    set_tenant_operator_allow_set_request: Arc<Mutex<Option<pb::SetTenantOperatorAllowSetRequest>>>,
    reprocess_quarantined_request: Arc<Mutex<Option<pb::ReprocessQuarantinedRequest>>>,
    list_deployments_request: Arc<Mutex<Option<pb::ListDeploymentsRequest>>>,
    get_deployment_request: Arc<Mutex<Option<pb::GetDeploymentRequest>>>,
    set_rollout_policy_request: Arc<Mutex<Option<pb::SetRolloutPolicyRequest>>>,
    set_build_state_request: Arc<Mutex<Option<pb::SetBuildStateRequest>>>,
}

impl FixtureHostAdmin {
    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let token = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        *self.token.lock().unwrap_or_else(PoisonError::into_inner) = token.into();
        if token == "Bearer admin-secret" {
            Ok(())
        } else {
            Err(Status::unauthenticated("admin token required"))
        }
    }
}

#[tonic::async_trait]
impl HostAdminService for FixtureHostAdmin {
    async fn get_admin_status(
        &self,
        request: Request<pb::GetAdminStatusRequest>,
    ) -> Result<Response<pb::AdminStatus>, Status> {
        self.authorize(&request)?;
        Ok(Response::new(pb::AdminStatus {
            admission_paused: true,
            admission_revision: 8,
            in_flight: 2,
            membership_active: true,
            accepted_tokens_revision: 0,
            token_overlap_active: false,
            next_token_not_after_unix_ms: None,
            engine_accepted_tokens_revision: 0,
            engine_token_overlap_active: false,
            engine_next_token_not_after_unix_ms: None,
            session_revocations_revision: 0,
            egress_policy_revision: 0,
            tenant_egress_policy_revision: 0,
            tenant_operator_allow_set_revision: 0,
            deployment_builds: Vec::new(),
        }))
    }

    async fn pause_admission(
        &self,
        request: Request<pb::PauseAdmissionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        *self
            .pause_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn resume_admission(
        &self,
        request: Request<pb::ResumeAdmissionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        *self
            .resume_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn drain_host(
        &self,
        request: Request<pb::DrainHostRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        *self
            .drain_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn get_admin_receipt(
        &self,
        request: Request<pb::GetAdminReceiptRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        Ok(Response::new(receipt(request.command_id, request.scope)))
    }

    async fn move_workflow_tag(
        &self,
        request: Request<pb::MoveWorkflowTagRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .move_workflow_tag_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn disable_workflow_version(
        &self,
        request: Request<pb::DisableWorkflowVersionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .disable_workflow_version_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn enable_workflow_version(
        &self,
        request: Request<pb::EnableWorkflowVersionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .enable_workflow_version_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn list_workflow_versions(
        &self,
        request: Request<pb::ListWorkflowVersionsRequest>,
    ) -> Result<Response<pb::ListWorkflowVersionsResponse>, Status> {
        self.authorize(&request)?;
        *self
            .list_workflow_versions_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::ListWorkflowVersionsResponse {
            items: vec![pb::WorkflowVersionSummary {
                version: "1.2.3".into(),
                status: pb::WorkflowVersionStatus::Active as i32,
                tags: vec!["production".into()],
                active_executions: 2,
                disabled_reason: None,
                disabled_actor: None,
                disabled_at: None,
            }],
            next_after: Some("1.2.3".into()),
            active_counts_approximate: false,
            revision: 4,
        }))
    }

    async fn list_workers(
        &self,
        request: Request<pb::ListWorkersRequest>,
    ) -> Result<Response<pb::ListWorkersResponse>, Status> {
        self.authorize(&request)?;
        *self
            .list_workers_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::ListWorkersResponse {
            items: vec![pb::WorkerSummary {
                worker_id: "worker-1".into(),
                generation: 4,
                build_id: "build-2026-10".into(),
                draining: false,
                available_slots: 3,
                active_leases: 1,
                capabilities: vec!["durable-activation".into()],
                protocol_range: ">=1.0,<2.0".into(),
                last_seen: "2026-10-19T12:00:00Z".into(),
            }],
            next_page_token: "next-page".into(),
            deployment_builds: Vec::new(),
        }))
    }

    async fn get_deployment(
        &self,
        request: Request<pb::GetDeploymentRequest>,
    ) -> Result<Response<pb::DeploymentBuildsResponse>, Status> {
        self.authorize(&request)?;
        *self
            .get_deployment_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::DeploymentBuildsResponse {
            builds: Vec::new(),
            next_page_token: String::new(),
        }))
    }

    async fn list_deployments(
        &self,
        request: Request<pb::ListDeploymentsRequest>,
    ) -> Result<Response<pb::DeploymentBuildsResponse>, Status> {
        self.authorize(&request)?;
        *self
            .list_deployments_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::DeploymentBuildsResponse {
            builds: Vec::new(),
            next_page_token: "next-deployment".into(),
        }))
    }

    async fn set_rollout_policy(
        &self,
        request: Request<pb::SetRolloutPolicyRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .set_rollout_policy_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn set_build_state(
        &self,
        request: Request<pb::SetBuildStateRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .set_build_state_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn get_workflow_tag_history(
        &self,
        request: Request<pb::GetWorkflowTagHistoryRequest>,
    ) -> Result<Response<pb::WorkflowTagHistory>, Status> {
        self.authorize(&request)?;
        Ok(Response::new(pb::WorkflowTagHistory { entries: vec![] }))
    }

    async fn apply_config(
        &self,
        request: Request<pb::ApplyConfigRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .apply_config_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        let mut receipt = receipt(command_id, request.scope);
        receipt.rejection = Some(pb::AdminConfigRejection {
            code: "INVALID".into(),
            keys: vec!["limits.documentBytes".into()],
        });
        receipt.state = pb::AdminCommandState::Rejected as i32;
        receipt.applied_revision = None;
        Ok(Response::new(receipt))
    }

    async fn rollback_config(
        &self,
        request: Request<pb::RollbackConfigRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .rollback_config_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn set_accepted_tokens(
        &self,
        request: Request<pb::SetAcceptedTokensRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn revoke_session(
        &self,
        request: Request<pb::RevokeSessionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn apply_egress_policy(
        &self,
        request: Request<pb::ApplyEgressPolicyRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .apply_egress_policy_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn get_tenant_egress_policy(
        &self,
        request: Request<pb::GetTenantEgressPolicyRequest>,
    ) -> Result<Response<pb::TenantEgressPolicyStatus>, Status> {
        self.authorize(&request)?;
        *self
            .get_tenant_egress_policy_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::TenantEgressPolicyStatus {
            revision: 4,
            policy: Some(pb::EgressPolicy {
                deny_by_default: true,
                ..Default::default()
            }),
            inherits_host_default: false,
        }))
    }

    async fn get_tenant_operator_allow_set(
        &self,
        request: Request<pb::GetTenantOperatorAllowSetRequest>,
    ) -> Result<Response<pb::TenantOperatorAllowSet>, Status> {
        self.authorize(&request)?;
        *self
            .get_tenant_operator_allow_set_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.into_inner());
        Ok(Response::new(pb::TenantOperatorAllowSet {
            revision: 2,
            operators: vec![pb::TenantOperatorGrant {
                kind: "FLEKTOR.HTTP:REQUEST".into(),
                package_id: Some("flektor.http".into()),
            }],
            inherits_host_default: false,
        }))
    }

    async fn set_tenant_operator_allow_set(
        &self,
        request: Request<pb::SetTenantOperatorAllowSetRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .set_tenant_operator_allow_set_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .map_or_else(String::new, |command| command.command_id);
        Ok(Response::new(receipt(command_id, request.scope)))
    }

    async fn set_tenant_quota(
        &self,
        request: Request<pb::SetTenantQuotaRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        Err(Status::unimplemented("tenant quota fixture"))
    }

    async fn get_tenant_usage(
        &self,
        request: Request<pb::GetTenantUsageRequest>,
    ) -> Result<Response<pb::TenantUsage>, Status> {
        self.authorize(&request)?;
        Err(Status::unimplemented("tenant usage fixture"))
    }

    async fn preview_organization_offboarding(
        &self,
        request: Request<pb::PreviewOrganizationOffboardingRequest>,
    ) -> Result<Response<pb::TenantOffboardingPreview>, Status> {
        self.authorize(&request)?;
        Err(Status::unimplemented("offboarding preview fixture"))
    }

    async fn offboard_organization(
        &self,
        request: Request<pb::OffboardOrganizationRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        Err(Status::unimplemented("offboarding fixture"))
    }

    async fn get_organization_offboarding_receipt(
        &self,
        request: Request<pb::GetOrganizationOffboardingReceiptRequest>,
    ) -> Result<Response<pb::TenantOffboardingReceipt>, Status> {
        self.authorize(&request)?;
        Err(Status::unimplemented("offboarding receipt fixture"))
    }

    async fn reprocess_quarantined(
        &self,
        request: Request<pb::ReprocessQuarantinedRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        *self
            .reprocess_quarantined_request
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(request.clone());
        let command_id = request
            .command
            .as_ref()
            .map_or_else(String::new, |command| command.command_id.clone());
        Ok(Response::new(receipt(command_id, request.scope)))
    }
}

fn receipt(command_id: String, scope: Option<pb::HostAdminScope>) -> pb::AdminReceipt {
    pb::AdminReceipt {
        scope,
        command_id,
        fingerprint: "sha256:fingerprint".into(),
        state: pb::AdminCommandState::Applied as i32,
        expected_revision: Some(7),
        applied_revision: Some(8),
        actor_subject: "operator-1".into(),
        actor_kind: "user".into(),
        durable: true,
        rejection: None,
        pending_restart_paths: Vec::new(),
    }
}

async fn start_server() -> IoResult<(
    String,
    FixtureHostAdmin,
    TaskJoinHandle<Result<(), TransportError>>,
)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let fixture = FixtureHostAdmin::default();
    let task = tokio::spawn(
        Server::builder()
            .add_service(HostAdminServiceServer::new(fixture.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    Ok((format!("http://{address}"), fixture, task))
}

#[tokio::test]
async fn host_status_uses_the_dedicated_admin_endpoint_and_token() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--endpoint",
        "http://127.0.0.1:50051",
        "--token",
        "execution-secret",
        "--output",
        "json",
        "host",
        "status",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
    ])
    .test_expect("parse host admin status");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("host admin status");
    let status = versioned_data(&output);

    // Assert
    assert_eq!(status["admissionPaused"], true);
    assert_eq!(status["admissionRevision"], 8);
    assert_eq!(
        *fixture.token.lock().unwrap_or_else(PoisonError::into_inner),
        "Bearer admin-secret"
    );
    server.abort();
}

#[tokio::test]
async fn host_operator_commands_set_and_read_tenant_package_grants() {
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let operators_file =
        temporary_json_file(r#"[{"kind":"FLEKTOR.HTTP:REQUEST","packageId":"flektor.http"}]"#);
    let operators_path = operators_file.to_str().test_expect("operators file path");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--output",
        "json",
        "host",
        "operators",
        "allow",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization",
        "acme",
        "--operators-file",
        operators_path,
        "--expected-revision",
        "3",
        "--reason",
        "limit tenant operators",
        "--command-id",
        "tenant-operators-1",
    ])
    .test_expect("parse tenant operator update");

    let output = execute_with_color(cli, false)
        .await
        .test_expect("set tenant operator allow-set");
    let receipt = versioned_data(&output);
    assert_eq!(receipt["commandId"], "tenant-operators-1");
    let request = fixture
        .set_tenant_operator_allow_set_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("tenant operator update request");
    assert_eq!(request.operators.len(), 1);
    assert_eq!(request.operators[0].kind, "FLEKTOR.HTTP:REQUEST");
    assert_eq!(
        request.operators[0].package_id.as_deref(),
        Some("flektor.http")
    );
    let metadata = request
        .command
        .test_expect("tenant operator command metadata");
    assert_eq!(metadata.expected_revision, Some(3));
    assert_eq!(metadata.reason, "limit tenant operators");
    match request
        .scope
        .test_expect("tenant operator scope")
        .selector
        .test_expect("tenant operator selector")
    {
        pb::host_admin_scope::Selector::Tenant(scope) => assert_eq!(scope.tenant_id, "acme"),
        _ => panic!("expected tenant selector"),
    }

    let cli = Cli::try_parse_from([
        "flektorctl",
        "--output",
        "json",
        "host",
        "operators",
        "list",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization",
        "acme",
    ])
    .test_expect("parse tenant operator read");
    let output = execute_with_color(cli, false)
        .await
        .test_expect("read tenant operator allow-set");
    let allow_set = versioned_data(&output);
    assert_eq!(allow_set["revision"], 2);
    assert_eq!(allow_set["operators"][0]["packageId"], "flektor.http");
    server.abort();
}

#[tokio::test]
async fn host_egress_commands_read_and_apply_tenant_policy() {
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--output",
        "json",
        "host",
        "egress",
        "get",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization",
        "acme",
    ])
    .test_expect("parse tenant egress read");
    let output = execute_with_color(cli, false)
        .await
        .test_expect("read tenant egress policy");
    let status = versioned_data(&output);
    assert_eq!(status["revision"], 4);
    assert_eq!(status["policy"]["denyByDefault"], true);
    let read_request = fixture
        .get_tenant_egress_policy_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("tenant egress read request");
    match read_request
        .scope
        .test_expect("tenant egress scope")
        .selector
        .test_expect("tenant egress selector")
    {
        pb::host_admin_scope::Selector::Tenant(scope) => assert_eq!(scope.tenant_id, "acme"),
        _ => panic!("expected tenant selector"),
    }

    let policy_file = temporary_json_file(
        r#"{"denyByDefault":true,"allowedOrigins":[{"scheme":"https","host":"api.acme.example"}]}"#,
    );
    let policy_path = policy_file.to_str().test_expect("policy file path");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--output",
        "json",
        "host",
        "egress",
        "apply",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization",
        "acme",
        "--policy-file",
        policy_path,
        "--reason",
        "restrict tenant egress",
        "--command-id",
        "tenant-egress-1",
    ])
    .test_expect("parse tenant egress update");
    let output = execute_with_color(cli, false)
        .await
        .test_expect("apply tenant egress policy");
    assert_eq!(versioned_data(&output)["commandId"], "tenant-egress-1");
    let request = fixture
        .apply_egress_policy_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("tenant egress update request");
    assert!(request.policy.test_expect("egress policy").deny_by_default);
    let metadata = request.command.test_expect("egress command metadata");
    assert_eq!(metadata.expected_revision, Some(4));
    assert_eq!(metadata.reason, "restrict tenant egress");
    server.abort();
}

fn temporary_json_file(contents: &str) -> PathPathBuf {
    let path = EnvTempDir().join(format!("flektor-admin-{}.json", Uuid::new_v4()));
    FsWrite(&path, contents).test_expect("write temporary JSON");
    path
}

#[tokio::test]
async fn host_ingress_reprocess_forwards_tenant_scope_and_expected_state() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "org-a",
        "--output",
        "json",
        "host",
        "ingress",
        "reprocess-quarantined",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--tenant-id",
        "org-a",
        "--quarantine-id",
        "quarantine-1",
        "--quarantine-id",
        "quarantine-2",
        "--expected-state",
        "failed",
        "--expected-revision",
        "5",
        "--reason",
        "retry after source fix",
        "--command-id",
        "reprocess-1",
    ])
    .test_expect("parse quarantine reprocess command");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("reprocess quarantined ingress");
    let receipt = versioned_data(&output);

    // Assert
    assert_eq!(receipt["commandId"], "reprocess-1");
    let request = fixture
        .reprocess_quarantined_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("reprocess request");
    assert_eq!(request.quarantine_ids, ["quarantine-1", "quarantine-2"]);
    assert_eq!(request.expected_state, pb::QuarantineState::Failed as i32);
    match request
        .scope
        .test_expect("tenant scope")
        .selector
        .test_expect("scope selector")
    {
        pb::host_admin_scope::Selector::Tenant(scope) => assert_eq!(scope.tenant_id, "org-a"),
        _ => panic!("expected tenant scope"),
    }
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.command_id, "reprocess-1");
    assert_eq!(command.expected_revision, Some(5));
    assert_eq!(command.reason, "retry after source fix");
    assert_eq!(
        *fixture.token.lock().unwrap_or_else(PoisonError::into_inner),
        "Bearer admin-secret"
    );
    server.abort();
}

#[tokio::test]
async fn host_pause_forwards_the_admin_command_and_returns_its_receipt() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--endpoint",
        "http://127.0.0.1:50051",
        "--token",
        "execution-secret",
        "--output",
        "json",
        "host",
        "pause",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "pause-1",
        "--expected-revision",
        "7",
        "--reason",
        "deployment",
    ])
    .test_expect("parse host admin pause");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("host admin pause");
    let receipt = versioned_data(&output);

    // Assert
    assert_eq!(receipt["commandId"], "pause-1");
    assert_eq!(receipt["receipt"]["state"], "ADMIN_COMMAND_STATE_APPLIED");
    assert_eq!(receipt["scope"]["kind"], "host");
    assert_eq!(receipt["principal"]["subject"], "operator-1");
    assert_eq!(receipt["principal"]["kind"], "user");
    assert_eq!(receipt["expectedRevision"], 7);
    assert_eq!(receipt["receipt"]["actor"]["subject"], "operator-1");
    assert!(!output.contains("admin-secret"));
    assert!(!output.contains("execution-secret"));
    let request = fixture
        .pause_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("pause request");
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.reason, "deployment");
    assert_eq!(command.expected_revision, Some(7));
    assert_eq!(
        *fixture.token.lock().unwrap_or_else(PoisonError::into_inner),
        "Bearer admin-secret"
    );
    server.abort();
}

#[tokio::test]
async fn host_resume_forwards_command_metadata() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "host",
        "resume",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "resume-1",
        "--expected-revision",
        "12",
        "--reason",
        "operator-request",
    ])
    .test_expect("parse host admin resume");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("host admin resume");

    // Assert
    let receipt = versioned_data(&output);
    assert_eq!(receipt["commandId"], "resume-1");
    let request = fixture
        .resume_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("resume request");
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.reason, "operator-request");
    assert_eq!(command.expected_revision, Some(12));
    server.abort();
}

#[tokio::test]
async fn host_drain_forwards_its_deadline_and_command_metadata() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "host",
        "drain",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "drain-1",
        "--expected-revision",
        "12",
        "--reason",
        "operator-request",
        "--deadline-ms",
        "5000",
    ])
    .test_expect("parse host admin drain");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("host admin drain");

    // Assert
    let receipt = versioned_data(&output);
    assert_eq!(receipt["commandId"], "drain-1");
    let request = fixture
        .drain_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("drain request");
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.reason, "operator-request");
    assert_eq!(command.expected_revision, Some(12));
    assert_eq!(request.deadline_ms, 5000);
    server.abort();
}

#[tokio::test]
async fn workflow_tag_moves_a_workflow_tag_with_revision_and_tenant_scope() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--output",
        "json",
        "--organization",
        "acme",
        "--project",
        "shop",
        "--environment",
        "prod",
        "workflow",
        "tag",
        "orders",
        "production",
        "--to",
        "1.2.3",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "release-7",
        "--expected-revision",
        "9",
        "--reason",
        "release promotion",
    ])
    .test_expect("parse workflow tag");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("move workflow tag");
    let receipt = versioned_data(&output);

    // Assert
    assert_eq!(receipt["commandId"], "release-7");
    let request = fixture
        .move_workflow_tag_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("workflow tag request");
    assert_eq!(request.tag, "production");
    assert_eq!(request.target_version, "1.2.3");
    assert_eq!(
        request
            .command
            .test_expect("command metadata")
            .expected_revision,
        Some(9)
    );
    match request
        .scope
        .test_expect("workflow scope")
        .selector
        .test_expect("selector")
    {
        pb::host_admin_scope::Selector::Workflow(scope) => {
            assert_eq!(scope.organization_id, "acme");
            assert_eq!(scope.namespace, "shop");
            assert_eq!(scope.environment, "prod");
            assert_eq!(scope.workflow_id, "orders");
        }
        _ => panic!("expected a workflow scope"),
    }
    server.abort();
}

#[tokio::test]
async fn workflow_disable_and_enable_forward_typed_version_commands() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let disable = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "workflow",
        "disable",
        "orders",
        "1.2.3",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "disable-1",
        "--expected-revision",
        "4",
        "--reason",
        "incident containment",
    ])
    .test_expect("parse workflow disable");

    // Act
    execute_with_color(disable, false)
        .await
        .test_expect("disable workflow version");
    let enable = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "workflow",
        "enable",
        "orders",
        "1.2.3",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "enable-1",
        "--expected-revision",
        "5",
        "--reason",
        "recovery verified",
    ])
    .test_expect("parse workflow enable");
    execute_with_color(enable, false)
        .await
        .test_expect("enable workflow version");

    // Assert
    let disabled = fixture
        .disable_workflow_version_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("disable request");
    assert_eq!(disabled.version, "1.2.3");
    assert_eq!(
        disabled.command.test_expect("disable command").command_id,
        "disable-1"
    );
    let enabled = fixture
        .enable_workflow_version_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("enable request");
    assert_eq!(enabled.version, "1.2.3");
    assert_eq!(
        enabled.command.test_expect("enable command").command_id,
        "enable-1"
    );
    server.abort();
}

#[tokio::test]
async fn workflow_versions_returns_typed_page_metadata() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "workflow",
        "versions",
        "orders",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--after",
        "1.0.0",
        "--limit",
        "10",
    ])
    .test_expect("parse workflow versions");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("list workflow versions");
    let versions = versioned_data(&output);

    // Assert
    assert_eq!(versions["items"][0]["version"], "1.2.3");
    assert_eq!(
        versions["items"][0]["status"],
        "WORKFLOW_VERSION_STATUS_ACTIVE"
    );
    assert_eq!(versions["items"][0]["tags"][0], "production");
    assert_eq!(versions["nextAfter"], "1.2.3");
    assert_eq!(versions["revision"], 4);
    let request = fixture
        .list_workflow_versions_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("workflow versions request");
    assert_eq!(request.after_version.as_deref(), Some("1.0.0"));
    assert_eq!(request.limit, 10);
    server.abort();
}

#[tokio::test]
async fn worker_list_returns_a_typed_page_and_forwards_pagination() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "worker",
        "list",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--page-size",
        "25",
        "--page-token",
        "cursor-1",
    ])
    .test_expect("parse worker list");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("list workers");
    let workers = versioned_data(&output);

    // Assert
    assert_eq!(workers["items"][0]["workerId"], "worker-1");
    assert_eq!(workers["items"][0]["availableSlots"], 3);
    assert_eq!(workers["items"][0]["activeLeases"], 1);
    assert_eq!(workers["nextPageToken"], "next-page");
    let request = fixture
        .list_workers_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("list workers request");
    assert_eq!(request.page_size, 25);
    assert_eq!(request.page_token, "cursor-1");
    server.abort();
}

#[tokio::test]
async fn deployment_list_forwards_the_product_scope_page_size_and_cursor() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "org-1",
        "--output",
        "json",
        "host",
        "deployment",
        "list",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization-id",
        "org-1",
        "--project-id",
        "project-1",
        "--environment",
        "production",
        "--limit",
        "25",
        "--page-token",
        "deployment-cursor-1",
    ])
    .test_expect("parse deployment list");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("list deployment builds");
    let builds = versioned_data(&output);

    // Assert
    assert_eq!(builds["builds"], serde_json::json!([]));
    assert_eq!(builds["nextPageToken"], "next-deployment");
    let request = fixture
        .list_deployments_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("list deployments request");
    let scope = request.product_scope.test_expect("product scope");
    assert_eq!(scope.organization_id, "org-1");
    assert_eq!(scope.project_id, "project-1");
    assert_eq!(scope.environment, "production");
    assert_eq!(request.limit, 25);
    assert_eq!(request.page_token, "deployment-cursor-1");
    server.abort();
}

#[tokio::test]
async fn deployment_get_forwards_the_product_scope_and_deployment_id() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "org-1",
        "--output",
        "json",
        "host",
        "deployment",
        "get",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--organization-id",
        "org-1",
        "--project-id",
        "project-1",
        "--environment",
        "production",
        "--deployment",
        "orders",
    ])
    .test_expect("parse deployment get");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("get deployment builds");

    // Assert
    assert_eq!(versioned_data(&output)["builds"], serde_json::json!([]));
    let request = fixture
        .get_deployment_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("get deployment request");
    let scope = request.product_scope.test_expect("product scope");
    assert_eq!(scope.organization_id, "org-1");
    assert_eq!(scope.project_id, "project-1");
    assert_eq!(scope.environment, "production");
    assert_eq!(request.deployment, "orders");
    server.abort();
}

#[tokio::test]
async fn deployment_set_rollout_forwards_scope_policy_and_receipt_metadata() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let policy_file = EnvTempDir().join(format!("flektor-rollout-{}.json", Uuid::new_v4()));
    FsWrite(&policy_file, r#"{"strategy":"canary","percent":25}"#)
        .test_expect("write rollout policy");
    let policy_path = policy_file.to_str().test_expect("utf-8 path");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "org-1",
        "--output",
        "json",
        "host",
        "deployment",
        "set-rollout",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "orders-rollout-1",
        "--expected-revision",
        "7",
        "--reason",
        "promote canary",
        "--organization-id",
        "org-1",
        "--project-id",
        "project-1",
        "--environment",
        "production",
        "--workflow-id",
        "orders",
        "--policy-file",
        policy_path,
    ])
    .test_expect("parse rollout mutation");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("set rollout policy");

    // Assert
    let receipt = versioned_data(&output);
    assert_eq!(receipt["commandId"], "orders-rollout-1");
    assert_eq!(receipt["scope"]["kind"], "deploymentProduct");
    assert_eq!(receipt["principal"]["subject"], "operator-1");
    assert_eq!(receipt["expectedRevision"], 7);
    let request = fixture
        .set_rollout_policy_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("set rollout policy request");
    assert_eq!(request.workflow_id, "orders");
    assert!(
        request
            .policy
            .test_expect("policy")
            .fields
            .contains_key("percent")
    );
    let scope = request.product_scope.test_expect("product scope");
    assert_eq!(scope.organization_id, "org-1");
    assert_eq!(scope.project_id, "project-1");
    assert_eq!(scope.environment, "production");
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.command_id, "orders-rollout-1");
    assert_eq!(command.expected_revision, Some(7));
    assert_eq!(command.reason, "promote canary");
    server.abort();
    FsRemoveFile(policy_file).test_expect("remove rollout policy");
}

#[tokio::test]
async fn deployment_set_state_forwards_scope_and_command_metadata() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "org-1",
        "--output",
        "json",
        "host",
        "deployment",
        "set-state",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "orders-drain-1",
        "--expected-revision",
        "7",
        "--reason",
        "replace worker build",
        "--organization-id",
        "org-1",
        "--project-id",
        "project-1",
        "--environment",
        "production",
        "--deployment",
        "orders",
        "--build-id",
        "build-2026-10",
        "--state",
        "draining",
    ])
    .test_expect("parse deployment state mutation");

    // Act
    let output = execute_with_color(cli, false)
        .await
        .test_expect("set deployment build state");
    let receipt = versioned_data(&output);

    // Assert
    assert_eq!(receipt["commandId"], "orders-drain-1");
    assert_eq!(receipt["receipt"]["state"], "ADMIN_COMMAND_STATE_APPLIED");
    let request = fixture
        .set_build_state_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("set build state request");
    assert_eq!(request.deployment, "orders");
    assert_eq!(request.build_id, "build-2026-10");
    assert_eq!(request.state, "draining");
    let scope = request.product_scope.test_expect("product scope");
    assert_eq!(scope.organization_id, "org-1");
    assert_eq!(scope.project_id, "project-1");
    assert_eq!(scope.environment, "production");
    let command = request.command.test_expect("command metadata");
    assert_eq!(command.command_id, "orders-drain-1");
    assert_eq!(command.expected_revision, Some(7));
    assert_eq!(command.reason, "replace worker build");
    assert_eq!(
        *fixture.token.lock().unwrap_or_else(PoisonError::into_inner),
        "Bearer admin-secret"
    );
    server.abort();
}

#[tokio::test]
async fn host_config_apply_and_rollback_forward_typed_commands() {
    // Arrange
    let (admin_endpoint, fixture, server) =
        start_server().await.test_expect("bind admin test service");
    let snapshot_file = EnvTempDir().join(format!(
        "flektor-runtime-config-{}.json",
        uuid::Uuid::new_v4()
    ));
    FsWrite(
        &snapshot_file,
        r#"{"schemaVersion":1,"revision":"config-2","values":{"telemetry":{"spans":{"enabled":true}}}}"#,
    )
    .test_expect("write snapshot fixture");
    let apply_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "host",
        "config",
        "apply",
        snapshot_file.to_str().test_expect("snapshot path"),
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "config-apply-1",
        "--expected-revision",
        "4",
        "--reason",
        "runtime tuning",
    ])
    .test_expect("parse config apply");

    // Act
    let apply_output = execute_with_color(apply_cli, false)
        .await
        .test_expect("apply config");
    let apply_receipt = versioned_data(&apply_output);
    let rollback_cli = Cli::try_parse_from([
        "flektorctl",
        "--organization",
        "acme",
        "--output",
        "json",
        "host",
        "config",
        "rollback",
        "config-1",
        "--admin-endpoint",
        &admin_endpoint,
        "--admin-token",
        "admin-secret",
        "--command-id",
        "config-rollback-1",
        "--expected-revision",
        "5",
        "--reason",
        "restore prior config",
    ])
    .test_expect("parse config rollback");
    let rollback_output = execute_with_color(rollback_cli, false)
        .await
        .test_expect("rollback config");
    let rollback_receipt = versioned_data(&rollback_output);

    // Assert
    assert_eq!(
        apply_receipt["receipt"]["state"],
        "ADMIN_COMMAND_STATE_REJECTED"
    );
    assert_eq!(apply_receipt["receipt"]["rejection"]["code"], "INVALID");
    assert_eq!(
        apply_receipt["receipt"]["rejection"]["keys"][0],
        "limits.documentBytes"
    );
    let apply_request = fixture
        .apply_config_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("apply request");
    assert_eq!(
        apply_request
            .snapshot
            .as_ref()
            .test_expect("snapshot")
            .revision,
        "config-2"
    );
    assert_eq!(
        apply_request
            .command
            .as_ref()
            .test_expect("metadata")
            .expected_revision,
        Some(4)
    );
    assert_eq!(
        rollback_receipt["receipt"]["state"],
        "ADMIN_COMMAND_STATE_APPLIED"
    );
    let rollback_request = fixture
        .rollback_config_request
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .test_expect("rollback request");
    assert_eq!(rollback_request.revision, "config-1");
    let _ = FsRemoveFile(snapshot_file);
    server.abort();
}
