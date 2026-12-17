use std::collections::{BTreeMap, VecDeque};
use std::future::Future as FutureFuture;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration as TimeDuration;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::OwnedSemaphorePermit as SyncOwnedSemaphorePermit;
use tokio::sync::Semaphore as SyncSemaphore;
use tokio::time::timeout as TimeTimeout;

use chrono::{SecondsFormat, Utc};
use tonic::metadata::{Binary, MetadataMap, MetadataValue};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[cfg(feature = "egress")]
use crate::contracts::ports::TenantEgressPolicySnapshot;
use crate::contracts::ports::{
    AcceptedTokens, EgressPolicy, HostAdminCommandsPort, OriginRule, RequestIdentityVerifier,
    TenantOperatorGrant, VerifiedIdentity,
};
use crate::domain::context::{ProductScope, WorkerPage, WorkerState};
use crate::domain::deployment::{
    BuildState, DeploymentBuild as DomainDeploymentBuild, DeploymentId, RolloutPolicy,
};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
use crate::domain::runtime::{
    AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminReceipt,
    AdminReceiptDurability, AdminScope, AdminSelector, AdminState, OffboardingArchivePolicy,
    OffboardingRunningPolicy, QuarantineState, RedactedAdminValue, SecretToken,
    TenantOffboardingPreview, TenantOffboardingReceipt, TenantOffboardingStage, TenantQuotaLimits,
    TenantQuotaUsage, TenantUsageWindow,
};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    TagHistoryEntry, VersionStatus, WorkflowVersionPage, WorkflowVersionsQuery,
};
use crate::transport_impl::engine_service::runtime_control_placement::codec;
use crate::transport_impl::flektor_admin_v1 as pb;
use crate::transport_impl::panic_containment::PanicContainmentLayer;
use crate::transport_impl::{ServeError, ServerTransportLimits, validate_listener};

pub const HOST_ADMIN_AUDIENCE: &str = "flektor.host-admin.v1";
pub const MAX_HOST_ADMIN_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_HOST_ADMIN_COMMANDS_PER_SECOND: usize = 10;
pub const MAX_HOST_ADMIN_CREDENTIAL_LIFETIME: Duration = Duration::from_secs(15 * 60);
const MAX_CONCURRENT_HOST_ADMIN_REQUESTS: usize = 32;
const MAX_RATE_LIMIT_KEYS: usize = 4_096;
const HOST_ADMIN_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CredentialKey {
    issuer: String,
    key_id: String,
    subject: String,
}

#[derive(Default)]
struct AdminRateLimiter {
    requests: BTreeMap<CredentialKey, VecDeque<Instant>>,
}

impl AdminRateLimiter {
    fn check(&mut self, identity: &VerifiedIdentity, now: Instant) -> Result<(), CoreError> {
        let key = CredentialKey {
            issuer: identity.issuer.clone(),
            key_id: identity.key_id.clone(),
            subject: identity.principal.subject.clone(),
        };
        self.requests.retain(|_, requests| {
            requests.retain(|at| now.saturating_duration_since(*at) < Duration::from_secs(1));
            !requests.is_empty()
        });
        if !self.requests.contains_key(&key) && self.requests.len() >= MAX_RATE_LIMIT_KEYS {
            return Err(CoreError::AdminRateLimited {
                retry_after_ms: Some(1_000),
            });
        }
        let requests = self.requests.entry(key).or_default();
        if requests.len() >= MAX_HOST_ADMIN_COMMANDS_PER_SECOND {
            return Err(CoreError::AdminRateLimited {
                retry_after_ms: Some(1_000),
            });
        }
        requests.push_back(now);
        Ok(())
    }
}

pub struct HostAdminGrpcService {
    commands: Arc<dyn HostAdminCommandsPort>,
    verifier: Arc<dyn RequestIdentityVerifier>,
    accepted_tokens: Option<Arc<AcceptedTokens>>,
    concurrency: Arc<SyncSemaphore>,
    rate_limiter: SyncMutex<AdminRateLimiter>,
}

impl HostAdminGrpcService {
    pub fn new(
        commands: Arc<dyn HostAdminCommandsPort>,
        verifier: Arc<dyn RequestIdentityVerifier>,
    ) -> Self {
        Self {
            commands,
            verifier,
            accepted_tokens: None,
            concurrency: Arc::new(SyncSemaphore::new(MAX_CONCURRENT_HOST_ADMIN_REQUESTS)),
            rate_limiter: SyncMutex::new(AdminRateLimiter::default()),
        }
    }

    pub fn with_accepted_tokens(mut self, accepted_tokens: Arc<AcceptedTokens>) -> Self {
        self.accepted_tokens = Some(accepted_tokens);
        self
    }

    async fn authenticate<T>(
        &self,
        request: &Request<T>,
    ) -> Result<(VerifiedIdentity, SyncOwnedSemaphorePermit), Status> {
        let permit = Arc::clone(&self.concurrency)
            .try_acquire_owned()
            .map_err(|_| {
                admin_core_status(&CoreError::AdminRateLimited {
                    retry_after_ms: Some(100),
                })
            })?;
        let token = bearer_token(request.metadata()).ok_or_else(unauthenticated_status)?;
        let now = Utc::now();
        if self
            .accepted_tokens
            .as_ref()
            .is_some_and(|accepted| !accepted.accepts(token, now))
        {
            return Err(unauthenticated_status());
        }
        let identity = self
            .verifier
            .verify(token, HOST_ADMIN_AUDIENCE, now)
            .await
            .map_err(|_| unauthenticated_status())?;
        let maximum_expiry = now
            + chrono::Duration::from_std(MAX_HOST_ADMIN_CREDENTIAL_LIFETIME)
                .map_err(|_| unauthenticated_status())?;
        if identity.expires_at <= now || identity.expires_at > maximum_expiry {
            return Err(unauthenticated_status());
        }
        self.rate_limiter
            .lock()
            .await
            .check(&identity, Instant::now())
            .map_err(|error| admin_core_status(&error))?;
        Ok((identity, permit))
    }

    async fn with_timeout<T>(
        future: impl FutureFuture<Output = Result<T, CoreError>>,
    ) -> Result<T, Status> {
        TimeTimeout(HOST_ADMIN_OPERATION_TIMEOUT, future)
            .await
            .map_err(|_| admin_core_status(&CoreError::AdminUnavailable))?
            .map_err(|error| admin_core_status(&error))
    }

    fn move_workflow_tag_command(
        request: pb::MoveWorkflowTagRequest,
    ) -> Result<(AdminSelector, AdminCommand<AdminCommandBody>), Status> {
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let target_version = workflow_version(&request.target_version)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::MoveWorkflowTag {
                tag: request.tag,
                target_version,
            },
        };
        Ok((selector, command))
    }
}

pub async fn serve_host_admin(
    address: SocketAddr,
    commands: Arc<dyn HostAdminCommandsPort>,
    verifier: Arc<dyn RequestIdentityVerifier>,
) -> Result<(), ServeError> {
    validate_listener(address, true)?;
    let limits = ServerTransportLimits::default();
    Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(limits.concurrency_per_connection)
        .max_concurrent_streams(Some(limits.http2_max_concurrent_streams))
        .http2_keepalive_interval(Some(limits.http2_keepalive_interval))
        .http2_keepalive_timeout(Some(limits.http2_keepalive_timeout))
        .add_service(
            pb::host_admin_service_server::HostAdminServiceServer::new(HostAdminGrpcService::new(
                commands, verifier,
            ))
            .max_decoding_message_size(MAX_HOST_ADMIN_REQUEST_BYTES)
            .max_encoding_message_size(MAX_HOST_ADMIN_REQUEST_BYTES),
        )
        .serve(address)
        .await
        .map_err(ServeError::Transport)
}

#[tonic::async_trait]
impl pb::host_admin_service_server::HostAdminService for HostAdminGrpcService {
    async fn get_admin_status(
        &self,
        request: Request<pb::GetAdminStatusRequest>,
    ) -> Result<Response<pb::AdminStatus>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let selector = request
            .into_inner()
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        let snapshot = Self::with_timeout(self.commands.status(&identity, &selector)).await?;
        Ok(Response::new(pb::AdminStatus {
            admission_paused: snapshot.admission_paused,
            admission_revision: snapshot.admission_revision,
            in_flight: snapshot.in_flight,
            membership_active: snapshot.membership_active,
            accepted_tokens_revision: snapshot.accepted_tokens_revision,
            token_overlap_active: snapshot.token_overlap_active,
            next_token_not_after_unix_ms: snapshot
                .next_token_not_after
                .map(|deadline| deadline.timestamp_millis()),
            engine_accepted_tokens_revision: snapshot.engine_accepted_tokens_revision,
            engine_token_overlap_active: snapshot.engine_token_overlap_active,
            engine_next_token_not_after_unix_ms: snapshot
                .engine_next_token_not_after
                .map(|deadline| deadline.timestamp_millis()),
            session_revocations_revision: snapshot.session_revocations_revision,
            egress_policy_revision: snapshot.egress_policy_revision,
            tenant_egress_policy_revision: snapshot.tenant_egress_policy_revision,
            tenant_operator_allow_set_revision: snapshot.tenant_operator_allow_set_revision,
            deployment_builds: deployment_builds_to_proto(snapshot.deployment_builds),
        }))
    }

    async fn get_tenant_usage(
        &self,
        request: Request<pb::GetTenantUsageRequest>,
    ) -> Result<Response<pb::TenantUsage>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument("tenant usage requires a tenant selector"));
        }
        let window = match request.window.as_str() {
            "PT1H" => TenantUsageWindow::Hour,
            "PT24H" => TenantUsageWindow::Day,
            "P7D" => TenantUsageWindow::Week,
            "P30D" => TenantUsageWindow::Month,
            _ => return Err(invalid_argument("tenant usage window is invalid")),
        };
        let usage = Self::with_timeout(self.commands.usage(&identity, &selector, window)).await?;
        let quota_usage = |value: Option<TenantQuotaUsage>| {
            value.map(|usage| pb::TenantQuotaUsage {
                used: usage.used,
                limit: usage.limit,
            })
        };
        Ok(Response::new(pb::TenantUsage {
            organization: usage.organization,
            window: usage.window.as_str().into(),
            window_start: usage
                .window_start
                .to_rfc3339_opts(SecondsFormat::Millis, true),
            window_end: usage
                .window_end
                .to_rfc3339_opts(SecondsFormat::Millis, true),
            executions_started: usage.executions_started,
            executions_running: usage.executions_running,
            executions_succeeded: usage.executions_succeeded,
            executions_failed: usage.executions_failed,
            activations: usage.activations,
            activation_seconds: usage.activation_seconds,
            quotas: Some(pb::TenantQuotaConsumption {
                max_concurrent_executions: quota_usage(usage.quotas.max_concurrent_executions),
                max_starts_per_minute: quota_usage(usage.quotas.max_starts_per_minute),
                max_concurrent_activations: quota_usage(usage.quotas.max_concurrent_activations),
            }),
        }))
    }

    async fn preview_organization_offboarding(
        &self,
        request: Request<pb::PreviewOrganizationOffboardingRequest>,
    ) -> Result<Response<pb::TenantOffboardingPreview>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "organization offboarding requires a tenant selector",
            ));
        }
        let running_policy = offboarding_running_policy_from_proto(&request.running_policy)?;
        let archive_policy = offboarding_archive_policy_from_proto(&request.archive_policy)?;
        let preview = Self::with_timeout(self.commands.preview_organization_offboarding(
            &identity,
            &selector,
            running_policy,
            archive_policy,
        ))
        .await?;
        Ok(Response::new(offboarding_preview_to_proto(preview)))
    }

    async fn offboard_organization(
        &self,
        request: Request<pb::OffboardOrganizationRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "organization offboarding requires a tenant selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::OffboardOrganization {
                preview_id: request.preview_id,
                preview_digest: request.preview_digest,
                running_policy: offboarding_running_policy_from_proto(&request.running_policy)?,
                archive_policy: offboarding_archive_policy_from_proto(&request.archive_policy)?,
                wait_timeout_ms: request.wait_timeout_ms,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn get_organization_offboarding_receipt(
        &self,
        request: Request<pb::GetOrganizationOffboardingReceiptRequest>,
    ) -> Result<Response<pb::TenantOffboardingReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "organization offboarding requires a tenant selector",
            ));
        }
        let receipt = Self::with_timeout(self.commands.organization_offboarding_receipt(
            &identity,
            &selector,
            &request.preview_id,
        ))
        .await?;
        Ok(Response::new(offboarding_receipt_to_proto(receipt)))
    }

    async fn set_accepted_tokens(
        &self,
        request: Request<pb::SetAcceptedTokensRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Host) {
            return Err(invalid_argument(
                "credential rotation requires the host selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let credential_scope = accepted_token_scope_from_proto(request.credential_scope)?;
        let next_not_after = request
            .next_token_not_after_unix_ms
            .map(|timestamp| {
                chrono::DateTime::<Utc>::from_timestamp_millis(timestamp)
                    .ok_or_else(|| invalid_argument("credential expiration is invalid"))
            })
            .transpose()?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::SetAcceptedTokens {
                scope: credential_scope,
                current: SecretToken::new(request.current_token),
                next: request.next_token.map(SecretToken::new),
                next_not_after,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn revoke_session(
        &self,
        request: Request<pb::RevokeSessionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Host) {
            return Err(invalid_argument(
                "worker session revocation requires the host selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::RevokeSession {
                worker_id: request.worker_id,
                session_id: request.session_id,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn apply_egress_policy(
        &self,
        request: Request<pb::ApplyEgressPolicyRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(
            &selector,
            AdminSelector::Host | AdminSelector::Tenant { .. }
        ) {
            return Err(invalid_argument(
                "egress policy changes require a host or tenant selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let policy = request
            .policy
            .ok_or_else(|| invalid_argument("egress policy is required"))?;
        let allowed_origins = policy
            .allowed_origins
            .into_iter()
            .map(|origin| {
                let port = origin
                    .port
                    .map(u16::try_from)
                    .transpose()
                    .map_err(|_| invalid_argument("egress origin port is invalid"))?;
                Ok(OriginRule::new(origin.scheme, origin.host, port))
            })
            .collect::<Result<_, Status>>()?;
        let policy = EgressPolicy {
            allowed_origins,
            deny_by_default: policy.deny_by_default,
            allow_private_networks: policy.allow_private_networks,
            max_redirects: policy.max_redirects.unwrap_or(5).min(u32::from(u8::MAX)) as u8,
            max_response_bytes: policy
                .max_response_bytes
                .map(usize::try_from)
                .transpose()
                .map_err(|_| invalid_argument("egress response limit is invalid"))?
                .unwrap_or(64 * 1024 * 1024),
            request_timeout: TimeDuration::from_millis(policy.request_timeout_ms.unwrap_or(30_000)),
        };
        let policy = serde_json::to_value(policy)
            .map_err(|_| invalid_argument("egress policy is invalid"))?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::ApplyEgressPolicy {
                policy: RedactedAdminValue::new(policy),
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn get_tenant_egress_policy(
        &self,
        request: Request<pb::GetTenantEgressPolicyRequest>,
    ) -> Result<Response<pb::TenantEgressPolicyStatus>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let selector = request
            .into_inner()
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "egress policy reads require a tenant selector",
            ));
        }
        #[cfg(feature = "egress")]
        {
            let snapshot =
                Self::with_timeout(self.commands.tenant_egress_policy(&identity, &selector))
                    .await?;
            return tenant_egress_policy_to_proto(snapshot).map(Response::new);
        }
        #[cfg(not(feature = "egress"))]
        {
            let _ = identity;
            Err(Status::unimplemented("tenant egress policy is disabled"))
        }
    }

    async fn get_tenant_operator_allow_set(
        &self,
        request: Request<pb::GetTenantOperatorAllowSetRequest>,
    ) -> Result<Response<pb::TenantOperatorAllowSet>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let selector = request
            .into_inner()
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "operator allow-set reads require a tenant selector",
            ));
        }
        let snapshot = Self::with_timeout(
            self.commands
                .tenant_operator_allow_set(&identity, &selector),
        )
        .await?;
        let inherits_host_default = snapshot.operators.is_none();
        Ok(Response::new(pb::TenantOperatorAllowSet {
            revision: snapshot.revision,
            operators: snapshot
                .operators
                .unwrap_or_default()
                .into_iter()
                .map(|grant| pb::TenantOperatorGrant {
                    kind: grant.kind,
                    package_id: grant.package_id,
                })
                .collect(),
            inherits_host_default,
        }))
    }

    async fn set_tenant_operator_allow_set(
        &self,
        request: Request<pb::SetTenantOperatorAllowSetRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "operator allow-set changes require a tenant selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let operators = request
            .operators
            .into_iter()
            .map(|grant| TenantOperatorGrant {
                kind: grant.kind,
                package_id: grant.package_id,
            })
            .collect::<Vec<_>>();
        let operators = serde_json::to_value(operators)
            .map_err(|_| invalid_argument("tenant operator allow-set is invalid"))?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::SetTenantOperatorAllowSet { operators },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn reprocess_quarantined(
        &self,
        request: Request<pb::ReprocessQuarantinedRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "quarantine reprocessing requires a tenant selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let expected_state = match pb::QuarantineState::try_from(request.expected_state) {
            Ok(pb::QuarantineState::Quarantined) => QuarantineState::Quarantined,
            Ok(pb::QuarantineState::Failed) => QuarantineState::Failed,
            Ok(pb::QuarantineState::Unspecified) | Err(_) => {
                return Err(invalid_argument("quarantine expected state is invalid"));
            }
        };
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::ReprocessQuarantined {
                quarantine_ids: request.quarantine_ids,
                expected_state,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn pause_admission(
        &self,
        request: Request<pb::PauseAdmissionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::PauseAdmission {
                max_duration_ms: request.max_duration_ms,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn resume_admission(
        &self,
        request: Request<pb::ResumeAdmissionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::ResumeAdmission,
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn drain_host(
        &self,
        request: Request<pb::DrainHostRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::DrainHost {
                deadline_ms: request.deadline_ms,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn get_admin_receipt(
        &self,
        request: Request<pb::GetAdminReceiptRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let scope = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?
        .admin_scope();
        let command_id =
            AdminCommandId::new(request.command_id).map_err(|error| admin_core_status(&error))?;
        let receipt =
            Self::with_timeout(self.commands.receipt(&identity, &scope, &command_id)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn move_workflow_tag(
        &self,
        request: Request<pb::MoveWorkflowTagRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let (selector, command) = Self::move_workflow_tag_command(request.into_inner())?;
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn disable_workflow_version(
        &self,
        request: Request<pb::DisableWorkflowVersionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let version = workflow_version(&request.version)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::DisableWorkflowVersion { version },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn enable_workflow_version(
        &self,
        request: Request<pb::EnableWorkflowVersionRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let metadata = command_metadata(request.command)?;
        let version = workflow_version(&request.version)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::EnableWorkflowVersion { version },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn apply_config(
        &self,
        request: Request<pb::ApplyConfigRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        if !matches!(selector, AdminSelector::Host) {
            return Err(invalid_argument(
                "runtime configuration operations require the host selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let snapshot = config_snapshot_from_proto(
            request
                .snapshot
                .ok_or_else(|| invalid_argument("runtime config snapshot is required"))?,
        )?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::ApplyConfig { snapshot },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn rollback_config(
        &self,
        request: Request<pb::RollbackConfigRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        if !matches!(selector, AdminSelector::Host) {
            return Err(invalid_argument(
                "runtime configuration operations require the host selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::RollbackConfig {
                revision: request.revision,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn list_workflow_versions(
        &self,
        request: Request<pb::ListWorkflowVersionsRequest>,
    ) -> Result<Response<pb::ListWorkflowVersionsResponse>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let query = WorkflowVersionsQuery {
            workflow_id: match &selector {
                AdminSelector::Workflow { workflow_id, .. } => workflow_id.clone(),
                _ => String::new(),
            },
            after: request
                .after_version
                .as_deref()
                .map(workflow_version)
                .transpose()?,
            limit: usize::try_from(request.limit).unwrap_or(usize::MAX),
        };
        let page = Self::with_timeout(
            self.commands
                .list_workflow_versions(&identity, &selector, query),
        )
        .await?;
        Ok(Response::new(workflow_versions_to_proto(page)))
    }

    async fn list_workers(
        &self,
        request: Request<pb::ListWorkersRequest>,
    ) -> Result<Response<pb::ListWorkersResponse>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let page = Self::with_timeout(self.commands.list_workers(
            &identity,
            &selector,
            request.page_size,
            (!request.page_token.is_empty()).then_some(request.page_token.as_str()),
        ))
        .await?;
        Ok(Response::new(worker_page_to_proto(page)))
    }

    async fn get_deployment(
        &self,
        request: Request<pb::GetDeploymentRequest>,
    ) -> Result<Response<pb::DeploymentBuildsResponse>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        let scope = deployment_scope_from_proto(
            request
                .product_scope
                .ok_or_else(|| invalid_argument("deployment product scope is required"))?,
        )?;
        let deployment = DeploymentId::new(scope, request.deployment)
            .map_err(|error| admin_core_status(&error))?;
        let builds = Self::with_timeout(self.commands.get_deployment(
            &identity,
            &selector,
            &deployment,
        ))
        .await?;
        Ok(Response::new(pb::DeploymentBuildsResponse {
            builds: deployment_builds_to_proto(builds),
            next_page_token: String::new(),
        }))
    }

    async fn list_deployments(
        &self,
        request: Request<pb::ListDeploymentsRequest>,
    ) -> Result<Response<pb::DeploymentBuildsResponse>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        let scope = deployment_scope_from_proto(
            request
                .product_scope
                .ok_or_else(|| invalid_argument("deployment product scope is required"))?,
        )?;
        let limit = if request.limit == 0 {
            100
        } else {
            usize::try_from(request.limit).unwrap_or(usize::MAX)
        };
        let page = Self::with_timeout(self.commands.list_deployments(
            &identity,
            &selector,
            &scope,
            limit,
            (!request.page_token.is_empty()).then_some(request.page_token.as_str()),
        ))
        .await?;
        Ok(Response::new(pb::DeploymentBuildsResponse {
            builds: deployment_builds_to_proto(page.builds),
            next_page_token: page.next_page_token.unwrap_or_default(),
        }))
    }

    async fn set_rollout_policy(
        &self,
        request: Request<pb::SetRolloutPolicyRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        let metadata = command_metadata(request.command)?;
        let scope = deployment_scope_from_proto(
            request
                .product_scope
                .ok_or_else(|| invalid_argument("deployment product scope is required"))?,
        )?;
        let policy = request
            .policy
            .ok_or_else(|| invalid_argument("rollout policy is required"))?;
        let policy = codec::struct_to_json(policy)
            .map_err(|_| invalid_argument("rollout policy is invalid"))?;
        let policy: RolloutPolicy = serde_json::from_value(policy)
            .map_err(|_| invalid_argument("rollout policy is invalid"))?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::SetRolloutPolicy {
                scope,
                workflow_id: request.workflow_id,
                policy,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn set_build_state(
        &self,
        request: Request<pb::SetBuildStateRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        let metadata = command_metadata(request.command)?;
        let scope = deployment_scope_from_proto(
            request
                .product_scope
                .ok_or_else(|| invalid_argument("deployment product scope is required"))?,
        )?;
        let deployment = DeploymentId::new(scope, request.deployment)
            .map_err(|error| admin_core_status(&error))?;
        let state = match request.state.as_str() {
            "ready" => BuildState::Ready,
            "draining" => BuildState::Draining,
            "retired" => BuildState::Retired,
            _ => return Err(invalid_argument("deployment build state is invalid")),
        };
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::SetBuildState {
                deployment,
                build_id: request.build_id,
                state,
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn set_tenant_quota(
        &self,
        request: Request<pb::SetTenantQuotaRequest>,
    ) -> Result<Response<pb::AdminReceipt>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = request
            .scope
            .ok_or_else(|| invalid_argument("admin scope is required"))
            .and_then(selector_from_proto)?;
        if !matches!(selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_argument(
                "tenant quota updates require a tenant selector",
            ));
        }
        let metadata = command_metadata(request.command)?;
        let command = AdminCommand {
            command_id: metadata.command_id,
            expected_revision: metadata.expected_revision,
            reason: metadata.reason,
            body: AdminCommandBody::SetTenantQuota {
                limits: TenantQuotaLimits {
                    max_concurrent_executions: request.max_concurrent_executions,
                    max_starts_per_minute: request.max_starts_per_minute,
                    max_concurrent_activations: request.max_concurrent_activations,
                },
            },
        };
        let receipt =
            Self::with_timeout(self.commands.execute(&identity, &selector, command)).await?;
        receipt_to_proto(receipt).map(Response::new)
    }

    async fn get_workflow_tag_history(
        &self,
        request: Request<pb::GetWorkflowTagHistoryRequest>,
    ) -> Result<Response<pb::WorkflowTagHistory>, Status> {
        let (identity, _permit) = self.authenticate(&request).await?;
        let request = request.into_inner();
        let selector = selector_from_proto(
            request
                .scope
                .ok_or_else(|| invalid_argument("admin scope is required"))?,
        )?;
        let entries = Self::with_timeout(self.commands.workflow_tag_history(
            &identity,
            &selector,
            &request.tag,
        ))
        .await?;
        Ok(Response::new(workflow_tag_history_to_proto(entries)))
    }
}

fn offboarding_running_policy_from_proto(value: &str) -> Result<OffboardingRunningPolicy, Status> {
    match value {
        "cancel" => Ok(OffboardingRunningPolicy::Cancel),
        "wait" => Ok(OffboardingRunningPolicy::Wait),
        _ => Err(invalid_argument("offboarding running policy is invalid")),
    }
}

#[cfg(feature = "egress")]
fn tenant_egress_policy_to_proto(
    snapshot: TenantEgressPolicySnapshot,
) -> Result<pb::TenantEgressPolicyStatus, Status> {
    let policy = snapshot
        .policy
        .map(|policy| {
            Ok::<_, Status>(pb::EgressPolicy {
                allowed_origins: policy
                    .allowed_origins
                    .into_iter()
                    .map(|origin| pb::EgressOriginRule {
                        scheme: origin.scheme,
                        host: origin.host,
                        port: origin.port.map(u32::from),
                    })
                    .collect(),
                allow_private_networks: policy.allow_private_networks,
                max_redirects: Some(u32::from(policy.max_redirects)),
                max_response_bytes: Some(
                    u64::try_from(policy.max_response_bytes)
                        .map_err(|_| invalid_argument("egress response limit is invalid"))?,
                ),
                request_timeout_ms: Some(
                    u64::try_from(policy.request_timeout.as_millis())
                        .map_err(|_| invalid_argument("egress timeout is invalid"))?,
                ),
                deny_by_default: policy.deny_by_default,
            })
        })
        .transpose()?;
    Ok(pb::TenantEgressPolicyStatus {
        revision: snapshot.revision,
        policy,
        inherits_host_default: snapshot.inherits_host_default,
    })
}

fn offboarding_archive_policy_from_proto(value: &str) -> Result<OffboardingArchivePolicy, Status> {
    match value {
        "export" => Ok(OffboardingArchivePolicy::Export),
        "purge" => Ok(OffboardingArchivePolicy::Purge),
        _ => Err(invalid_argument("offboarding archive policy is invalid")),
    }
}

fn offboarding_preview_to_proto(preview: TenantOffboardingPreview) -> pb::TenantOffboardingPreview {
    pb::TenantOffboardingPreview {
        organization_id: preview.organization_id,
        preview_id: preview.preview_id,
        digest: preview.digest,
        generated_at: preview
            .generated_at
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        expires_at: preview
            .expires_at
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        running_policy: match preview.running_policy {
            OffboardingRunningPolicy::Cancel => "cancel",
            OffboardingRunningPolicy::Wait => "wait",
        }
        .into(),
        archive_policy: match preview.archive_policy {
            OffboardingArchivePolicy::Export => "export",
            OffboardingArchivePolicy::Purge => "purge",
        }
        .into(),
        counts: Some(pb::TenantOffboardingCounts {
            workflows: preview.counts.workflows,
            entities: preview.counts.entities,
            source_bindings: preview.counts.source_bindings,
            executions: preview.counts.executions,
            active_executions: preview.counts.active_executions,
            schedules: preview.counts.schedules,
            quota_configured: preview.counts.quota_configured,
            secret_allowlist_configured: preview.counts.secret_allowlist_configured,
        }),
    }
}

fn offboarding_stage_name(stage: TenantOffboardingStage) -> &'static str {
    match stage {
        TenantOffboardingStage::AdmissionPaused => "admission_paused",
        TenantOffboardingStage::RunningExecutionsHandled => "running_executions_handled",
        TenantOffboardingStage::ArchivesHandled => "archives_handled",
        TenantOffboardingStage::RegistrationsRemoved => "registrations_removed",
        TenantOffboardingStage::ExecutionsPurged => "executions_purged",
        TenantOffboardingStage::SchedulesRemoved => "schedules_removed",
        TenantOffboardingStage::QuotasAndUsageRemoved => "quotas_and_usage_removed",
        TenantOffboardingStage::SecretAllowlistRemoved => "secret_allowlist_removed",
    }
}

fn offboarding_receipt_to_proto(receipt: TenantOffboardingReceipt) -> pb::TenantOffboardingReceipt {
    pb::TenantOffboardingReceipt {
        organization_id: receipt.organization_id,
        command_id: receipt.command_id.as_str().to_owned(),
        preview_id: receipt.preview_id,
        stages: receipt
            .stages
            .into_iter()
            .map(|stage| pb::TenantOffboardingStageReceipt {
                stage: offboarding_stage_name(stage.stage).into(),
                completed_at: stage
                    .completed_at
                    .to_rfc3339_opts(SecondsFormat::Millis, true),
                affected_records: stage.affected_records,
            })
            .collect(),
        completed: receipt.completed,
    }
}

fn config_snapshot_from_proto(
    snapshot: pb::RuntimeConfigSnapshot,
) -> Result<serde_json::Value, Status> {
    let values = snapshot
        .values
        .ok_or_else(|| invalid_argument("runtime config values are required"))?;
    let values = codec::struct_to_json(values).map_err(|error| admin_core_status(&error))?;
    Ok(serde_json::json!({
        "schemaVersion": snapshot.schema_version,
        "revision": snapshot.revision,
        "values": values,
        "fingerprint": snapshot.fingerprint,
        "loadedAt": if snapshot.loaded_at.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::Value::String(snapshot.loaded_at)
        },
    }))
}

fn workflow_version(value: &str) -> Result<Version, Status> {
    value
        .parse::<Version>()
        .map_err(|_| invalid_argument("workflow version is invalid"))
}

fn workflow_versions_to_proto(page: WorkflowVersionPage) -> pb::ListWorkflowVersionsResponse {
    let items = page
        .items
        .into_iter()
        .map(|item| {
            let (status, reason, actor, at) = match item.status {
                VersionStatus::Active => (pb::WorkflowVersionStatus::Active, None, None, None),
                VersionStatus::Disabled {
                    reason,
                    actor,
                    changed_at,
                } => (
                    pb::WorkflowVersionStatus::Disabled,
                    Some(reason),
                    Some(actor),
                    Some(changed_at.to_rfc3339()),
                ),
            };
            pb::WorkflowVersionSummary {
                version: item.version.to_string(),
                status: status as i32,
                tags: item.tags,
                active_executions: item.active_executions,
                disabled_reason: reason,
                disabled_actor: actor,
                disabled_at: at,
            }
        })
        .collect();
    pb::ListWorkflowVersionsResponse {
        items,
        next_after: page.next_after.map(|version| version.to_string()),
        active_counts_approximate: page.active_counts_approximate,
        revision: page.revision,
    }
}

fn worker_page_to_proto(page: WorkerPage) -> pb::ListWorkersResponse {
    pb::ListWorkersResponse {
        items: page
            .items
            .into_iter()
            .map(|worker| pb::WorkerSummary {
                worker_id: worker.worker_id,
                generation: worker.generation,
                build_id: worker.build_id,
                draining: worker.state == WorkerState::Draining,
                available_slots: worker.available_slots,
                active_leases: worker.active_leases,
                capabilities: worker
                    .capabilities
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
                protocol_range: format!(
                    ">={} <{}",
                    worker.protocol_range.min, worker.protocol_range.max_exclusive
                ),
                last_seen: worker.last_observed_at.to_rfc3339(),
            })
            .collect(),
        next_page_token: page.next_page_token.unwrap_or_default(),
        deployment_builds: deployment_builds_to_proto(page.deployment_builds),
    }
}

fn deployment_scope_from_proto(scope: pb::DeploymentProductScope) -> Result<ProductScope, Status> {
    ProductScope::new(scope.organization_id, scope.project_id, scope.environment)
        .map_err(|_| invalid_argument("deployment product scope is invalid"))
}

fn deployment_builds_to_proto(builds: Vec<DomainDeploymentBuild>) -> Vec<pb::DeploymentBuild> {
    builds
        .into_iter()
        .map(|build| {
            let state = match build.state {
                BuildState::Registered => "registered",
                BuildState::Ready => "ready",
                BuildState::Draining => "draining",
                BuildState::Retired => "retired",
            };
            pb::DeploymentBuild {
                product_scope: Some(pb::DeploymentProductScope {
                    organization_id: build.deployment.scope.organization_id,
                    project_id: build.deployment.scope.project_id,
                    environment: build.deployment.scope.environment,
                }),
                deployment: build.deployment.name,
                build_id: build.build_id,
                contract_digest: build.contract_digest,
                capabilities: build.capabilities.iter().map(ToString::to_string).collect(),
                workflows: build
                    .workflows
                    .into_iter()
                    .map(|workflow| pb::DeploymentWorkflow {
                        workflow_id: workflow.workflow_id,
                        version: workflow.version,
                        manifest_digest: workflow.manifest_digest,
                    })
                    .collect(),
                protocol_min_major: build.protocol_range.min.major,
                protocol_max_exclusive_major: build.protocol_range.max_exclusive.major,
                state: state.into(),
                revision: build.revision,
                connected_workers: build.connected_workers,
                created_at: build.created_at.to_rfc3339(),
                updated_at: build.updated_at.to_rfc3339(),
            }
        })
        .collect()
}

fn workflow_tag_history_to_proto(entries: Vec<TagHistoryEntry>) -> pb::WorkflowTagHistory {
    pb::WorkflowTagHistory {
        entries: entries
            .into_iter()
            .map(|entry| pb::WorkflowTagHistoryEntry {
                tag: entry.tag,
                previous_version: entry.previous.map(|version| version.to_string()),
                current_version: entry.current.to_string(),
                actor: entry.actor,
                reason: entry.reason,
                at: entry.at.to_rfc3339(),
                command_id: entry.command_id,
                revision: entry.revision,
            })
            .collect(),
    }
}

fn bearer_token(metadata: &MetadataMap) -> Option<&str> {
    let authorization = metadata.get("authorization")?.to_str().ok()?;
    let token = authorization.strip_prefix("Bearer ")?;
    (!token.is_empty() && !token.bytes().any(|byte| byte.is_ascii_whitespace())).then_some(token)
}

fn selector_from_proto(scope: pb::HostAdminScope) -> Result<AdminSelector, Status> {
    match scope
        .selector
        .ok_or_else(|| invalid_argument("admin scope selector is required"))?
    {
        pb::host_admin_scope::Selector::Host(_) => Ok(AdminSelector::Host),
        pb::host_admin_scope::Selector::Tenant(tenant) => Ok(AdminSelector::Tenant {
            tenant_id: tenant.tenant_id,
        }),
        pb::host_admin_scope::Selector::Workflow(workflow) => {
            let scope = ProductScope::new(
                workflow.organization_id,
                workflow.namespace,
                workflow.environment,
            )
            .map_err(|error| admin_core_status(&error))?;
            Ok(AdminSelector::Workflow {
                scope,
                workflow_id: workflow.workflow_id,
            })
        }
    }
}

fn accepted_token_scope_from_proto(value: i32) -> Result<AcceptedTokenScope, Status> {
    match pb::CredentialTokenScope::try_from(value)
        .map_err(|_| invalid_argument("credential token scope is invalid"))?
    {
        pb::CredentialTokenScope::Unspecified => {
            Err(invalid_argument("credential scope is required"))
        }
        pb::CredentialTokenScope::Admin => Ok(AcceptedTokenScope::Admin),
        pb::CredentialTokenScope::Engine => Ok(AcceptedTokenScope::Engine),
    }
}

fn command_metadata(command: Option<pb::AdminCommandMetadata>) -> Result<CommandMetadata, Status> {
    let command = command.ok_or_else(|| invalid_argument("admin command metadata is required"))?;
    let command_id =
        AdminCommandId::new(command.command_id).map_err(|error| admin_core_status(&error))?;
    if command.expected_revision.is_none() {
        return Err(invalid_argument("expected revision is required"));
    }
    Ok(CommandMetadata {
        command_id,
        expected_revision: command.expected_revision,
        reason: command.reason,
    })
}

struct CommandMetadata {
    command_id: AdminCommandId,
    expected_revision: Option<u64>,
    reason: String,
}

fn receipt_to_proto(receipt: AdminReceipt) -> Result<pb::AdminReceipt, Status> {
    receipt
        .validate()
        .map_err(|error| admin_core_status(&error))?;
    let selector = match receipt.scope {
        AdminScope::Host => AdminSelector::Host,
        AdminScope::Tenant { tenant_id } => AdminSelector::Tenant { tenant_id },
        AdminScope::Workflow { scope, workflow_id } => {
            AdminSelector::Workflow { scope, workflow_id }
        }
    };
    Ok(pb::AdminReceipt {
        scope: Some(scope_to_proto(&selector)),
        command_id: receipt.command_id.as_str().to_owned(),
        fingerprint: receipt.fingerprint.as_str().to_owned(),
        state: match receipt.state {
            AdminState::Requested => pb::AdminCommandState::Requested as i32,
            AdminState::Validated => pb::AdminCommandState::Validated as i32,
            AdminState::Accepted => pb::AdminCommandState::Accepted as i32,
            AdminState::Applying => pb::AdminCommandState::Applying as i32,
            AdminState::Applied => pb::AdminCommandState::Applied as i32,
            AdminState::PendingRestart => pb::AdminCommandState::PendingRestart as i32,
            AdminState::Rejected => pb::AdminCommandState::Rejected as i32,
            AdminState::Failed => pb::AdminCommandState::Failed as i32,
            AdminState::RolledBack => pb::AdminCommandState::RolledBack as i32,
        },
        expected_revision: receipt.expected_revision,
        applied_revision: receipt.applied_revision,
        rejection: receipt.rejection.map(|rejection| pb::AdminConfigRejection {
            code: rejection.code,
            keys: rejection.keys,
        }),
        actor_subject: receipt.actor.subject,
        actor_kind: serde_json::to_value(receipt.actor.kind)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default(),
        durable: matches!(receipt.durability, AdminReceiptDurability::Durable),
        pending_restart_paths: receipt.pending_restart_paths,
    })
}

fn scope_to_proto(selector: &AdminSelector) -> pb::HostAdminScope {
    let selector = match selector {
        AdminSelector::Host => pb::host_admin_scope::Selector::Host(pb::HostScope {}),
        AdminSelector::Tenant { tenant_id } => {
            pb::host_admin_scope::Selector::Tenant(pb::TenantScope {
                tenant_id: tenant_id.clone(),
            })
        }
        AdminSelector::Workflow { scope, workflow_id } => {
            pb::host_admin_scope::Selector::Workflow(pb::WorkflowScope {
                organization_id: scope.organization_id.clone(),
                namespace: scope.project_id.clone(),
                environment: scope.environment.clone(),
                workflow_id: workflow_id.clone(),
            })
        }
    };
    pb::HostAdminScope {
        selector: Some(selector),
    }
}

fn unauthenticated_status() -> Status {
    status_with_envelope(
        tonic::Code::Unauthenticated,
        FlektorError::new(
            ErrorCode::AuthorizationDenied,
            ErrorPhase::Dispatch,
            "admin authentication failed",
        ),
    )
}

fn invalid_argument(message: &'static str) -> Status {
    status_with_envelope(
        tonic::Code::InvalidArgument,
        FlektorError::new(ErrorCode::InvalidInput, ErrorPhase::Validation, message),
    )
}

fn admin_core_status(error: &CoreError) -> Status {
    let code = match error {
        CoreError::AuthorizationDenied { .. } => tonic::Code::PermissionDenied,
        CoreError::AdminCommandConflict
        | CoreError::AdminRevisionConflict { .. }
        | CoreError::ExecutionConflict => tonic::Code::Aborted,
        CoreError::AdminRateLimited { .. } => tonic::Code::ResourceExhausted,
        CoreError::AdminAuditUnavailable
        | CoreError::AdminUnavailable
        | CoreError::AdapterNotConfigured { .. } => tonic::Code::Unavailable,
        CoreError::CommandNotFound { .. } => tonic::Code::NotFound,
        _ => tonic::Code::InvalidArgument,
    };
    let mut envelope = FlektorError::from_core(error, ErrorPhase::Dispatch);
    envelope.sanitize_for_boundary();
    status_with_envelope(code, envelope)
}

fn status_with_envelope(code: tonic::Code, mut envelope: FlektorError) -> Status {
    envelope.sanitize_for_boundary();
    let message = envelope.message.clone();
    let mut metadata = MetadataMap::new();
    if let Ok(bytes) = serde_json::to_vec(&envelope) {
        let value: MetadataValue<Binary> = MetadataValue::from_bytes(&bytes);
        metadata.insert_bin("flektor-error-bin", value);
    }
    Status::with_metadata(code, message, metadata)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use async_trait::async_trait;
    use chrono::{Duration, TimeZone, Utc};
    use tonic::{Request, metadata::MetadataMap};

    use super::pb;
    use super::pb::host_admin_scope::Selector;
    use super::pb::host_admin_service_server::HostAdminService as HostAdminServiceTrait;
    use super::pb::{HostAdminScope, WorkflowScope};
    use super::{
        AdminRateLimiter, HostAdminGrpcService, MAX_HOST_ADMIN_COMMANDS_PER_SECOND,
        accepted_token_scope_from_proto, bearer_token, selector_from_proto,
    };
    use crate::contracts::ports::{
        AcceptedTokens, HostAdminCommandsPort, IdentityError, RequestIdentityVerifier,
        VerifiedIdentity,
    };
    use crate::domain::context::{Principal, PrincipalKind};
    use crate::domain::error::CoreError;
    use crate::domain::runtime::{
        AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminReceipt,
        AdminScope, AdminSelector, AdminStatusSnapshot,
    };

    fn identity() -> VerifiedIdentity {
        VerifiedIdentity {
            principal: Principal {
                subject: "operator".into(),
                kind: PrincipalKind::User,
                on_behalf_of: None,
            },
            issuer: "issuer".into(),
            key_id: "key".into(),
            expires_at: Utc
                .with_ymd_and_hms(2026, 10, 18, 12, 0, 0)
                .single()
                .expect("expiry"),
        }
    }

    struct EmptyAdminCommands;

    #[async_trait]
    impl HostAdminCommandsPort for EmptyAdminCommands {
        async fn status(
            &self,
            _identity: &VerifiedIdentity,
            _selector: &AdminSelector,
        ) -> Result<AdminStatusSnapshot, CoreError> {
            Err(CoreError::AdminUnavailable)
        }

        async fn execute(
            &self,
            _identity: &VerifiedIdentity,
            _selector: &AdminSelector,
            _command: AdminCommand<AdminCommandBody>,
        ) -> Result<AdminReceipt, CoreError> {
            Err(CoreError::AdminUnavailable)
        }

        async fn receipt(
            &self,
            _identity: &VerifiedIdentity,
            _scope: &AdminScope,
            _command_id: &AdminCommandId,
        ) -> Result<AdminReceipt, CoreError> {
            Err(CoreError::AdminUnavailable)
        }
    }

    struct CountingVerifier(Arc<AtomicUsize>);

    #[async_trait]
    impl RequestIdentityVerifier for CountingVerifier {
        async fn verify(
            &self,
            _token: &str,
            _expected_audience: &str,
            now: chrono::DateTime<Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(VerifiedIdentity {
                principal: Principal {
                    subject: "operator".into(),
                    kind: PrincipalKind::User,
                    on_behalf_of: None,
                },
                issuer: "issuer".into(),
                key_id: "key".into(),
                expires_at: now + Duration::minutes(5),
            })
        }
    }

    fn bearer_request(token: &str) -> Request<()> {
        let mut request = Request::new(());
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}").parse().expect("bearer metadata"),
        );
        request
    }

    #[test]
    fn admin_rate_limit_allows_ten_requests_per_credential_and_rejects_the_next() {
        // Arrange
        let mut limiter = AdminRateLimiter::default();
        let identity = identity();
        let now = Instant::now();

        // Act
        let accepted =
            (0..MAX_HOST_ADMIN_COMMANDS_PER_SECOND).all(|_| limiter.check(&identity, now).is_ok());
        let rejected = limiter.check(&identity, now);

        // Assert
        assert!(accepted);
        assert!(rejected.is_err());
    }

    #[tokio::test]
    async fn admin_token_window_rejects_engine_credential_before_identity_verification() {
        // Arrange
        let now = Utc::now();
        let accepted_tokens = Arc::new(AcceptedTokens::new("current-token").expect("tokens"));
        accepted_tokens
            .replace(
                "current-token",
                Some("next-token".into()),
                Some(now + Duration::minutes(15)),
                now,
            )
            .expect("valid overlap");
        let verify_calls = Arc::new(AtomicUsize::new(0));
        let service = HostAdminGrpcService::new(
            Arc::new(EmptyAdminCommands),
            Arc::new(CountingVerifier(Arc::clone(&verify_calls))),
        )
        .with_accepted_tokens(accepted_tokens);

        // Act
        let accepted = service.authenticate(&bearer_request("next-token")).await;
        let rejected = service.authenticate(&bearer_request("engine-token")).await;
        let verify_calls = verify_calls.load(Ordering::SeqCst);

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(
            rejected.expect_err("token outside window").code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(verify_calls, 1);
    }

    #[tokio::test]
    async fn tenant_usage_requires_a_tenant_selector_and_supported_window() {
        let verifier = Arc::new(CountingVerifier(Arc::new(AtomicUsize::new(0))));
        let service = HostAdminGrpcService::new(Arc::new(EmptyAdminCommands), verifier);
        let tenant_scope = || HostAdminScope {
            selector: Some(Selector::Tenant(pb::TenantScope {
                tenant_id: "org-a".into(),
            })),
        };
        let mut host_request = Request::new(pb::GetTenantUsageRequest {
            scope: Some(HostAdminScope {
                selector: Some(Selector::Host(pb::HostScope {})),
            }),
            window: "PT24H".into(),
        });
        host_request.metadata_mut().insert(
            "authorization",
            "Bearer admin-token".parse().expect("authorization"),
        );
        let host_selector = HostAdminServiceTrait::get_tenant_usage(&service, host_request)
            .await
            .expect_err("host scope cannot read tenant usage");

        let mut window_request = Request::new(pb::GetTenantUsageRequest {
            scope: Some(tenant_scope()),
            window: "P90D".into(),
        });
        window_request.metadata_mut().insert(
            "authorization",
            "Bearer admin-token".parse().expect("authorization"),
        );
        let unsupported_window = HostAdminServiceTrait::get_tenant_usage(&service, window_request)
            .await
            .expect_err("unsupported usage window is rejected");

        assert_eq!(host_selector.code(), tonic::Code::InvalidArgument);
        assert_eq!(unsupported_window.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn admin_bearer_parser_requires_one_nonempty_bearer_token() {
        // Arrange
        let mut metadata = MetadataMap::new();

        // Act
        metadata.insert("authorization", "Bearer token-1".parse().expect("metadata"));
        let token = bearer_token(&metadata).map(str::to_owned);
        metadata.insert(
            "authorization",
            "Bearer token with-space".parse().expect("metadata"),
        );
        let invalid = bearer_token(&metadata);

        // Assert
        assert_eq!(token.as_deref(), Some("token-1"));
        assert_eq!(invalid, None);
    }

    #[test]
    fn proto_workflow_scope_keeps_all_identity_fields() {
        // Arrange
        let request = HostAdminScope {
            selector: Some(Selector::Workflow(WorkflowScope {
                organization_id: "org".into(),
                namespace: "payments".into(),
                environment: "prod".into(),
                workflow_id: "charge".into(),
            })),
        };

        // Act
        let selector = selector_from_proto(request).expect("selector");

        // Assert
        assert!(matches!(selector, AdminSelector::Workflow { .. }));
        assert!(selector.admin_scope().canonical_key().contains("charge"));
    }

    #[test]
    fn credential_scope_is_required_for_token_rotation() {
        // Arrange
        let unspecified = pb::CredentialTokenScope::Unspecified as i32;
        let engine = pb::CredentialTokenScope::Engine as i32;

        // Act
        let engine_scope = accepted_token_scope_from_proto(engine).expect("engine scope");
        let admin_scope = accepted_token_scope_from_proto(pb::CredentialTokenScope::Admin as i32)
            .expect("admin scope");

        // Assert
        assert!(accepted_token_scope_from_proto(unspecified).is_err());
        assert_eq!(admin_scope, AcceptedTokenScope::Admin);
        assert_eq!(engine_scope, AcceptedTokenScope::Engine);
        assert!(accepted_token_scope_from_proto(99).is_err());
    }

    #[test]
    fn canary_field_is_reserved_and_inert() {
        // Arrange
        let request = |canary_percent| pb::MoveWorkflowTagRequest {
            scope: Some(pb::HostAdminScope {
                selector: Some(pb::host_admin_scope::Selector::Workflow(
                    pb::WorkflowScope {
                        organization_id: "org".into(),
                        namespace: "payments".into(),
                        environment: "prod".into(),
                        workflow_id: "charge".into(),
                    },
                )),
            }),
            command: Some(pb::AdminCommandMetadata {
                command_id: "move-1".into(),
                expected_revision: Some(4),
                reason: "promote release".into(),
            }),
            tag: "production".into(),
            target_version: "2.0.0".into(),
            canary_percent,
        };

        // Act
        let without_canary =
            HostAdminGrpcService::move_workflow_tag_command(request(None)).expect("command");
        let with_canary =
            HostAdminGrpcService::move_workflow_tag_command(request(Some(50))).expect("command");

        // Assert
        assert_eq!(without_canary, with_canary);
    }

    #[test]
    fn wire_has_no_operator_initiated_worker_drain() {
        // Arrange
        let proto = include_str!("../../../proto/contracts/flektor_admin_v1.proto");
        let operations: serde_json::Value =
            serde_json::from_str(include_str!("../../../resources/contracts/operations.json"))
                .expect("operations contract");
        let admin_operations = operations["hostAdminOperations"]
            .as_array()
            .expect("host admin operations");
        let permissions = operations["adminPermissions"]
            .as_array()
            .expect("admin permissions");

        // Act
        let has_worker_drain_operation = admin_operations
            .iter()
            .any(|operation| operation["name"] == "worker.drain");
        let worker_drain_is_reserved = permissions.iter().any(|permission| {
            permission["name"] == "worker.drain" && permission["stability"] == "experimental"
        });

        // Assert
        assert!(proto.contains("rpc ListWorkers("));
        assert!(!proto.contains("rpc DrainWorker("));
        assert!(!has_worker_drain_operation);
        assert!(worker_drain_is_reserved);
    }
}
