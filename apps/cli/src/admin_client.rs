use std::time::Duration;

use prost_types::{ListValue, Struct, Value as ProtoValue, value::Kind};
use serde_json::{Value, json};
use tonic::metadata::Ascii as MetadataAscii;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};
use uuid::Uuid;

use crate::client::CallLimits;
use crate::host_error::{HostRpcFailure, RpcOperation};
use flektor_contracts::configuration::RuntimeConfigSnapshot;
use flektor_contracts::ports::EgressPolicy;
use flektor_host::protocol_impl::flektor_admin_v1 as pb;

/// Offboarding stops work and exports data before it answers.
const OFFBOARDING_LIMIT: Duration = Duration::from_secs(300);

#[derive(Debug, thiserror::Error)]
pub enum HostAdminClientError {
    #[error("administrative endpoint is invalid")]
    Endpoint,
    #[error("administrative connection failed")]
    Transport,
    #[error("administrative token is invalid")]
    Metadata,
    #[error("runtime config snapshot is invalid")]
    Snapshot,
    #[error("egress policy is invalid")]
    EgressPolicy,
    #[error("deployment rollout policy is invalid")]
    RolloutPolicy,
    #[error("{}", .0.safe_message())]
    Rpc(Box<HostRpcFailure>),
}

pub struct HostAdminClient {
    service: pb::host_admin_service_client::HostAdminServiceClient<Channel>,
    token: MetadataValue<MetadataAscii>,
    limits: CallLimits,
}

pub struct SetAcceptedTokensOptions {
    pub credential_scope: pb::CredentialTokenScope,
    pub command_id: String,
    pub expected_revision: u64,
    pub reason: String,
    pub current_token: String,
    pub next_token: Option<String>,
    pub next_token_not_after_unix_ms: Option<i64>,
}

pub struct SetBuildStateOptions {
    pub product_scope: pb::DeploymentProductScope,
    pub deployment: String,
    pub build_id: String,
    pub state: String,
    pub command_id: String,
    pub expected_revision: u64,
    pub reason: String,
}

pub struct SetTenantQuotaOptions {
    pub organization: String,
    pub command_id: String,
    pub expected_revision: u64,
    pub reason: String,
    pub max_concurrent_executions: Option<u32>,
    pub max_starts_per_minute: Option<u32>,
    pub max_concurrent_activations: Option<u32>,
}

pub struct OffboardOrganizationOptions {
    pub organization: String,
    pub command_id: String,
    pub expected_revision: Option<u64>,
    pub reason: String,
    pub preview_id: String,
    pub preview_digest: String,
    pub running_policy: String,
    pub archive_policy: String,
    pub wait_timeout_ms: Option<u64>,
}

pub struct SetRolloutPolicyOptions {
    pub product_scope: pb::DeploymentProductScope,
    pub workflow_id: String,
    pub policy: Value,
    pub command_id: String,
    pub expected_revision: u64,
    pub reason: String,
}

impl HostAdminClient {
    pub async fn connect(
        endpoint: &str,
        token: &str,
        limits: CallLimits,
    ) -> Result<Self, HostAdminClientError> {
        let endpoint = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|_| HostAdminClientError::Endpoint)?
            .connect_timeout(limits.connect);
        let channel = endpoint
            .connect()
            .await
            .map_err(|_| HostAdminClientError::Transport)?;
        let token = MetadataValue::try_from(format!("Bearer {token}"))
            .map_err(|_| HostAdminClientError::Metadata)?;
        Ok(Self {
            service: pb::host_admin_service_client::HostAdminServiceClient::new(channel),
            token,
            limits,
        })
    }

    pub async fn status(&mut self) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_admin_status(self.request(pb::GetAdminStatusRequest {
                scope: Some(host_scope()),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetAdminStatus"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "admissionPaused": response.admission_paused,
            "admissionRevision": response.admission_revision,
            "inFlight": response.in_flight,
            "membershipActive": response.membership_active,
            "acceptedTokensRevision": response.accepted_tokens_revision,
            "tokenOverlapActive": response.token_overlap_active,
            "nextTokenNotAfterUnixMs": response.next_token_not_after_unix_ms,
            "engineAcceptedTokensRevision": response.engine_accepted_tokens_revision,
            "engineTokenOverlapActive": response.engine_token_overlap_active,
            "engineNextTokenNotAfterUnixMs": response.engine_next_token_not_after_unix_ms,
            "sessionRevocationsRevision": response.session_revocations_revision,
            "egressPolicyRevision": response.egress_policy_revision,
            "tenantEgressPolicyRevision": response.tenant_egress_policy_revision,
            "tenantOperatorAllowSetRevision": response.tenant_operator_allow_set_revision,
        }))
    }

    pub async fn tenant_operator_allow_set(
        &mut self,
        organization: String,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_tenant_operator_allow_set(self.request(pb::GetTenantOperatorAllowSetRequest {
                scope: Some(tenant_scope(organization.clone())),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetTenantOperatorAllowSet"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "organization": organization,
            "revision": response.revision,
            "inheritsHostDefault": response.inherits_host_default,
            "operators": response.operators.into_iter().map(|grant| json!({
                "kind": grant.kind,
                "packageId": grant.package_id,
            })).collect::<Vec<_>>(),
        }))
    }

    pub async fn set_tenant_operator_allow_set(
        &mut self,
        organization: String,
        command_id: String,
        expected_revision: u64,
        reason: String,
        operators: Vec<pb::TenantOperatorGrant>,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let response = self
            .service
            .set_tenant_operator_allow_set(self.request(pb::SetTenantOperatorAllowSetRequest {
                scope: Some(tenant_scope(organization.clone())),
                command: Some(command(command_id, Some(expected_revision), reason)),
                operators,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.SetTenantOperatorAllowSet"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(
            response,
            &json!({"kind": "tenant", "organization": organization}),
        ))
    }

    pub async fn tenant_egress_policy(
        &mut self,
        organization: String,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_tenant_egress_policy(self.request(pb::GetTenantEgressPolicyRequest {
                scope: Some(tenant_scope(organization.clone())),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetTenantEgressPolicy"),
                    &error,
                )
            })?
            .into_inner();
        let policy = response.policy.map(|policy| {
            json!({
                "allowedOrigins": policy.allowed_origins.into_iter().map(|origin| json!({
                    "scheme": origin.scheme,
                    "host": origin.host,
                    "port": origin.port,
                })).collect::<Vec<_>>(),
                "denyByDefault": policy.deny_by_default,
                "allowPrivateNetworks": policy.allow_private_networks,
                "maxRedirects": policy.max_redirects,
                "maxResponseBytes": policy.max_response_bytes,
                "requestTimeoutMs": policy.request_timeout_ms,
            })
        });
        Ok(json!({
            "organization": organization,
            "revision": response.revision,
            "inheritsHostDefault": response.inherits_host_default,
            "policy": policy,
        }))
    }

    pub async fn usage(
        &mut self,
        organization: String,
        window: &str,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_tenant_usage(self.request(pb::GetTenantUsageRequest {
                scope: Some(tenant_scope(organization)),
                window: window.into(),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetTenantUsage"),
                    &error,
                )
            })?
            .into_inner();
        let quotas = response.quotas.unwrap_or_default();
        let quota = |usage: Option<pb::TenantQuotaUsage>| {
            usage.map(|usage| json!({"used": usage.used, "limit": usage.limit}))
        };
        Ok(json!({
            "organization": response.organization,
            "window": response.window,
            "windowStart": response.window_start,
            "windowEnd": response.window_end,
            "executions": {
                "started": response.executions_started,
                "running": response.executions_running,
                "succeeded": response.executions_succeeded,
                "failed": response.executions_failed,
            },
            "activations": {
                "count": response.activations,
                "seconds": response.activation_seconds,
            },
            "quotas": {
                "maxConcurrentExecutions": quota(quotas.max_concurrent_executions),
                "maxStartsPerMinute": quota(quotas.max_starts_per_minute),
                "maxConcurrentActivations": quota(quotas.max_concurrent_activations),
            },
        }))
    }

    pub async fn set_tenant_quota(
        &mut self,
        options: SetTenantQuotaOptions,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .set_tenant_quota(self.request(pb::SetTenantQuotaRequest {
                scope: Some(tenant_scope(options.organization.clone())),
                command: Some(command(
                    options.command_id,
                    Some(options.expected_revision),
                    options.reason,
                )),
                max_concurrent_executions: options.max_concurrent_executions,
                max_starts_per_minute: options.max_starts_per_minute,
                max_concurrent_activations: options.max_concurrent_activations,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::mutation("HostAdminService.SetTenantQuota"),
                    &error,
                )
            })?
            .into_inner();
        Ok(receipt_json(
            response,
            &json!({
                "kind": "tenant",
                "organization": options.organization,
            }),
        ))
    }

    pub async fn preview_organization_offboarding(
        &mut self,
        organization: String,
        running_policy: String,
        archive_policy: String,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .preview_organization_offboarding(self.request(
                pb::PreviewOrganizationOffboardingRequest {
                    scope: Some(tenant_scope(organization)),
                    running_policy,
                    archive_policy,
                },
            ))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.PreviewOrganizationOffboarding"),
                    &error,
                )
            })?
            .into_inner();
        let counts = response.counts.unwrap_or_default();
        Ok(json!({
            "organizationId": response.organization_id,
            "previewId": response.preview_id,
            "digest": response.digest,
            "generatedAt": response.generated_at,
            "expiresAt": response.expires_at,
            "runningPolicy": response.running_policy,
            "archivePolicy": response.archive_policy,
            "counts": {
                "workflows": counts.workflows,
                "entities": counts.entities,
                "sourceBindings": counts.source_bindings,
                "executions": counts.executions,
                "activeExecutions": counts.active_executions,
                "schedules": counts.schedules,
                "quotaConfigured": counts.quota_configured,
                "secretAllowlistConfigured": counts.secret_allowlist_configured,
            },
        }))
    }

    pub async fn offboard_organization(
        &mut self,
        options: OffboardOrganizationOptions,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!(
            "flektorctl host organization offboard receipt --organization {} {}",
            options.organization, options.preview_id
        );
        let scope_metadata = json!({
            "kind": "tenant",
            "organization": options.organization.clone(),
        });
        let limit = self.limits.with_host_deadline(
            options
                .wait_timeout_ms
                .map_or(OFFBOARDING_LIMIT, Duration::from_millis),
        );
        let response = self
            .service
            .offboard_organization(self.request_within(
                pb::OffboardOrganizationRequest {
                    scope: Some(tenant_scope(options.organization)),
                    command: Some(command(
                        options.command_id,
                        options.expected_revision,
                        options.reason,
                    )),
                    preview_id: options.preview_id,
                    preview_digest: options.preview_digest,
                    running_policy: options.running_policy,
                    archive_policy: options.archive_policy,
                    wait_timeout_ms: options.wait_timeout_ms,
                },
                limit,
            ))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.OffboardOrganization"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn organization_offboarding_receipt(
        &mut self,
        organization: String,
        preview_id: String,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_organization_offboarding_receipt(self.request(
                pb::GetOrganizationOffboardingReceiptRequest {
                    scope: Some(tenant_scope(organization)),
                    preview_id,
                },
            ))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetOrganizationOffboardingReceipt"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "organizationId": response.organization_id,
            "commandId": response.command_id,
            "previewId": response.preview_id,
            "stages": response.stages.into_iter().map(|stage| json!({
                "stage": stage.stage,
                "completedAt": stage.completed_at,
                "affectedRecords": stage.affected_records,
            })).collect::<Vec<_>>(),
            "completed": response.completed,
        }))
    }

    pub async fn set_accepted_tokens(
        &mut self,
        options: SetAcceptedTokensOptions,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {}", options.command_id);
        let response = self
            .service
            .set_accepted_tokens(self.request(pb::SetAcceptedTokensRequest {
                scope: Some(host_scope()),
                command: Some(command(
                    options.command_id,
                    Some(options.expected_revision),
                    options.reason,
                )),
                current_token: options.current_token,
                next_token: options.next_token,
                next_token_not_after_unix_ms: options.next_token_not_after_unix_ms,
                credential_scope: options.credential_scope as i32,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.SetAcceptedTokens"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn revoke_session(
        &mut self,
        command_id: String,
        expected_revision: u64,
        reason: String,
        worker_id: String,
        session_id: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let response = self
            .service
            .revoke_session(self.request(pb::RevokeSessionRequest {
                scope: Some(host_scope()),
                command: Some(command(command_id, Some(expected_revision), reason)),
                worker_id,
                session_id,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.RevokeSession"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn apply_egress_policy(
        &mut self,
        organization: Option<String>,
        command_id: String,
        expected_revision: u64,
        reason: String,
        policy: EgressPolicy,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let max_response_bytes = u64::try_from(policy.max_response_bytes)
            .map_err(|_| HostAdminClientError::EgressPolicy)?;
        let request_timeout_ms = u64::try_from(policy.request_timeout.as_millis())
            .map_err(|_| HostAdminClientError::EgressPolicy)?;
        let scope = organization
            .as_ref()
            .map_or_else(host_scope, |organization| {
                tenant_scope(organization.clone())
            });
        let receipt_scope = organization.as_ref().map_or_else(
            || json!({"kind": "host"}),
            |organization| json!({"kind": "tenant", "organization": organization}),
        );
        let response = self
            .service
            .apply_egress_policy(
                self.request(pb::ApplyEgressPolicyRequest {
                    scope: Some(scope),
                    command: Some(command(command_id, Some(expected_revision), reason)),
                    policy: Some(pb::EgressPolicy {
                        allowed_origins: policy
                            .allowed_origins
                            .into_iter()
                            .map(|origin| pb::EgressOriginRule {
                                scheme: origin.scheme,
                                host: origin.host,
                                port: origin.port.map(u32::from),
                            })
                            .collect(),
                        deny_by_default: policy.deny_by_default,
                        allow_private_networks: policy.allow_private_networks,
                        max_redirects: Some(u32::from(policy.max_redirects)),
                        max_response_bytes: Some(max_response_bytes),
                        request_timeout_ms: Some(request_timeout_ms),
                    }),
                }),
            )
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.ApplyEgressPolicy"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &receipt_scope))
    }

    pub async fn reprocess_quarantined(
        &mut self,
        command_id: String,
        expected_revision: u64,
        reason: String,
        tenant_id: String,
        quarantine_ids: Vec<String>,
        expected_state: pb::QuarantineState,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let scope_metadata = json!({"kind": "tenant", "tenantId": tenant_id.clone()});
        let response = self
            .service
            .reprocess_quarantined(self.request(pb::ReprocessQuarantinedRequest {
                scope: Some(tenant_scope(tenant_id)),
                command: Some(command(command_id, Some(expected_revision), reason)),
                quarantine_ids,
                expected_state: expected_state as i32,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.ReprocessQuarantined"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn pause(
        &mut self,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
        max_duration_ms: Option<u64>,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let response = self
            .service
            .pause_admission(self.request(pb::PauseAdmissionRequest {
                scope: Some(host_scope()),
                command: Some(command(command_id, expected_revision, reason)),
                max_duration_ms,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.PauseAdmission"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn resume(
        &mut self,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let response = self
            .service
            .resume_admission(self.request(pb::ResumeAdmissionRequest {
                scope: Some(host_scope()),
                command: Some(command(command_id, expected_revision, reason)),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.ResumeAdmission"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn drain(
        &mut self,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
        deadline_ms: u64,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let limit = self
            .limits
            .with_host_deadline(Duration::from_millis(deadline_ms));
        let response = self
            .service
            .drain_host(self.request_within(
                pb::DrainHostRequest {
                    scope: Some(host_scope()),
                    command: Some(command(command_id, expected_revision, reason)),
                    deadline_ms,
                },
                limit,
            ))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.DrainHost"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn apply_config(
        &mut self,
        command_id: String,
        expected_revision: u64,
        reason: String,
        snapshot: RuntimeConfigSnapshot,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let snapshot = snapshot
            .normalized()
            .map_err(|_| HostAdminClientError::Snapshot)?;
        let snapshot = config_snapshot_to_proto(snapshot)?;
        let response = self
            .service
            .apply_config(self.request(pb::ApplyConfigRequest {
                scope: Some(host_scope()),
                command: Some(command(command_id, Some(expected_revision), reason)),
                snapshot: Some(snapshot),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.ApplyConfig"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn rollback_config(
        &mut self,
        command_id: String,
        expected_revision: u64,
        reason: String,
        revision: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let response = self
            .service
            .rollback_config(self.request(pb::RollbackConfigRequest {
                scope: Some(host_scope()),
                command: Some(command(command_id, Some(expected_revision), reason)),
                revision,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.RollbackConfig"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &json!({"kind": "host"})))
    }

    pub async fn move_workflow_tag(
        &mut self,
        scope: pb::WorkflowScope,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
        tag: String,
        target_version: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let scope_metadata = json!({
            "kind": "workflow",
            "organizationId": scope.organization_id.clone(),
            "namespace": scope.namespace.clone(),
            "environment": scope.environment.clone(),
            "workflowId": scope.workflow_id.clone(),
        });
        let response = self
            .service
            .move_workflow_tag(self.request(pb::MoveWorkflowTagRequest {
                scope: Some(workflow_scope(scope)),
                command: Some(command(command_id, expected_revision, reason)),
                tag,
                target_version,
                canary_percent: None,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.MoveWorkflowTag"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn disable_workflow_version(
        &mut self,
        scope: pb::WorkflowScope,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
        version: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let scope_metadata = json!({
            "kind": "workflow",
            "organizationId": scope.organization_id.clone(),
            "namespace": scope.namespace.clone(),
            "environment": scope.environment.clone(),
            "workflowId": scope.workflow_id.clone(),
        });
        let response = self
            .service
            .disable_workflow_version(self.request(pb::DisableWorkflowVersionRequest {
                scope: Some(workflow_scope(scope)),
                command: Some(command(command_id, expected_revision, reason)),
                version,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.DisableWorkflowVersion"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn enable_workflow_version(
        &mut self,
        scope: pb::WorkflowScope,
        command_id: String,
        expected_revision: Option<u64>,
        reason: String,
        version: String,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {command_id}");
        let scope_metadata = json!({
            "kind": "workflow",
            "organizationId": scope.organization_id.clone(),
            "namespace": scope.namespace.clone(),
            "environment": scope.environment.clone(),
            "workflowId": scope.workflow_id.clone(),
        });
        let response = self
            .service
            .enable_workflow_version(self.request(pb::EnableWorkflowVersionRequest {
                scope: Some(workflow_scope(scope)),
                command: Some(command(command_id, expected_revision, reason)),
                version,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.EnableWorkflowVersion"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn workflow_versions(
        &mut self,
        scope: pb::WorkflowScope,
        after_version: Option<String>,
        limit: u32,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .list_workflow_versions(self.request(pb::ListWorkflowVersionsRequest {
                scope: Some(workflow_scope(scope)),
                after_version,
                limit,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.ListWorkflowVersions"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "items": response.items.into_iter().map(|item| {
                json!({
                    "version": item.version,
                    "status": pb::WorkflowVersionStatus::try_from(item.status)
                        .map_or("unspecified", |status| status.as_str_name()),
                    "tags": item.tags,
                    "activeExecutions": item.active_executions,
                    "disabledReason": item.disabled_reason,
                    "disabledActor": item.disabled_actor,
                    "disabledAt": item.disabled_at,
                })
            }).collect::<Vec<_>>(),
            "nextAfter": response.next_after,
            "activeCountsApproximate": response.active_counts_approximate,
            "revision": response.revision,
        }))
    }

    pub async fn list_workers(
        &mut self,
        page_size: u32,
        page_token: Option<String>,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .list_workers(self.request(pb::ListWorkersRequest {
                scope: Some(host_scope()),
                page_size: page_size.min(100),
                page_token: page_token.unwrap_or_default(),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(RpcOperation::read("HostAdminService.ListWorkers"), &error)
            })?
            .into_inner();
        Ok(json!({
            "items": response.items.into_iter().map(|item| json!({
                "workerId": item.worker_id,
                "generation": item.generation,
                "buildId": item.build_id,
                "draining": item.draining,
                "availableSlots": item.available_slots,
                "activeLeases": item.active_leases,
                "capabilities": item.capabilities,
                "protocolRange": item.protocol_range,
                "lastSeen": item.last_seen,
            })).collect::<Vec<_>>(),
            "deploymentBuilds": response.deployment_builds.into_iter().map(DeploymentBuildProjection::into_json).collect::<Vec<_>>(),
            "nextPageToken": (!response.next_page_token.is_empty())
                .then_some(response.next_page_token),
        }))
    }

    pub async fn list_quarantined(
        &mut self,
        tenant_id: String,
        state: Option<pb::QuarantineState>,
        limit: u32,
        page_token: Option<String>,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .list_quarantined(self.request(pb::ListQuarantinedRequest {
                scope: Some(tenant_scope(tenant_id)),
                state: state.unwrap_or(pb::QuarantineState::Unspecified).into(),
                page_size: limit.clamp(1, 100),
                page_token: page_token.unwrap_or_default(),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.ListQuarantined"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "items": response.items.into_iter().map(|item| json!({
                "quarantineId": item.quarantine_id,
                "projectId": item.project_id,
                "environment": item.environment,
                "bindingId": item.binding_id,
                "bindingRevision": item.binding_revision,
                "topic": item.topic,
                "partition": item.partition,
                "offset": item.offset,
                "poisonCode": item.poison_code,
                "payloadSize": item.payload_size,
                "payloadAvailable": item.payload_available,
                "state": item.state,
                "revision": item.revision,
                "failureCode": item.failure_code,
                "quarantinedAtUnixMs": item.quarantined_at_unix_ms,
            })).collect::<Vec<_>>(),
            "nextPageToken": (!response.next_page_token.is_empty()).then_some(response.next_page_token),
        }))
    }

    pub async fn list_deployments(
        &mut self,
        organization_id: String,
        project_id: String,
        environment: String,
        limit: u32,
        page_token: Option<String>,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .list_deployments(self.request(pb::ListDeploymentsRequest {
                scope: Some(host_scope()),
                product_scope: Some(pb::DeploymentProductScope {
                    organization_id,
                    project_id,
                    environment,
                }),
                limit: limit.clamp(1, 100),
                page_token: page_token.unwrap_or_default(),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.ListDeployments"),
                    &error,
                )
            })?
            .into_inner();
        Ok(json!({
            "builds": response.builds.into_iter().map(DeploymentBuildProjection::into_json).collect::<Vec<_>>(),
            "nextPageToken": (!response.next_page_token.is_empty()).then_some(response.next_page_token),
        }))
    }

    pub async fn get_deployment(
        &mut self,
        organization_id: String,
        project_id: String,
        environment: String,
        deployment: String,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_deployment(self.request(pb::GetDeploymentRequest {
                scope: Some(host_scope()),
                product_scope: Some(pb::DeploymentProductScope {
                    organization_id,
                    project_id,
                    environment,
                }),
                deployment,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(RpcOperation::read("HostAdminService.GetDeployment"), &error)
            })?
            .into_inner();
        Ok(json!({
            "builds": response.builds.into_iter().map(DeploymentBuildProjection::into_json).collect::<Vec<_>>(),
        }))
    }

    pub async fn set_rollout_policy(
        &mut self,
        options: SetRolloutPolicyOptions,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {}", options.command_id);
        let scope_metadata = json!({
            "kind": "deploymentProduct",
            "organizationId": options.product_scope.organization_id.clone(),
            "projectId": options.product_scope.project_id.clone(),
            "environment": options.product_scope.environment.clone(),
        });
        let ProtoValue {
            kind: Some(Kind::StructValue(policy)),
        } = json_value_to_proto(options.policy).map_err(|_| HostAdminClientError::RolloutPolicy)?
        else {
            return Err(HostAdminClientError::RolloutPolicy);
        };
        let response = self
            .service
            .set_rollout_policy(self.request(pb::SetRolloutPolicyRequest {
                scope: Some(host_scope()),
                command: Some(command(
                    options.command_id,
                    Some(options.expected_revision),
                    options.reason,
                )),
                product_scope: Some(options.product_scope),
                workflow_id: options.workflow_id,
                policy: Some(policy),
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.SetRolloutPolicy"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn set_build_state(
        &mut self,
        options: SetBuildStateOptions,
    ) -> Result<Value, HostAdminClientError> {
        let receipt_query = format!("flektorctl host receipt {}", options.command_id);
        let scope_metadata = json!({
            "kind": "deploymentProduct",
            "organizationId": options.product_scope.organization_id.clone(),
            "projectId": options.product_scope.project_id.clone(),
            "environment": options.product_scope.environment.clone(),
        });
        let response = self
            .service
            .set_build_state(self.request(pb::SetBuildStateRequest {
                scope: Some(host_scope()),
                command: Some(command(
                    options.command_id,
                    Some(options.expected_revision),
                    options.reason,
                )),
                product_scope: Some(options.product_scope),
                deployment: options.deployment,
                build_id: options.build_id,
                state: options.state,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error_with_receipt(
                    RpcOperation::mutation("HostAdminService.SetBuildState"),
                    &error,
                    receipt_query,
                )
            })?
            .into_inner();
        Ok(receipt_json(response, &scope_metadata))
    }

    pub async fn receipt(
        &mut self,
        command_id: String,
        organization: Option<String>,
    ) -> Result<Value, HostAdminClientError> {
        let response = self
            .service
            .get_admin_receipt(self.request(pb::GetAdminReceiptRequest {
                scope: Some(organization.clone().map_or_else(host_scope, tenant_scope)),
                command_id,
            }))
            .await
            .map_err(|error| {
                rpc_operation_error(
                    RpcOperation::read("HostAdminService.GetAdminReceipt"),
                    &error,
                )
            })?
            .into_inner();
        let scope = organization.map_or_else(
            || json!({"kind": "host"}),
            |organization| json!({"kind": "tenant", "organization": organization}),
        );
        Ok(receipt_json(response, &scope))
    }

    fn request<T>(&self, message: T) -> Request<T> {
        self.request_within(message, self.limits.response)
    }

    fn request_within<T>(&self, message: T, limit: Duration) -> Request<T> {
        let mut request = Request::new(message);
        request.set_timeout(limit);
        request
            .metadata_mut()
            .insert("authorization", self.token.clone());
        request
    }
}

struct DeploymentBuildProjection;

impl DeploymentBuildProjection {
    fn into_json(build: pb::DeploymentBuild) -> Value {
        json!({
        "organizationId": build.product_scope.as_ref().map(|scope| scope.organization_id.clone()),
        "projectId": build.product_scope.as_ref().map(|scope| scope.project_id.clone()),
        "environment": build.product_scope.as_ref().map(|scope| scope.environment.clone()),
        "deployment": build.deployment,
        "buildId": build.build_id,
        "contractDigest": build.contract_digest,
        "capabilities": build.capabilities,
        "workflows": build.workflows.into_iter().map(|workflow| json!({
            "workflowId": workflow.workflow_id,
            "version": workflow.version,
            "manifestDigest": workflow.manifest_digest,
        })).collect::<Vec<_>>(),
        "protocolMinMajor": build.protocol_min_major,
        "protocolMaxExclusiveMajor": build.protocol_max_exclusive_major,
        "state": build.state,
        "revision": build.revision,
        "connectedWorkers": build.connected_workers,
        "createdAt": build.created_at,
        "updatedAt": build.updated_at,
        })
    }
}

fn host_scope() -> pb::HostAdminScope {
    pb::HostAdminScope {
        selector: Some(pb::host_admin_scope::Selector::Host(pb::HostScope {})),
    }
}

fn tenant_scope(tenant_id: String) -> pb::HostAdminScope {
    pb::HostAdminScope {
        selector: Some(pb::host_admin_scope::Selector::Tenant(pb::TenantScope {
            tenant_id,
        })),
    }
}

fn workflow_scope(scope: pb::WorkflowScope) -> pb::HostAdminScope {
    pb::HostAdminScope {
        selector: Some(pb::host_admin_scope::Selector::Workflow(scope)),
    }
}

fn command(
    command_id: String,
    expected_revision: Option<u64>,
    reason: String,
) -> pb::AdminCommandMetadata {
    pb::AdminCommandMetadata {
        command_id,
        expected_revision,
        reason,
    }
}

fn receipt_json(receipt: pb::AdminReceipt, scope: &Value) -> Value {
    let actor = json!({
        "subject": receipt.actor_subject,
        "kind": receipt.actor_kind,
    });
    json!({
        "scope": scope,
        "commandId": receipt.command_id,
        "expectedRevision": receipt.expected_revision,
        "principal": actor,
        "receipt": {
            "fingerprint": receipt.fingerprint,
            "state": pb::AdminCommandState::try_from(receipt.state)
                .map_or("unspecified", |state| state.as_str_name()),
            "appliedRevision": receipt.applied_revision,
            "actor": actor,
            "durable": receipt.durable,
            "rejection": receipt.rejection.map(|rejection| json!({
                "code": rejection.code,
                "keys": rejection.keys,
            })),
            "pendingRestartPaths": receipt.pending_restart_paths,
        },
    })
}

fn config_snapshot_to_proto(
    snapshot: RuntimeConfigSnapshot,
) -> Result<pb::RuntimeConfigSnapshot, HostAdminClientError> {
    let values = snapshot
        .values
        .into_iter()
        .map(|(key, value)| Ok((key, json_value_to_proto(value)?)))
        .collect::<Result<_, HostAdminClientError>>()?;
    Ok(pb::RuntimeConfigSnapshot {
        schema_version: snapshot.schema_version,
        revision: snapshot.revision,
        values: Some(Struct { fields: values }),
        fingerprint: snapshot.fingerprint,
        loaded_at: snapshot
            .loaded_at
            .map_or_else(String::new, |value| value.to_rfc3339()),
    })
}

fn json_value_to_proto(value: Value) -> Result<ProtoValue, HostAdminClientError> {
    let kind = match value {
        Value::Null => Kind::NullValue(0),
        Value::Bool(value) => Kind::BoolValue(value),
        Value::Number(value) => {
            Kind::NumberValue(value.as_f64().ok_or(HostAdminClientError::Snapshot)?)
        }
        Value::String(value) => Kind::StringValue(value),
        Value::Array(values) => Kind::ListValue(ListValue {
            values: values
                .into_iter()
                .map(json_value_to_proto)
                .collect::<Result<_, _>>()?,
        }),
        Value::Object(values) => Kind::StructValue(Struct {
            fields: values
                .into_iter()
                .map(|(key, value)| Ok((key, json_value_to_proto(value)?)))
                .collect::<Result<_, HostAdminClientError>>()?,
        }),
    };
    Ok(ProtoValue { kind: Some(kind) })
}

fn rpc_operation_error(operation: RpcOperation, status: &Status) -> HostAdminClientError {
    HostAdminClientError::Rpc(Box::new(HostRpcFailure::from_status(operation, status)))
}

fn rpc_operation_error_with_receipt(
    operation: RpcOperation,
    status: &Status,
    receipt_query: String,
) -> HostAdminClientError {
    HostAdminClientError::Rpc(Box::new(
        HostRpcFailure::from_status(operation, status).with_receipt_query(receipt_query),
    ))
}

pub fn new_command_id() -> String {
    Uuid::new_v4().to_string()
}
