use std::collections::BTreeSet;
use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
#[cfg(feature = "egress")]
use std::time::Duration;
use tonic::metadata::Ascii as MetadataAscii;

use chrono::{DateTime, Utc};
use prost_types::{ListValue, Struct, Value as ProtoValue, value::Kind};
use serde_json::{Value, from_value};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::client::FlektorError;
use flektor_contracts::configuration::RuntimeConfigSnapshot;
use flektor_contracts::domain::context::{Capability, Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::deployment::{
    BuildState, DeploymentBuild, DeploymentId, SupportedWorkflow,
};
use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError as ErrorEnvelope};
pub use flektor_contracts::domain::runtime::TenantUsageSnapshot;
use flektor_contracts::domain::runtime::{
    AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminReceipt,
    AdminReceiptDurability, AdminScope, AdminSelector, AdminState, AdminStatusSnapshot,
    OffboardingArchivePolicy, OffboardingRunningPolicy, QuarantineState, RequestFingerprint,
    RuntimeConfigRejection, TenantOffboardingCounts, TenantOffboardingPreview,
    TenantOffboardingReceipt, TenantOffboardingStage, TenantOffboardingStageReceipt,
    TenantQuotaConsumption, TenantQuotaUsage, TenantUsageWindow,
};
use flektor_contracts::domain::utils::{Version, VersionRange};
use flektor_contracts::domain::workflow::SourceBindingRef;
use flektor_contracts::ports::MAX_QUARANTINE_LIST_PAGE_SIZE;
#[cfg(feature = "egress")]
use flektor_contracts::ports::OriginRule;
#[cfg(feature = "egress")]
use flektor_contracts::ports::TenantEgressPolicySnapshot;
use flektor_contracts::ports::{EgressPolicy, TenantOperatorAllowSet, TenantOperatorGrant};
pub use flektor_contracts::ports::{QuarantinePage, QuarantinedIngressSummary};

#[derive(Clone, Debug, PartialEq, Eq)]
/// Typed lifecycle state returned for a registered workflow version.
#[non_exhaustive]
#[allow(missing_docs)]
pub enum WorkflowVersionStatus {
    /// Version is enabled for new executions.
    Active,
    /// Version is disabled for new executions with its audit metadata.
    Disabled {
        reason: String,
        actor: String,
        changed_at: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A registered workflow version and its start-admission state.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct WorkflowVersionSummary {
    pub version: Version,
    pub status: WorkflowVersionStatus,
    pub tags: Vec<String>,
    pub active_executions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A bounded page of registered workflow versions.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct WorkflowVersionPage {
    pub items: Vec<WorkflowVersionSummary>,
    pub next_after: Option<Version>,
    pub active_counts_approximate: bool,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A worker descriptor returned by the Host administration API.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct WorkerSummary {
    pub worker_id: String,
    pub generation: u64,
    pub build_id: String,
    pub draining: bool,
    pub available_slots: u32,
    pub active_leases: u32,
    pub capabilities: Vec<String>,
    pub protocol_range: String,
    pub last_seen: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A bounded page of workers visible to the selected administration scope.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct WorkerPage {
    pub items: Vec<WorkerSummary>,
    pub next_page_token: Option<String>,
    pub deployment_builds: Vec<DeploymentBuild>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A bounded page of deployment builds.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct DeploymentBuildPage {
    pub builds: Vec<DeploymentBuild>,
    pub next_page_token: Option<String>,
}

impl WorkerPage {
    fn from_proto(response: pb::ListWorkersResponse) -> Result<Self, FlektorError> {
        let items = response
            .items
            .into_iter()
            .map(|item| WorkerSummary {
                worker_id: item.worker_id,
                generation: item.generation,
                build_id: item.build_id,
                draining: item.draining,
                available_slots: item.available_slots,
                active_leases: item.active_leases,
                capabilities: item.capabilities,
                protocol_range: item.protocol_range,
                last_seen: item.last_seen,
            })
            .collect();
        Ok(Self {
            items,
            next_page_token: (!response.next_page_token.is_empty())
                .then_some(response.next_page_token),
            deployment_builds: response
                .deployment_builds
                .into_iter()
                .map(deployment_build_from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

fn deployment_build_from_proto(
    value: pb::DeploymentBuild,
) -> Result<DeploymentBuild, FlektorError> {
    let scope = value
        .product_scope
        .ok_or_else(|| FlektorError::Host("Host admin response is invalid".into()))?;
    let scope = ProductScope::new(scope.organization_id, scope.project_id, scope.environment)
        .map_err(core_error)?;
    let deployment = DeploymentId::new(scope, value.deployment).map_err(core_error)?;
    let state = match value.state.as_str() {
        "registered" => BuildState::Registered,
        "ready" => BuildState::Ready,
        "draining" => BuildState::Draining,
        "retired" => BuildState::Retired,
        _ => return Err(FlektorError::Host("Host admin response is invalid".into())),
    };
    let capabilities = value
        .capabilities
        .into_iter()
        .map(Capability::new)
        .collect::<Result<_, _>>()
        .map_err(core_error)?;
    let workflows = value
        .workflows
        .into_iter()
        .map(|workflow| SupportedWorkflow {
            workflow_id: workflow.workflow_id,
            version: workflow.version,
            manifest_digest: workflow.manifest_digest,
        })
        .collect();
    let created_at = chrono::DateTime::parse_from_rfc3339(&value.created_at)
        .map_err(|_| FlektorError::Host("Host admin response is invalid".into()))?
        .to_utc();
    let updated_at = chrono::DateTime::parse_from_rfc3339(&value.updated_at)
        .map_err(|_| FlektorError::Host("Host admin response is invalid".into()))?
        .to_utc();
    let build = DeploymentBuild {
        deployment,
        build_id: value.build_id,
        contract_digest: value.contract_digest,
        capabilities,
        workflows,
        protocol_range: VersionRange::new(
            Version::new(value.protocol_min_major, 0, 0),
            Version::new(value.protocol_max_exclusive_major, 0, 0),
        ),
        state,
        revision: value.revision,
        connected_workers: value.connected_workers,
        created_at,
        updated_at,
    };
    build.validate().map_err(core_error)?;
    Ok(build)
}
use flektor_host::protocol_impl::flektor_admin_v1 as pb;

/// Endpoint and bearer credential for the Host administration service.
#[derive(Clone, Eq, PartialEq)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct HostAdminClientOptions {
    pub endpoint: String,
    pub token: String,
}

impl FmtDebug for HostAdminClientOptions {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter
            .debug_struct("HostAdminClientOptions")
            .field("endpoint_configured", &!self.endpoint.is_empty())
            .field("token", &"<redacted>")
            .finish()
    }
}

impl HostAdminClientOptions {
    /// Creates connection options for a Host administration endpoint.
    pub fn new(endpoint: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            token: token.into(),
        }
    }

    fn validate(&self) -> Result<(), FlektorError> {
        let endpoint = url::Url::parse(&self.endpoint)
            .map_err(|_| invalid_admin_input("administrative endpoint is invalid"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !matches!(endpoint.path(), "" | "/")
        {
            return Err(invalid_admin_input("administrative endpoint is invalid"));
        }
        if self.token.trim().is_empty() || self.token.trim() != self.token {
            return Err(invalid_admin_input("administrative credential is invalid"));
        }
        Ok(())
    }
}

#[derive(Clone)]
#[non_exhaustive]
/// Authenticated client for scoped Host administration operations.
pub struct HostAdminClient {
    client: pb::host_admin_service_client::HostAdminServiceClient<Channel>,
    authorization: MetadataValue<MetadataAscii>,
}

impl HostAdminClient {
    /// Connects to the administration endpoint after validating its URL and credential.
    pub async fn connect(options: HostAdminClientOptions) -> Result<Self, FlektorError> {
        options.validate()?;
        let endpoint = Endpoint::from_shared(options.endpoint)
            .map_err(|_| invalid_admin_input("administrative endpoint is invalid"))?;
        let channel = endpoint
            .connect()
            .await
            .map_err(|_| FlektorError::Host("Host administration connection failed".into()))?;
        let authorization = MetadataValue::try_from(format!("Bearer {}", options.token))
            .map_err(|_| invalid_admin_input("administrative credential is invalid"))?;
        Ok(Self {
            client: pb::host_admin_service_client::HostAdminServiceClient::new(channel),
            authorization,
        })
    }

    /// Retrieves the current administration status for the selected scope.
    pub async fn status(
        &mut self,
        selector: AdminSelector,
    ) -> Result<AdminStatusSnapshot, FlektorError> {
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .get_admin_status(self.request(pb::GetAdminStatusRequest {
                scope: Some(selector_to_proto(&selector)),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        Ok(AdminStatusSnapshot {
            admission_paused: response.admission_paused,
            admission_revision: response.admission_revision,
            in_flight: response.in_flight,
            membership_active: response.membership_active,
            accepted_tokens_revision: response.accepted_tokens_revision,
            token_overlap_active: response.token_overlap_active,
            next_token_not_after: response
                .next_token_not_after_unix_ms
                .map(|timestamp| {
                    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(timestamp)
                        .ok_or_else(|| FlektorError::Host("Host admin response is invalid".into()))
                })
                .transpose()?,
            engine_accepted_tokens_revision: response.engine_accepted_tokens_revision,
            engine_token_overlap_active: response.engine_token_overlap_active,
            engine_next_token_not_after: response
                .engine_next_token_not_after_unix_ms
                .map(|timestamp| {
                    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(timestamp)
                        .ok_or_else(|| FlektorError::Host("Host admin response is invalid".into()))
                })
                .transpose()?,
            session_revocations_revision: response.session_revocations_revision,
            egress_policy_revision: response.egress_policy_revision,
            tenant_egress_policy_revision: response.tenant_egress_policy_revision,
            tenant_operator_allow_set_revision: response.tenant_operator_allow_set_revision,
            deployment_builds: response
                .deployment_builds
                .into_iter()
                .map(deployment_build_from_proto)
                .collect::<Result<_, _>>()?,
        })
    }

    /// Configure the organization-wide execution, start-rate, and activation quotas.
    pub async fn set_tenant_quota(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let limits = match &command.body {
            AdminCommandBody::SetTenantQuota { limits } => limits.clone(),
            _ => {
                return Err(invalid_admin_input(
                    "quota update requires a tenant quota command",
                ));
            }
        };
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "tenant quota updates require a tenant selector",
            ));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .set_tenant_quota(self.request(pb::SetTenantQuotaRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                max_concurrent_executions: limits.max_concurrent_executions,
                max_starts_per_minute: limits.max_starts_per_minute,
                max_concurrent_activations: limits.max_concurrent_activations,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Read bounded usage and current quota consumption for one organization.
    pub async fn get_tenant_usage(
        &mut self,
        selector: AdminSelector,
        window: TenantUsageWindow,
    ) -> Result<TenantUsageSnapshot, FlektorError> {
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "tenant usage requires a tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .get_tenant_usage(self.request(pb::GetTenantUsageRequest {
                scope: Some(selector_to_proto(&selector)),
                window: window.as_str().into(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        let invalid = || FlektorError::Host("Host admin usage response is invalid".into());
        let window = match response.window.as_str() {
            "PT1H" => TenantUsageWindow::Hour,
            "PT24H" => TenantUsageWindow::Day,
            "P7D" => TenantUsageWindow::Week,
            "P30D" => TenantUsageWindow::Month,
            _ => return Err(invalid()),
        };
        let quotas = response.quotas.ok_or_else(invalid)?;
        let quota_usage = |usage: Option<pb::TenantQuotaUsage>| {
            usage.map(|usage| TenantQuotaUsage {
                used: usage.used,
                limit: usage.limit,
            })
        };
        Ok(TenantUsageSnapshot {
            organization: response.organization,
            window,
            window_start: DateTime::parse_from_rfc3339(&response.window_start)
                .map_err(|_| invalid())?
                .with_timezone(&Utc),
            window_end: DateTime::parse_from_rfc3339(&response.window_end)
                .map_err(|_| invalid())?
                .with_timezone(&Utc),
            executions_started: response.executions_started,
            executions_running: response.executions_running,
            executions_succeeded: response.executions_succeeded,
            executions_failed: response.executions_failed,
            activations: response.activations,
            activation_seconds: response.activation_seconds,
            quotas: TenantQuotaConsumption {
                max_concurrent_executions: quota_usage(quotas.max_concurrent_executions),
                max_starts_per_minute: quota_usage(quotas.max_starts_per_minute),
                max_concurrent_activations: quota_usage(quotas.max_concurrent_activations),
            },
        })
    }

    /// Read the effective operator allow-set configured for one organization.
    pub async fn get_tenant_operator_allow_set(
        &mut self,
        selector: AdminSelector,
    ) -> Result<TenantOperatorAllowSet, FlektorError> {
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "operator allow-set reads require a tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .get_tenant_operator_allow_set(self.request(pb::GetTenantOperatorAllowSetRequest {
                scope: Some(selector_to_proto(&selector)),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        let operators = response
            .operators
            .into_iter()
            .map(|grant| TenantOperatorGrant {
                kind: grant.kind,
                package_id: grant.package_id,
            })
            .collect::<BTreeSet<_>>();
        let snapshot = TenantOperatorAllowSet {
            revision: response.revision,
            operators: if response.inherits_host_default {
                None
            } else {
                Some(operators)
            },
        };
        snapshot.validate().map_err(core_error)?;
        Ok(snapshot)
    }

    /// Replace one organization's operator allow-set using its compare-and-set revision.
    pub async fn set_tenant_operator_allow_set(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let request = set_tenant_operator_allow_set_request(&selector, command)?;
        let response = self
            .client
            .set_tenant_operator_allow_set(self.request(request))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    #[cfg(feature = "egress")]
    /// Read one organization's egress policy and inheritance mode.
    #[cfg_attr(docsrs, doc(cfg(feature = "egress")))]
    /// Reads the effective tenant egress policy for an organization.
    pub async fn get_tenant_egress_policy(
        &mut self,
        selector: AdminSelector,
    ) -> Result<TenantEgressPolicySnapshot, FlektorError> {
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "egress policy reads require a tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .get_tenant_egress_policy(self.request(pb::GetTenantEgressPolicyRequest {
                scope: Some(selector_to_proto(&selector)),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        let policy = response.policy.map(egress_policy_from_proto).transpose()?;
        Ok(TenantEgressPolicySnapshot {
            revision: response.revision,
            policy,
            inherits_host_default: response.inherits_host_default,
        })
    }

    /// Preview organization offboarding and return its scoped digest and affected counts.
    pub async fn preview_organization_offboarding(
        &mut self,
        selector: AdminSelector,
        running_policy: OffboardingRunningPolicy,
        archive_policy: OffboardingArchivePolicy,
    ) -> Result<TenantOffboardingPreview, FlektorError> {
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "organization offboarding requires a tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .preview_organization_offboarding(self.request(
                pb::PreviewOrganizationOffboardingRequest {
                    scope: Some(selector_to_proto(&selector)),
                    running_policy: offboarding_running_policy_name(running_policy).into(),
                    archive_policy: offboarding_archive_policy_name(archive_policy).into(),
                },
            ))
            .await
            .map_err(map_status)?
            .into_inner();
        offboarding_preview_from_proto(response).map_err(core_error)
    }

    /// Apply an offboarding preview with the stable command and digest supplied by the caller.
    pub async fn offboard_organization(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let AdminCommandBody::OffboardOrganization {
            preview_id,
            preview_digest,
            running_policy,
            archive_policy,
            wait_timeout_ms,
        } = &command.body
        else {
            return Err(invalid_admin_input(
                "organization offboarding requires an offboarding command",
            ));
        };
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "organization offboarding requires a tenant selector",
            ));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let preview_id = preview_id.clone();
        let preview_digest = preview_digest.clone();
        let running_policy = offboarding_running_policy_name(*running_policy).to_owned();
        let archive_policy = offboarding_archive_policy_name(*archive_policy).to_owned();
        let wait_timeout_ms = *wait_timeout_ms;
        let response = self
            .client
            .offboard_organization(self.request(pb::OffboardOrganizationRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                preview_id,
                preview_digest,
                running_policy,
                archive_policy,
                wait_timeout_ms,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Read the durable per-stage receipt for an offboarding preview.
    pub async fn get_organization_offboarding_receipt(
        &mut self,
        selector: AdminSelector,
        preview_id: impl Into<String>,
    ) -> Result<TenantOffboardingReceipt, FlektorError> {
        if !matches!(&selector, AdminSelector::Tenant { .. }) {
            return Err(invalid_admin_input(
                "organization offboarding requires a tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .get_organization_offboarding_receipt(self.request(
                pb::GetOrganizationOffboardingReceiptRequest {
                    scope: Some(selector_to_proto(&selector)),
                    preview_id: preview_id.into(),
                },
            ))
            .await
            .map_err(map_status)?
            .into_inner();
        offboarding_receipt_from_proto(response).map_err(core_error)
    }

    /// Replaces the accepted bearer-token set for the selected scope.
    pub async fn set_accepted_tokens(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let request = set_accepted_tokens_request(&selector, command)?;
        let response = self
            .client
            .set_accepted_tokens(self.request(request))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Revokes a session under the selected administration scope.
    pub async fn revoke_session(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let request = revoke_session_request(&selector, command)?;
        let response = self
            .client
            .revoke_session(self.request(request))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Applies an egress policy update using its scoped administrative command.
    pub async fn apply_egress_policy(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let request = apply_egress_policy_request(&selector, command)?;
        let response = self
            .client
            .apply_egress_policy(self.request(request))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    fn quarantined_from_proto(
        item: pb::QuarantinedRecord,
    ) -> Result<QuarantinedIngressSummary, FlektorError> {
        let state = match item.state.as_str() {
            "quarantined" => QuarantineState::Quarantined,
            "processing" => QuarantineState::Processing,
            "reprocessed" => QuarantineState::Reprocessed,
            "failed" => QuarantineState::Failed,
            _ => return Err(invalid_admin_input("quarantine state is invalid")),
        };
        let quarantined_at = DateTime::from_timestamp_millis(item.quarantined_at_unix_ms)
            .ok_or_else(|| invalid_admin_input("quarantine timestamp is invalid"))?;
        let scope = ProductScope::new(item.organization_id, item.project_id, item.environment)
            .map_err(core_error)?;
        Ok(QuarantinedIngressSummary {
            quarantine_id: item.quarantine_id,
            binding: SourceBindingRef {
                scope,
                binding_id: item.binding_id,
                revision: item.binding_revision,
            },
            topic: item.topic,
            partition: item.partition,
            offset: item.offset,
            poison_code: item.poison_code,
            payload_size: item.payload_size,
            payload_available: item.payload_available,
            state,
            revision: item.revision,
            failure_code: item.failure_code,
            quarantined_at,
        })
    }

    /// Lists the quarantine records of one tenant, without their payloads.
    ///
    /// The selector must be a tenant selector. Pass `None` as `state` to list every state.
    pub async fn list_quarantined(
        &mut self,
        selector: AdminSelector,
        state: Option<QuarantineState>,
        limit: u32,
        page_token: Option<&str>,
    ) -> Result<QuarantinePage, FlektorError> {
        selector.validate().map_err(core_error)?;
        let state = match state {
            None => pb::QuarantineState::Unspecified,
            Some(QuarantineState::Quarantined) => pb::QuarantineState::Quarantined,
            Some(QuarantineState::Failed) => pb::QuarantineState::Failed,
            Some(_) => return Err(invalid_admin_input("quarantine state cannot be filtered")),
        };
        let response = self
            .client
            .list_quarantined(self.request(pb::ListQuarantinedRequest {
                scope: Some(selector_to_proto(&selector)),
                state: state.into(),
                page_size: limit.clamp(1, MAX_QUARANTINE_LIST_PAGE_SIZE),
                page_token: page_token.unwrap_or_default().to_owned(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        Ok(QuarantinePage {
            items: response
                .items
                .into_iter()
                .map(Self::quarantined_from_proto)
                .collect::<Result<Vec<_>, _>>()?,
            next_after: (!response.next_page_token.is_empty()).then_some(response.next_page_token),
        })
    }

    /// Reprocesses quarantined ingress records through the authenticated Host admin service.
    ///
    /// The command must use a tenant selector, a valid expected quarantine state, and the
    /// idempotent command metadata required by the admin protocol.
    pub async fn reprocess_quarantined(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let request = reprocess_quarantined_request(&selector, command)?;
        let response = self
            .client
            .reprocess_quarantined(self.request(request))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Pauses admission of new workflow executions for the selected scope.
    pub async fn pause(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let max_duration_ms = match &command.body {
            AdminCommandBody::PauseAdmission { max_duration_ms } => *max_duration_ms,
            _ => return Err(invalid_admin_input("pause requires a pause command")),
        };
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .pause_admission(self.request(pb::PauseAdmissionRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                max_duration_ms,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Resumes workflow admission for the selected scope.
    pub async fn resume(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        if !matches!(&command.body, AdminCommandBody::ResumeAdmission) {
            return Err(invalid_admin_input("resume requires a resume command"));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .resume_admission(self.request(pb::ResumeAdmissionRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Drains active work under the selected scope according to the supplied command.
    pub async fn drain(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let deadline_ms = match &command.body {
            AdminCommandBody::DrainHost { deadline_ms } => *deadline_ms,
            _ => return Err(invalid_admin_input("drain requires a drain command")),
        };
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .drain_host(self.request(pb::DrainHostRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                deadline_ms,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Move a workflow tag after validating the requested admin command.
    pub async fn move_workflow_tag(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let (tag, target_version) = match &command.body {
            AdminCommandBody::MoveWorkflowTag {
                tag,
                target_version,
            } => (tag.clone(), target_version.to_string()),
            _ => {
                return Err(invalid_admin_input(
                    "tag move requires a workflow tag command",
                ));
            }
        };
        if !matches!(&selector, AdminSelector::Workflow { .. }) {
            return Err(invalid_admin_input("tag move requires a workflow selector"));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .move_workflow_tag(self.request(pb::MoveWorkflowTagRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                tag,
                target_version,
                canary_percent: None,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Disable a version for new starts without changing pinned executions.
    pub async fn disable_workflow_version(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let version = match &command.body {
            AdminCommandBody::DisableWorkflowVersion { version } => version.to_string(),
            _ => {
                return Err(invalid_admin_input(
                    "disable requires a workflow disable command",
                ));
            }
        };
        if !matches!(&selector, AdminSelector::Workflow { .. }) {
            return Err(invalid_admin_input("disable requires a workflow selector"));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .disable_workflow_version(self.request(pb::DisableWorkflowVersionRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                version,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Re-enable a version for new starts.
    pub async fn enable_workflow_version(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let version = match &command.body {
            AdminCommandBody::EnableWorkflowVersion { version } => version.to_string(),
            _ => {
                return Err(invalid_admin_input(
                    "enable requires a workflow enable command",
                ));
            }
        };
        if !matches!(&selector, AdminSelector::Workflow { .. }) {
            return Err(invalid_admin_input("enable requires a workflow selector"));
        }
        command.validate_mutation().map_err(core_error)?;
        selector.validate().map_err(core_error)?;
        let response = self
            .client
            .enable_workflow_version(self.request(pb::EnableWorkflowVersionRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                version,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Applies a runtime configuration update to the selected scope.
    pub async fn apply_config(
        &mut self,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let snapshot = match &command.body {
            AdminCommandBody::ApplyConfig { snapshot } => snapshot.clone(),
            _ => {
                return Err(invalid_admin_input(
                    "apply requires a configuration snapshot",
                ));
            }
        };
        command.validate_mutation().map_err(core_error)?;
        let snapshot = from_value(snapshot)
            .map_err(|_| invalid_admin_input("runtime config snapshot is invalid"))?;
        let snapshot = Self::config_snapshot_to_proto(snapshot).map_err(core_error)?;
        let response = self
            .client
            .apply_config(self.request(pb::ApplyConfigRequest {
                scope: Some(selector_to_proto(&AdminSelector::Host)),
                command: Some(command_to_proto(command)),
                snapshot: Some(snapshot),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Rolls back runtime configuration to the supplied prior revision.
    pub async fn rollback_config(
        &mut self,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        let revision = match &command.body {
            AdminCommandBody::RollbackConfig { revision } => revision.clone(),
            _ => {
                return Err(invalid_admin_input(
                    "rollback requires a configuration revision",
                ));
            }
        };
        command.validate_mutation().map_err(core_error)?;
        let response = self
            .client
            .rollback_config(self.request(pb::RollbackConfigRequest {
                scope: Some(selector_to_proto(&AdminSelector::Host)),
                command: Some(command_to_proto(command)),
                revision,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// List a bounded page of workflow versions, tags, and approximate active usage.
    pub async fn workflow_versions(
        &mut self,
        selector: AdminSelector,
        after: Option<Version>,
        limit: usize,
    ) -> Result<WorkflowVersionPage, FlektorError> {
        if !matches!(&selector, AdminSelector::Workflow { .. }) {
            return Err(invalid_admin_input(
                "version listing requires a workflow selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let limit = u32::try_from(limit.min(100))
            .map_err(|_| invalid_domain_admin_receipt("workflow version page limit"))
            .map_err(core_error)?;
        let response = self
            .client
            .list_workflow_versions(self.request(pb::ListWorkflowVersionsRequest {
                scope: Some(selector_to_proto(&selector)),
                after_version: after.map(|version| version.to_string()),
                limit,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        let mut items = Vec::with_capacity(response.items.len());
        for item in response.items {
            let version = item
                .version
                .parse()
                .map_err(|_| core_error(invalid_domain_admin_receipt("workflow version")))?;
            let status = match pb::WorkflowVersionStatus::try_from(item.status)
                .map_err(|_| core_error(invalid_domain_admin_receipt("workflow version status")))?
            {
                pb::WorkflowVersionStatus::Active => WorkflowVersionStatus::Active,
                pb::WorkflowVersionStatus::Disabled => WorkflowVersionStatus::Disabled {
                    reason: item.disabled_reason.ok_or_else(|| {
                        core_error(invalid_domain_admin_receipt("disabled reason"))
                    })?,
                    actor: item.disabled_actor.ok_or_else(|| {
                        core_error(invalid_domain_admin_receipt("disabled actor"))
                    })?,
                    changed_at: item
                        .disabled_at
                        .clone()
                        .ok_or_else(|| core_error(invalid_domain_admin_receipt("disabled time")))?,
                },
                pb::WorkflowVersionStatus::Unspecified => {
                    return Err(core_error(invalid_domain_admin_receipt(
                        "workflow version status",
                    )));
                }
            };
            items.push(WorkflowVersionSummary {
                version,
                status,
                tags: item.tags,
                active_executions: item.active_executions,
            });
        }
        let next_after = response
            .next_after
            .map(|version| {
                version
                    .parse()
                    .map_err(|_| core_error(invalid_domain_admin_receipt("next version cursor")))
            })
            .transpose()?;
        Ok(WorkflowVersionPage {
            items,
            next_after,
            active_counts_approximate: response.active_counts_approximate,
            revision: response.revision,
        })
    }

    /// List a bounded page of workers visible to a host or tenant selector.
    pub async fn list_workers(
        &mut self,
        selector: AdminSelector,
        page_size: usize,
        page_token: Option<String>,
    ) -> Result<WorkerPage, FlektorError> {
        if matches!(&selector, AdminSelector::Workflow { .. }) {
            return Err(invalid_admin_input(
                "worker listing requires a host or tenant selector",
            ));
        }
        selector.validate().map_err(core_error)?;
        let page_size = u32::try_from(page_size.clamp(1, 100))
            .map_err(|_| invalid_admin_input("worker page size is invalid"))?;
        let response = self
            .client
            .list_workers(self.request(pb::ListWorkersRequest {
                scope: Some(selector_to_proto(&selector)),
                page_size,
                page_token: page_token.unwrap_or_default(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        WorkerPage::from_proto(response)
    }

    /// Retrieves one deployment build by its stable identifier.
    pub async fn get_deployment(
        &mut self,
        selector: AdminSelector,
        deployment: DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, FlektorError> {
        selector.validate().map_err(core_error)?;
        deployment.validate().map_err(core_error)?;
        let response = self
            .client
            .get_deployment(self.request(pb::GetDeploymentRequest {
                scope: Some(selector_to_proto(&selector)),
                product_scope: Some(product_scope_to_proto(&deployment.scope)),
                deployment: deployment.name,
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        response
            .builds
            .into_iter()
            .map(deployment_build_from_proto)
            .collect()
    }

    /// Lists deployment builds using a bounded page size and continuation token.
    pub async fn list_deployments(
        &mut self,
        selector: AdminSelector,
        scope: ProductScope,
        limit: usize,
        page_token: Option<&str>,
    ) -> Result<DeploymentBuildPage, FlektorError> {
        selector.validate().map_err(core_error)?;
        scope.validate().map_err(core_error)?;
        let limit = u32::try_from(limit.clamp(1, 100))
            .map_err(|_| invalid_admin_input("deployment page limit is invalid"))?;
        let response = self
            .client
            .list_deployments(self.request(pb::ListDeploymentsRequest {
                scope: Some(selector_to_proto(&selector)),
                product_scope: Some(product_scope_to_proto(&scope)),
                limit,
                page_token: page_token.unwrap_or_default().to_owned(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        let builds = response
            .builds
            .into_iter()
            .map(deployment_build_from_proto)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(DeploymentBuildPage {
            builds,
            next_page_token: (!response.next_page_token.is_empty())
                .then_some(response.next_page_token),
        })
    }

    /// Updates the rollout policy for the selected deployment scope.
    pub async fn set_rollout_policy(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        selector.validate().map_err(core_error)?;
        let (scope, workflow_id, policy) = match &command.body {
            AdminCommandBody::SetRolloutPolicy {
                scope,
                workflow_id,
                policy,
            } => (scope.clone(), workflow_id.clone(), policy.clone()),
            _ => return Err(invalid_admin_input("rollout policy command is required")),
        };
        command.validate_mutation().map_err(core_error)?;
        let policy = serde_json::to_value(policy)
            .map_err(|_| invalid_admin_input("rollout policy is invalid"))?;
        let policy = Self::json_to_struct(policy).map_err(core_error)?;
        let response = self
            .client
            .set_rollout_policy(self.request(pb::SetRolloutPolicyRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                product_scope: Some(product_scope_to_proto(&scope)),
                workflow_id,
                policy: Some(policy),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Changes a deployment build's lifecycle state.
    pub async fn set_build_state(
        &mut self,
        selector: AdminSelector,
        command: AdminCommand<AdminCommandBody>,
    ) -> Result<AdminReceipt, FlektorError> {
        selector.validate().map_err(core_error)?;
        let (deployment, build_id, state) = match &command.body {
            AdminCommandBody::SetBuildState {
                deployment,
                build_id,
                state,
            } => (deployment.clone(), build_id.clone(), *state),
            _ => return Err(invalid_admin_input("build state command is required")),
        };
        command.validate_mutation().map_err(core_error)?;
        let state = match state {
            BuildState::Registered => {
                return Err(invalid_admin_input(
                    "registered is not a mutable build state",
                ));
            }
            BuildState::Ready => "ready",
            BuildState::Draining => "draining",
            BuildState::Retired => "retired",
        };
        let response = self
            .client
            .set_build_state(self.request(pb::SetBuildStateRequest {
                scope: Some(selector_to_proto(&selector)),
                command: Some(command_to_proto(command)),
                product_scope: Some(product_scope_to_proto(&deployment.scope)),
                deployment: deployment.name,
                build_id,
                state: state.into(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    /// Retrieves the durable receipt for an administrative command.
    pub async fn receipt(
        &mut self,
        scope: AdminScope,
        command_id: AdminCommandId,
    ) -> Result<AdminReceipt, FlektorError> {
        scope.validate().map_err(core_error)?;
        command_id.validate().map_err(core_error)?;
        let response = self
            .client
            .get_admin_receipt(self.request(pb::GetAdminReceiptRequest {
                scope: Some(scope_to_proto(scope)),
                command_id: command_id.as_str().to_owned(),
            }))
            .await
            .map_err(map_status)?
            .into_inner();
        receipt_from_proto(response).map_err(core_error)
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request
            .metadata_mut()
            .insert("authorization", self.authorization.clone());
        request
    }

    fn config_snapshot_to_proto(
        snapshot: RuntimeConfigSnapshot,
    ) -> Result<pb::RuntimeConfigSnapshot, CoreError> {
        let encoded = serde_json::to_vec(&snapshot).map_err(|_| CoreError::InvalidCommand {
            reason: "runtime config snapshot is invalid".into(),
        })?;
        if encoded.len() > 48 * 1024 {
            return Err(CoreError::InvalidCommand {
                reason: "runtime config snapshot is too large".into(),
            });
        }
        let values = snapshot
            .values
            .into_iter()
            .map(|(key, value)| Ok((key, Self::json_value_to_proto(value)?)))
            .collect::<Result<_, CoreError>>()?;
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

    fn json_value_to_proto(value: Value) -> Result<ProtoValue, CoreError> {
        let kind = match value {
            Value::Null => Kind::NullValue(0),
            Value::Bool(value) => Kind::BoolValue(value),
            Value::Number(value) => {
                Kind::NumberValue(value.as_f64().ok_or_else(|| CoreError::InvalidCommand {
                    reason: "runtime config snapshot number is invalid".into(),
                })?)
            }
            Value::String(value) => Kind::StringValue(value),
            Value::Array(values) => Kind::ListValue(ListValue {
                values: values
                    .into_iter()
                    .map(Self::json_value_to_proto)
                    .collect::<Result<_, _>>()?,
            }),
            Value::Object(values) => Kind::StructValue(Struct {
                fields: values
                    .into_iter()
                    .map(|(key, value)| Ok((key, Self::json_value_to_proto(value)?)))
                    .collect::<Result<_, CoreError>>()?,
            }),
        };
        Ok(ProtoValue { kind: Some(kind) })
    }

    fn json_to_struct(value: Value) -> Result<Struct, CoreError> {
        let Value::Object(fields) = value else {
            return Err(CoreError::InvalidCommand {
                reason: "rollout policy must be an object".into(),
            });
        };
        Ok(Struct {
            fields: fields
                .into_iter()
                .map(|(key, value)| Ok((key, Self::json_value_to_proto(value)?)))
                .collect::<Result<_, CoreError>>()?,
        })
    }
}

fn set_accepted_tokens_request(
    selector: &AdminSelector,
    command: AdminCommand<AdminCommandBody>,
) -> Result<pb::SetAcceptedTokensRequest, FlektorError> {
    let (token_scope, current, next, next_not_after) = match &command.body {
        AdminCommandBody::SetAcceptedTokens {
            scope,
            current,
            next,
            next_not_after,
        } => (
            *scope,
            current.as_secret_str().to_owned(),
            next.as_ref().map(|token| token.as_secret_str().to_owned()),
            next_not_after.map(|deadline| deadline.timestamp_millis()),
        ),
        _ => return Err(invalid_admin_input("token update requires a token command")),
    };
    if !matches!(selector, AdminSelector::Host) {
        return Err(invalid_admin_input(
            "credential rotation requires the host selector",
        ));
    }
    command.validate_mutation().map_err(core_error)?;
    Ok(pb::SetAcceptedTokensRequest {
        scope: Some(selector_to_proto(selector)),
        command: Some(command_to_proto(command)),
        current_token: current,
        next_token: next,
        next_token_not_after_unix_ms: next_not_after,
        credential_scope: match token_scope {
            AcceptedTokenScope::Admin => pb::CredentialTokenScope::Admin as i32,
            AcceptedTokenScope::Engine => pb::CredentialTokenScope::Engine as i32,
        },
    })
}

fn revoke_session_request(
    selector: &AdminSelector,
    command: AdminCommand<AdminCommandBody>,
) -> Result<pb::RevokeSessionRequest, FlektorError> {
    let (worker_id, session_id) = match &command.body {
        AdminCommandBody::RevokeSession {
            worker_id,
            session_id,
        } => (worker_id.clone(), session_id.clone()),
        _ => {
            return Err(invalid_admin_input(
                "session revocation requires a revocation command",
            ));
        }
    };
    if !matches!(selector, AdminSelector::Host) {
        return Err(invalid_admin_input(
            "worker session revocation requires the host selector",
        ));
    }
    command.validate_mutation().map_err(core_error)?;
    Ok(pb::RevokeSessionRequest {
        scope: Some(selector_to_proto(selector)),
        command: Some(command_to_proto(command)),
        worker_id,
        session_id,
    })
}

fn set_tenant_operator_allow_set_request(
    selector: &AdminSelector,
    command: AdminCommand<AdminCommandBody>,
) -> Result<pb::SetTenantOperatorAllowSetRequest, FlektorError> {
    if !matches!(&selector, AdminSelector::Tenant { .. }) {
        return Err(invalid_admin_input(
            "operator allow-set changes require a tenant selector",
        ));
    }
    let operators = match &command.body {
        AdminCommandBody::SetTenantOperatorAllowSet { operators } => {
            from_value::<Vec<TenantOperatorGrant>>(operators.clone())
                .map_err(|_| invalid_admin_input("tenant operator allow-set is invalid"))?
        }
        _ => {
            return Err(invalid_admin_input(
                "operator allow-set update requires an allow-set command",
            ));
        }
    };
    let unique = operators.iter().cloned().collect::<BTreeSet<_>>();
    if unique.len() != operators.len() {
        return Err(invalid_admin_input(
            "tenant operator allow-set contains duplicate entries",
        ));
    }
    command.validate_mutation().map_err(core_error)?;
    selector.validate().map_err(core_error)?;
    Ok(pb::SetTenantOperatorAllowSetRequest {
        scope: Some(selector_to_proto(selector)),
        command: Some(command_to_proto(command)),
        operators: operators
            .into_iter()
            .map(|grant| pb::TenantOperatorGrant {
                kind: grant.kind,
                package_id: grant.package_id,
            })
            .collect(),
    })
}

#[cfg(feature = "egress")]
fn egress_policy_from_proto(value: pb::EgressPolicy) -> Result<EgressPolicy, FlektorError> {
    let allowed_origins = value
        .allowed_origins
        .into_iter()
        .map(|origin| {
            let port = origin
                .port
                .map(u16::try_from)
                .transpose()
                .map_err(|_| invalid_admin_input("egress policy response is invalid"))?;
            Ok(OriginRule::new(origin.scheme, origin.host, port))
        })
        .collect::<Result<_, FlektorError>>()?;
    Ok(EgressPolicy {
        allowed_origins,
        deny_by_default: value.deny_by_default,
        allow_private_networks: value.allow_private_networks,
        max_redirects: value
            .max_redirects
            .map(u8::try_from)
            .transpose()
            .map_err(|_| invalid_admin_input("egress policy response is invalid"))?
            .unwrap_or(5),
        max_response_bytes: value
            .max_response_bytes
            .map(usize::try_from)
            .transpose()
            .map_err(|_| invalid_admin_input("egress policy response is invalid"))?
            .unwrap_or(64 * 1024 * 1024),
        request_timeout: Duration::from_millis(value.request_timeout_ms.unwrap_or(30_000)),
    })
}

fn apply_egress_policy_request(
    selector: &AdminSelector,
    command: AdminCommand<AdminCommandBody>,
) -> Result<pb::ApplyEgressPolicyRequest, FlektorError> {
    let policy = match &command.body {
        AdminCommandBody::ApplyEgressPolicy { policy } => {
            let mut value = policy.as_value().clone();
            if let Value::Object(fields) = &mut value
                && let Some(timeout_millis) = fields.remove("requestTimeoutMs")
            {
                match fields.get("requestTimeout") {
                    Some(existing) if existing != &timeout_millis => {
                        return Err(invalid_admin_input("egress policy is invalid"));
                    }
                    Some(_) => {}
                    None => {
                        fields.insert("requestTimeout".into(), timeout_millis);
                    }
                }
            }
            from_value::<EgressPolicy>(value)
                .map_err(|_| invalid_admin_input("egress policy is invalid"))?
        }
        _ => {
            return Err(invalid_admin_input(
                "egress update requires an egress policy command",
            ));
        }
    };
    if !matches!(selector, AdminSelector::Host | AdminSelector::Tenant { .. }) {
        return Err(invalid_admin_input(
            "egress policy updates require the host or tenant selector",
        ));
    }
    command.validate_mutation().map_err(core_error)?;
    Ok(pb::ApplyEgressPolicyRequest {
        scope: Some(selector_to_proto(selector)),
        command: Some(command_to_proto(command)),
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
            max_response_bytes: Some(
                u64::try_from(policy.max_response_bytes)
                    .map_err(|_| invalid_admin_input("egress policy is invalid"))?,
            ),
            request_timeout_ms: Some(
                u64::try_from(policy.request_timeout.as_millis())
                    .map_err(|_| invalid_admin_input("egress policy is invalid"))?,
            ),
        }),
    })
}

fn reprocess_quarantined_request(
    selector: &AdminSelector,
    command: AdminCommand<AdminCommandBody>,
) -> Result<pb::ReprocessQuarantinedRequest, FlektorError> {
    let (quarantine_ids, expected_state) = match &command.body {
        AdminCommandBody::ReprocessQuarantined {
            quarantine_ids,
            expected_state,
        } => (quarantine_ids.clone(), *expected_state),
        _ => {
            return Err(invalid_admin_input(
                "quarantine reprocessing requires a reprocess command",
            ));
        }
    };
    if !matches!(&selector, AdminSelector::Tenant { .. }) {
        return Err(invalid_admin_input(
            "quarantine reprocessing requires a tenant selector",
        ));
    }
    command.validate_mutation().map_err(core_error)?;
    let expected_state = match expected_state {
        QuarantineState::Quarantined => pb::QuarantineState::Quarantined,
        QuarantineState::Failed => pb::QuarantineState::Failed,
        QuarantineState::Processing | QuarantineState::Reprocessed => {
            return Err(invalid_admin_input("quarantine expected state is invalid"));
        }
    };
    Ok(pb::ReprocessQuarantinedRequest {
        scope: Some(selector_to_proto(selector)),
        command: Some(command_to_proto(command)),
        quarantine_ids,
        expected_state: expected_state as i32,
    })
}

fn selector_to_proto(selector: &AdminSelector) -> pb::HostAdminScope {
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

fn product_scope_to_proto(scope: &ProductScope) -> pb::DeploymentProductScope {
    pb::DeploymentProductScope {
        organization_id: scope.organization_id.clone(),
        project_id: scope.project_id.clone(),
        environment: scope.environment.clone(),
    }
}

fn scope_to_proto(scope: AdminScope) -> pb::HostAdminScope {
    selector_to_proto(&match scope {
        AdminScope::Host => AdminSelector::Host,
        AdminScope::Tenant { tenant_id } => AdminSelector::Tenant { tenant_id },
        AdminScope::Workflow { scope, workflow_id } => {
            AdminSelector::Workflow { scope, workflow_id }
        }
    })
}

fn command_to_proto(command: AdminCommand<AdminCommandBody>) -> pb::AdminCommandMetadata {
    pb::AdminCommandMetadata {
        command_id: command.command_id.as_str().to_owned(),
        expected_revision: command.expected_revision,
        reason: command.reason,
    }
}

fn receipt_from_proto(receipt: pb::AdminReceipt) -> Result<AdminReceipt, CoreError> {
    let selector = receipt
        .scope
        .ok_or_else(|| invalid_domain_admin_receipt("scope"))?;
    let selector = selector_from_proto(selector)?;
    let state = pb::AdminCommandState::try_from(receipt.state)
        .map_err(|_| invalid_domain_admin_receipt("state"))?;
    let state = match state {
        pb::AdminCommandState::Requested => AdminState::Requested,
        pb::AdminCommandState::Validated => AdminState::Validated,
        pb::AdminCommandState::Accepted => AdminState::Accepted,
        pb::AdminCommandState::Applying => AdminState::Applying,
        pb::AdminCommandState::Applied => AdminState::Applied,
        pb::AdminCommandState::PendingRestart => AdminState::PendingRestart,
        pb::AdminCommandState::Rejected => AdminState::Rejected,
        pb::AdminCommandState::Failed => AdminState::Failed,
        pb::AdminCommandState::RolledBack => AdminState::RolledBack,
        pb::AdminCommandState::Unspecified => return Err(invalid_domain_admin_receipt("state")),
    };
    let actor_kind = match receipt.actor_kind.as_str() {
        "user" => PrincipalKind::User,
        "service" => PrincipalKind::Service,
        "delegated" => PrincipalKind::Delegated,
        _ => PrincipalKind::System,
    };
    let result = AdminReceipt {
        scope: selector.admin_scope(),
        command_id: AdminCommandId::new(receipt.command_id)?,
        fingerprint: RequestFingerprint::new(receipt.fingerprint)
            .map_err(|_| invalid_domain_admin_receipt("fingerprint"))?,
        state,
        expected_revision: receipt.expected_revision,
        applied_revision: receipt.applied_revision,
        pending_restart_paths: receipt.pending_restart_paths,
        rejection: receipt
            .rejection
            .map(|rejection| RuntimeConfigRejection::new(rejection.code, rejection.keys)),
        durability: if receipt.durable {
            AdminReceiptDurability::Durable
        } else {
            AdminReceiptDurability::Volatile
        },
        actor: Principal {
            subject: receipt.actor_subject,
            kind: actor_kind,
            on_behalf_of: None,
        },
    };
    result.validate()?;
    Ok(result)
}

fn offboarding_running_policy_name(policy: OffboardingRunningPolicy) -> &'static str {
    match policy {
        OffboardingRunningPolicy::Cancel => "cancel",
        OffboardingRunningPolicy::Wait => "wait",
    }
}

fn offboarding_archive_policy_name(policy: OffboardingArchivePolicy) -> &'static str {
    match policy {
        OffboardingArchivePolicy::Export => "export",
        OffboardingArchivePolicy::Purge => "purge",
    }
}

fn offboarding_preview_from_proto(
    preview: pb::TenantOffboardingPreview,
) -> Result<TenantOffboardingPreview, CoreError> {
    let invalid = || invalid_domain_admin_receipt("offboarding preview");
    let running_policy = match preview.running_policy.as_str() {
        "cancel" => OffboardingRunningPolicy::Cancel,
        "wait" => OffboardingRunningPolicy::Wait,
        _ => return Err(invalid()),
    };
    let archive_policy = match preview.archive_policy.as_str() {
        "export" => OffboardingArchivePolicy::Export,
        "purge" => OffboardingArchivePolicy::Purge,
        _ => return Err(invalid()),
    };
    let counts = preview.counts.ok_or_else(invalid)?;
    let preview = TenantOffboardingPreview {
        organization_id: preview.organization_id,
        preview_id: preview.preview_id,
        digest: preview.digest,
        generated_at: DateTime::parse_from_rfc3339(&preview.generated_at)
            .map_err(|_| invalid())?
            .with_timezone(&Utc),
        expires_at: DateTime::parse_from_rfc3339(&preview.expires_at)
            .map_err(|_| invalid())?
            .with_timezone(&Utc),
        running_policy,
        archive_policy,
        counts: TenantOffboardingCounts {
            workflows: counts.workflows,
            entities: counts.entities,
            source_bindings: counts.source_bindings,
            executions: counts.executions,
            active_executions: counts.active_executions,
            schedules: counts.schedules,
            quota_configured: counts.quota_configured,
            secret_allowlist_configured: counts.secret_allowlist_configured,
        },
    };
    preview.validate()?;
    Ok(preview)
}

fn offboarding_stage_from_proto(value: &str) -> Result<TenantOffboardingStage, CoreError> {
    match value {
        "admission_paused" => Ok(TenantOffboardingStage::AdmissionPaused),
        "running_executions_handled" => Ok(TenantOffboardingStage::RunningExecutionsHandled),
        "archives_handled" => Ok(TenantOffboardingStage::ArchivesHandled),
        "registrations_removed" => Ok(TenantOffboardingStage::RegistrationsRemoved),
        "executions_purged" => Ok(TenantOffboardingStage::ExecutionsPurged),
        "schedules_removed" => Ok(TenantOffboardingStage::SchedulesRemoved),
        "quotas_and_usage_removed" => Ok(TenantOffboardingStage::QuotasAndUsageRemoved),
        "secret_allowlist_removed" => Ok(TenantOffboardingStage::SecretAllowlistRemoved),
        _ => Err(invalid_domain_admin_receipt("offboarding stage")),
    }
}

fn offboarding_receipt_from_proto(
    receipt: pb::TenantOffboardingReceipt,
) -> Result<TenantOffboardingReceipt, CoreError> {
    let command_id = AdminCommandId::new(receipt.command_id)
        .map_err(|_| invalid_domain_admin_receipt("offboarding command id"))?;
    let stages = receipt
        .stages
        .into_iter()
        .map(|stage| {
            Ok(TenantOffboardingStageReceipt {
                stage: offboarding_stage_from_proto(&stage.stage)?,
                completed_at: DateTime::parse_from_rfc3339(&stage.completed_at)
                    .map_err(|_| invalid_domain_admin_receipt("offboarding stage timestamp"))?
                    .with_timezone(&Utc),
                affected_records: stage.affected_records,
            })
        })
        .collect::<Result<Vec<_>, CoreError>>()?;
    Ok(TenantOffboardingReceipt {
        organization_id: receipt.organization_id,
        command_id,
        preview_id: receipt.preview_id,
        stages,
        completed: receipt.completed,
    })
}

fn selector_from_proto(scope: pb::HostAdminScope) -> Result<AdminSelector, CoreError> {
    let selector = match scope
        .selector
        .ok_or_else(|| invalid_domain_admin_receipt("scope selector"))?
    {
        pb::host_admin_scope::Selector::Host(_) => AdminSelector::Host,
        pb::host_admin_scope::Selector::Tenant(tenant) => AdminSelector::Tenant {
            tenant_id: tenant.tenant_id,
        },
        pb::host_admin_scope::Selector::Workflow(workflow) => AdminSelector::Workflow {
            scope: ProductScope::new(
                workflow.organization_id,
                workflow.namespace,
                workflow.environment,
            )?,
            workflow_id: workflow.workflow_id,
        },
    };
    selector.validate()?;
    Ok(selector)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn map_status(status: Status) -> FlektorError {
    status
        .metadata()
        .get_bin("flektor-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| serde_json::from_slice::<ErrorEnvelope>(&bytes).ok())
        .map(|error| FlektorError::Structured {
            error: Box::new(error),
            transport_status: None,
        })
        .unwrap_or_else(|| FlektorError::Host("Host administration request failed".into()))
}

fn invalid_admin_input(message: &str) -> FlektorError {
    FlektorError::from(ErrorEnvelope::scoped(
        "sdk",
        "INVALID_INPUT",
        ErrorPhase::Validation,
        message,
    ))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn core_error(error: CoreError) -> FlektorError {
    FlektorError::from(ErrorEnvelope::from_core(&error, ErrorPhase::Validation))
}

fn invalid_domain_admin_receipt(field: &str) -> CoreError {
    CoreError::InvalidCommand {
        reason: format!("Host administration response omitted or invalid {field}"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        HostAdminClient, HostAdminClientOptions, WorkerPage, apply_egress_policy_request,
        deployment_build_from_proto, map_status, receipt_from_proto, reprocess_quarantined_request,
        revoke_session_request, selector_to_proto, set_accepted_tokens_request,
        set_tenant_operator_allow_set_request,
    };
    use crate::client::FlektorError;
    use flektor_contracts::configuration::RuntimeConfigSnapshot;
    use flektor_contracts::domain::context::ProductScope;
    use flektor_contracts::domain::deployment::BuildState;
    use flektor_contracts::domain::error;
    use flektor_contracts::domain::error::ErrorPhase;
    use flektor_contracts::domain::runtime::{
        AcceptedTokenScope, AdminCommand, AdminCommandBody, AdminCommandId, AdminSelector,
        AdminState, QuarantineState, RedactedAdminValue, SecretToken,
    };
    use flektor_contracts::ports::EgressPolicy;
    use flektor_host::protocol_impl::flektor_admin_v1 as pb;
    use flektor_host::protocol_impl::flektor_admin_v1::host_admin_scope::Selector;
    use serde_json::{Map, json};
    use tonic::Status;
    use tonic::metadata::MetadataMap as MetadataMetadataMap;
    use tonic::metadata::MetadataValue as MetadataMetadataValue;

    #[test]
    fn host_admin_client_rejects_invalid_endpoint_and_credentials() {
        // Arrange
        let options = [
            HostAdminClientOptions::new("file:///tmp/admin", "admin-token"),
            HostAdminClientOptions::new("http://127.0.0.1:8080", "  "),
            HostAdminClientOptions::new("http://127.0.0.1:8080/admin", "admin-token"),
        ];

        // Act
        let results = options.map(|option| option.validate());

        // Assert
        assert!(results.into_iter().all(|result| result.is_err()));
    }

    #[test]
    fn host_admin_client_options_debug_redacts_tokens() {
        let options = HostAdminClientOptions::new("https://admin.example", "admin-client-secret");

        let debug = format!("{options:?}");

        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("admin-client-secret"));
    }

    #[test]
    fn reprocess_quarantined_request_preserves_tenant_command_and_expected_state() {
        // Arrange
        let selector = AdminSelector::Tenant {
            tenant_id: "org-a".into(),
        };
        let command = AdminCommand {
            command_id: AdminCommandId::new("reprocess-1").expect("command id"),
            expected_revision: Some(4),
            reason: "retry after schema repair".into(),
            body: AdminCommandBody::ReprocessQuarantined {
                quarantine_ids: vec!["quarantine-1".into(), "quarantine-2".into()],
                expected_state: QuarantineState::Failed,
            },
        };

        // Act
        let request = reprocess_quarantined_request(&selector, command).expect("valid request");

        // Assert
        assert_eq!(request.quarantine_ids, ["quarantine-1", "quarantine-2"]);
        assert_eq!(request.expected_state, pb::QuarantineState::Failed as i32);
        let command = request.command.expect("command metadata");
        assert_eq!(command.command_id, "reprocess-1");
        assert_eq!(command.expected_revision, Some(4));
    }

    #[test]
    fn reprocess_quarantined_request_rejects_host_scope() {
        // Arrange
        let command = AdminCommand {
            command_id: AdminCommandId::new("reprocess-1").expect("command id"),
            expected_revision: Some(4),
            reason: "retry after schema repair".into(),
            body: AdminCommandBody::ReprocessQuarantined {
                quarantine_ids: vec!["quarantine-1".into()],
                expected_state: QuarantineState::Quarantined,
            },
        };

        // Act
        let result = reprocess_quarantined_request(&AdminSelector::Host, command);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn worker_page_projection_matches_shared_conformance_corpus() {
        // Arrange
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/worker-list-admin-conformance.json"
        ))
        .expect("worker list corpus");
        let expected = &corpus["response"];
        let items = expected["items"]
            .as_array()
            .expect("worker list response items")
            .iter()
            .map(|item| pb::WorkerSummary {
                worker_id: item["workerId"].as_str().expect("worker id").into(),
                generation: item["generation"].as_u64().expect("generation"),
                build_id: item["buildId"].as_str().expect("build id").into(),
                draining: item["draining"].as_bool().expect("draining"),
                available_slots: item["availableSlots"].as_u64().expect("available slots") as u32,
                active_leases: item["activeLeases"].as_u64().expect("active leases") as u32,
                capabilities: item["capabilities"]
                    .as_array()
                    .expect("capabilities")
                    .iter()
                    .map(|capability| capability.as_str().expect("capability").into())
                    .collect(),
                protocol_range: item["protocolRange"]
                    .as_str()
                    .expect("protocol range")
                    .into(),
                last_seen: item["lastSeen"].as_str().expect("last seen").into(),
            })
            .collect();
        let response = pb::ListWorkersResponse {
            items,
            next_page_token: expected["nextPageToken"]
                .as_str()
                .expect("next page token")
                .into(),
            deployment_builds: Vec::new(),
        };

        // Act
        let page = WorkerPage::from_proto(response).expect("worker page");

        // Assert
        assert_eq!(
            page.items.len(),
            expected["items"].as_array().unwrap().len()
        );
        assert_eq!(page.items[0].worker_id, "worker-8");
        assert!(page.items[1].draining);
        assert_eq!(
            page.next_page_token.as_deref(),
            Some("cursor-after-worker-9")
        );
    }

    #[test]
    fn deployment_build_projection_matches_shared_lifecycle_corpus() {
        // Arrange
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/deployment-admin-conformance.json"
        ))
        .expect("deployment admin corpus");
        let expected = &corpus["build"];
        let product_scope = &corpus["productScope"];
        let workflows = expected["workflows"]
            .as_array()
            .expect("deployment workflows")
            .iter()
            .map(|workflow| pb::DeploymentWorkflow {
                workflow_id: workflow["workflowId"].as_str().expect("workflow id").into(),
                version: workflow["version"]
                    .as_str()
                    .expect("workflow version")
                    .into(),
                manifest_digest: workflow["manifestDigest"]
                    .as_str()
                    .expect("manifest digest")
                    .into(),
            })
            .collect();
        let response = pb::DeploymentBuild {
            product_scope: Some(pb::DeploymentProductScope {
                organization_id: product_scope["organizationId"]
                    .as_str()
                    .expect("organization")
                    .into(),
                project_id: product_scope["projectId"].as_str().expect("project").into(),
                environment: product_scope["environment"]
                    .as_str()
                    .expect("environment")
                    .into(),
            }),
            deployment: expected["deployment"].as_str().expect("deployment").into(),
            build_id: expected["buildId"].as_str().expect("build id").into(),
            contract_digest: expected["contractDigest"]
                .as_str()
                .expect("contract digest")
                .into(),
            capabilities: expected["capabilities"]
                .as_array()
                .expect("capabilities")
                .iter()
                .map(|value| value.as_str().expect("capability").into())
                .collect(),
            workflows,
            protocol_min_major: expected["protocolMinMajor"]
                .as_u64()
                .expect("protocol minimum"),
            protocol_max_exclusive_major: expected["protocolMaxExclusiveMajor"]
                .as_u64()
                .expect("protocol maximum"),
            state: expected["state"].as_str().expect("state").into(),
            revision: expected["revision"].as_u64().expect("revision"),
            connected_workers: expected["connectedWorkers"]
                .as_u64()
                .expect("connected workers") as u32,
            created_at: expected["createdAt"].as_str().expect("created at").into(),
            updated_at: expected["updatedAt"].as_str().expect("updated at").into(),
        };

        // Act
        let build = deployment_build_from_proto(response).expect("deployment build projection");

        // Assert
        assert_eq!(build.build_id, expected["buildId"]);
        assert_eq!(build.state, BuildState::Ready);
        assert_eq!(
            build.revision,
            expected["revision"].as_u64().expect("revision")
        );
        assert_eq!(build.deployment.scope.project_id, "project-1");
        assert_eq!(
            build.workflows[0].manifest_digest,
            expected["workflows"][0]["manifestDigest"]
        );
    }

    #[test]
    fn admin_selector_maps_workflow_project_to_wire_namespace() {
        // Arrange
        let selector = AdminSelector::Workflow {
            scope: ProductScope::new("org", "project", "prod").expect("valid scope"),
            workflow_id: "checkout".into(),
        };

        // Act
        let request = selector_to_proto(&selector);

        // Assert
        let Some(Selector::Workflow(workflow)) = request.selector else {
            panic!("workflow selector must be preserved");
        };
        assert_eq!(workflow.namespace, "project");
        assert_eq!(workflow.workflow_id, "checkout");
    }

    #[test]
    fn grpc_semantic_error_preserves_the_admin_error_envelope() {
        // Arrange
        let envelope = error::FlektorError::scoped(
            "engine",
            "ADMIN_REVISION_CONFLICT",
            ErrorPhase::Dispatch,
            "revision conflict",
        );
        let mut metadata = MetadataMetadataMap::new();
        let bytes = serde_json::to_vec(&envelope).expect("serializable envelope");
        metadata.insert_bin(
            "flektor-error-bin",
            MetadataMetadataValue::from_bytes(&bytes),
        );
        let status = Status::with_metadata(tonic::Code::Aborted, "conflict", metadata);

        // Act
        let error = map_status(status);

        // Assert
        assert_eq!(
            error.envelope().map(|value| value.code.as_str()),
            Some("ADMIN_REVISION_CONFLICT")
        );
        assert!(matches!(error, FlektorError::Structured { .. }));
    }

    #[test]
    fn disabled_workflow_error_code_matches_shared_admin_fixture() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/workflow-registry-admin-conformance.json"
        ))
        .expect("workflow registry admin corpus");
        let expected_code = corpus["expected"]["disabledStartErrorCode"]
            .as_str()
            .expect("disabled workflow error code");
        let envelope = error::FlektorError::scoped(
            "engine",
            expected_code,
            ErrorPhase::Dispatch,
            "workflow version is disabled",
        );
        let mut metadata = MetadataMetadataMap::new();
        let bytes = serde_json::to_vec(&envelope).expect("serializable envelope");
        metadata.insert_bin(
            "flektor-error-bin",
            MetadataMetadataValue::from_bytes(&bytes),
        );
        let status = Status::with_metadata(tonic::Code::FailedPrecondition, "disabled", metadata);

        let error = map_status(status);

        assert_eq!(
            error.envelope().map(|value| value.code.as_str()),
            Some(expected_code),
        );
    }

    #[test]
    fn runtime_config_snapshot_is_bounded_before_wire_conversion() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/runtime-config-admin-conformance.json"
        ))
        .expect("runtime config admin corpus");
        let valid: RuntimeConfigSnapshot =
            serde_json::from_value(corpus["apply"]["snapshot"].clone())
                .expect("valid config snapshot fixture");
        let protobuf = HostAdminClient::config_snapshot_to_proto(valid)
            .expect("small runtime config snapshot converts");
        assert_eq!(
            protobuf.revision,
            corpus["apply"]["snapshot"]["revision"]
                .as_str()
                .expect("fixture revision"),
        );

        let oversized_values = serde_json::from_value::<Map<String, serde_json::Value>>(
            json!({"oversized": "x".repeat(50 * 1024)}),
        )
        .expect("oversized config values remain valid JSON");
        let oversized = RuntimeConfigSnapshot::new("config-3", oversized_values);
        assert!(HostAdminClient::config_snapshot_to_proto(oversized).is_err());
    }

    #[test]
    fn admin_receipt_preserves_pending_restart_paths() {
        // Arrange
        let receipt = pb::AdminReceipt {
            scope: Some(selector_to_proto(&AdminSelector::Host)),
            command_id: "config-pending-1".into(),
            fingerprint: format!("sha256:{}", "a".repeat(64)),
            state: pb::AdminCommandState::PendingRestart as i32,
            expected_revision: Some(0),
            applied_revision: Some(0),
            pending_restart_paths: vec!["worker.ownerId".into()],
            actor_subject: "operator".into(),
            actor_kind: "user".into(),
            durable: true,
            rejection: None,
        };

        // Act
        let projected = receipt_from_proto(receipt).expect("valid pending restart receipt");

        // Assert
        assert_eq!(projected.state, AdminState::PendingRestart);
        assert_eq!(projected.pending_restart_paths, ["worker.ownerId"]);
    }

    #[test]
    fn credential_egress_admin_fixture_projects_accepted_token_windows() {
        // Arrange
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/credential-egress-admin-conformance.json"
        ))
        .expect("credential and egress admin fixture");
        let windows = corpus["acceptedTokenWindows"]
            .as_array()
            .expect("accepted token windows");

        // Act
        let requests = windows
            .iter()
            .map(|window| {
                let scope = match window["scope"].as_str().expect("scope") {
                    "ADMIN" => AcceptedTokenScope::Admin,
                    "ENGINE" => AcceptedTokenScope::Engine,
                    other => panic!("unknown token scope {other}"),
                };
                let deadline = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(
                    window["nextNotAfterUnixMs"].as_i64().expect("deadline"),
                )
                .expect("valid overlap deadline");
                let command = AdminCommand {
                    command_id: AdminCommandId::new(format!("rotate-{}", scope as u8))
                        .expect("command id"),
                    expected_revision: Some(0),
                    reason: "fixture token rotation".into(),
                    body: AdminCommandBody::SetAcceptedTokens {
                        scope,
                        current: SecretToken::new(
                            window["currentToken"].as_str().expect("current token"),
                        ),
                        next: Some(SecretToken::new(
                            window["nextToken"].as_str().expect("next token"),
                        )),
                        next_not_after: Some(deadline),
                    },
                };
                set_accepted_tokens_request(&AdminSelector::Host, command).expect("wire request")
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].credential_scope,
            pb::CredentialTokenScope::Admin as i32
        );
        assert_eq!(
            requests[1].credential_scope,
            pb::CredentialTokenScope::Engine as i32
        );
        assert_eq!(requests[0].current_token, "admin-current-sentinel");
        assert_eq!(
            requests[0].next_token.as_deref(),
            Some("admin-next-sentinel")
        );
        assert_eq!(requests[1].current_token, "engine-current-sentinel");
        assert_eq!(
            requests[1].next_token.as_deref(),
            Some("engine-next-sentinel")
        );
    }

    #[test]
    fn tenant_operator_allow_set_request_preserves_tenant_and_package_identity() {
        let command = AdminCommand {
            command_id: AdminCommandId::new("operators-acme-1").expect("command id"),
            expected_revision: Some(0),
            reason: "configure tenant operators".into(),
            body: AdminCommandBody::SetTenantOperatorAllowSet {
                operators: json!([{
                    "kind": "FLEKTOR.HTTP:REQUEST",
                    "packageId": "flektor.http"
                }]),
            },
        };

        let request = set_tenant_operator_allow_set_request(
            &AdminSelector::Tenant {
                tenant_id: "acme".into(),
            },
            command,
        )
        .expect("tenant operator request");

        assert_eq!(request.command.as_ref().unwrap().expected_revision, Some(0));
        assert_eq!(request.operators.len(), 1);
        assert_eq!(request.operators[0].kind, "FLEKTOR.HTTP:REQUEST");
        assert_eq!(
            request.operators[0].package_id.as_deref(),
            Some("flektor.http")
        );
        assert!(matches!(
            request.scope.unwrap().selector,
            Some(Selector::Tenant(_))
        ));
    }

    #[test]
    fn tenant_egress_request_preserves_deny_by_default() {
        let policy = EgressPolicy {
            deny_by_default: true,
            ..EgressPolicy::default()
        };
        let command = AdminCommand {
            command_id: AdminCommandId::new("egress-acme-1").expect("command id"),
            expected_revision: Some(0),
            reason: "restrict tenant egress".into(),
            body: AdminCommandBody::ApplyEgressPolicy {
                policy: RedactedAdminValue::new(serde_json::to_value(policy).expect("policy json")),
            },
        };

        let request = apply_egress_policy_request(
            &AdminSelector::Tenant {
                tenant_id: "acme".into(),
            },
            command,
        )
        .expect("tenant egress request");

        assert!(request.policy.expect("policy").deny_by_default);
        assert!(matches!(
            request.scope.unwrap().selector,
            Some(Selector::Tenant(_))
        ));
    }

    #[test]
    fn credential_egress_admin_fixture_projects_session_revocation() {
        // Arrange
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/credential-egress-admin-conformance.json"
        ))
        .expect("credential and egress admin fixture");
        let revoke = &corpus["revokeSession"];
        let command = AdminCommand {
            command_id: AdminCommandId::new(revoke["commandId"].as_str().expect("command id"))
                .expect("valid command id"),
            expected_revision: Some(
                revoke["expectedRevision"]
                    .as_u64()
                    .expect("expected revision"),
            ),
            reason: revoke["reason"].as_str().expect("reason").into(),
            body: AdminCommandBody::RevokeSession {
                worker_id: revoke["workerId"].as_str().expect("worker id").into(),
                session_id: revoke["sessionId"].as_str().expect("session id").into(),
            },
        };

        // Act
        let request = revoke_session_request(&AdminSelector::Host, command).expect("wire request");

        // Assert
        assert_eq!(
            request.command.expect("command metadata").command_id,
            "revoke-session-1"
        );
        assert_eq!(
            request.worker_id,
            corpus["expected"]["sessionRevocationWorkerId"]
        );
        assert_eq!(
            request.session_id,
            corpus["expected"]["sessionRevocationSessionId"]
        );
    }

    #[test]
    fn credential_egress_admin_fixture_projects_egress_policy() {
        // Arrange
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/credential-egress-admin-conformance.json"
        ))
        .expect("credential and egress admin fixture");
        let egress = &corpus["applyEgressPolicy"];
        let command = AdminCommand {
            command_id: AdminCommandId::new(egress["commandId"].as_str().expect("command id"))
                .expect("valid command id"),
            expected_revision: Some(
                egress["expectedRevision"]
                    .as_u64()
                    .expect("expected revision"),
            ),
            reason: egress["reason"].as_str().expect("reason").into(),
            body: AdminCommandBody::ApplyEgressPolicy {
                policy: RedactedAdminValue::new(egress["policy"].clone()),
            },
        };

        // Act
        let request =
            apply_egress_policy_request(&AdminSelector::Host, command).expect("wire request");
        let policy = request.policy.expect("egress policy");
        let expected = &corpus["expected"];

        // Assert
        assert_eq!(
            request.command.expect("command metadata").command_id,
            "egress-policy-1"
        );
        assert_eq!(policy.allowed_origins.len(), 1);
        assert_eq!(
            policy.allowed_origins[0].host,
            expected["egressOrigin"]
                .as_str()
                .expect("expected origin")
                .split('/')
                .nth(2)
                .expect("origin host")
                .split(':')
                .next()
                .expect("host")
        );
        assert_eq!(
            policy.max_redirects,
            Some(expected["maxRedirects"].as_u64().expect("redirect limit") as u32)
        );
        assert_eq!(
            policy.max_response_bytes,
            Some(
                expected["maxResponseBytes"]
                    .as_u64()
                    .expect("response limit")
            )
        );
        assert_eq!(
            policy.request_timeout_ms,
            Some(
                expected["requestTimeoutMs"]
                    .as_u64()
                    .expect("request timeout")
            )
        );
    }
}
