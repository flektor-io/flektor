use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::IpAddr;
use std::str::from_utf8 as StrFromUtf8;
use std::time::Duration;

use flektor_contracts::ports::EgressPolicy;
use flektor_contracts::{PINNED_ADDRESSES_METADATA_KEY, PinnedAddresses};
use flektor_host::external_execution::{
    ExternalConnector, ExternalError, ExternalErrorKind, InvocationIdentity,
};
use flektor_kubernetes::KubernetesConfig;
use flektor_plugin_sdk::{
    ConnectorErrorKind, ConnectorHostContext, Invocation, InvocationJournalOutcome, OperatorError,
    sha256_hex,
};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use url::form_urlencoded;

use crate::provider_kubernetes::KubernetesProvider;
use crate::provider_kubernetes::client::{BoundedBody, KubeClient, KubeconfigAccess};
use crate::provider_kubernetes::profile::KubernetesProviderProfile;

const JOB_TTL_SECONDS: u32 = 60;
const CLEANUP_GRACE: Duration = Duration::from_secs(5);
const OBSERVATION_INTERVAL: Duration = Duration::from_millis(100);
const MAX_PODS_PER_JOB: usize = 64;
const INVOCATION_LABEL: &str = "flektor.io/invocation";
const OWNER_LABEL: &str = "flektor.io/managed-by";
const MAX_NETWORK_POLICY_DESTINATIONS: usize = 512;
const KUBERNETES_JOURNAL_RECEIPT_SCHEMA_VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KubernetesJournalReceipt {
    schema_version: u32,
    outcome: KubernetesJournalOutcome,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", content = "receipt", rename_all = "snake_case")]
enum KubernetesJournalOutcome {
    Succeeded(KubernetesOutput),
    Failed(OperatorError),
}

impl KubernetesJournalReceipt {
    fn from_result(result: &Result<KubernetesOutput, OperatorError>) -> Self {
        Self {
            schema_version: KUBERNETES_JOURNAL_RECEIPT_SCHEMA_VERSION,
            outcome: match result {
                Ok(output) => KubernetesJournalOutcome::Succeeded(output.clone()),
                Err(error) => KubernetesJournalOutcome::Failed(error.clone()),
            },
        }
    }

    fn into_result(self) -> Result<KubernetesOutput, OperatorError> {
        if self.schema_version != KUBERNETES_JOURNAL_RECEIPT_SCHEMA_VERSION {
            return Err(Self::journal_uncertain());
        }
        match self.outcome {
            KubernetesJournalOutcome::Succeeded(output) => Ok(output),
            KubernetesJournalOutcome::Failed(error) => Err(error),
        }
    }

    fn journal_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "Kubernetes execution outcome could not be reconciled",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct KubernetesOutput {
    pub(crate) success: bool,
    pub(crate) exit_code: i32,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
    pub(crate) stdout_truncated: bool,
    pub(crate) stderr_truncated: bool,
    pub(crate) logs_suppressed: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JobDocument {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMetadata,
    spec: JobSettings,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ObjectMetadata {
    name: String,
    labels: BTreeMap<String, String>,
    annotations: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JobSettings {
    backoff_limit: u32,
    active_deadline_seconds: u32,
    ttl_seconds_after_finished: u32,
    template: PodTemplate,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PodTemplate {
    metadata: TemplateMetadata,
    spec: PodSettings,
}

#[derive(Serialize)]
struct TemplateMetadata {
    labels: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PodSettings {
    restart_policy: &'static str,
    service_account_name: String,
    automount_service_account_token: bool,
    host_network: bool,
    #[serde(rename = "hostPID")]
    host_pid: bool,
    #[serde(rename = "hostIPC")]
    host_ipc: bool,
    security_context: PodSecurityContext,
    containers: Vec<ContainerSettings>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    volumes: Vec<SecretVolume>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    host_aliases: Vec<HostAlias>,
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct HostAlias {
    ip: String,
    hostnames: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PodSecurityContext {
    run_as_non_root: bool,
    seccomp_profile: SeccompProfile,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SeccompProfile {
    #[serde(rename = "type")]
    kind: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContainerSettings {
    name: &'static str,
    image: String,
    image_pull_policy: &'static str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    command: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    security_context: ContainerSecurityContext,
    resources: ResourceRequirements,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    volume_mounts: Vec<SecretVolumeMount>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContainerSecurityContext {
    read_only_root_filesystem: bool,
    allow_privilege_escalation: bool,
    capabilities: LinuxCapabilities,
}

#[derive(Serialize)]
struct LinuxCapabilities {
    drop: [&'static str; 1],
}

#[derive(Serialize)]
struct ResourceRequirements {
    requests: BTreeMap<&'static str, String>,
    limits: BTreeMap<&'static str, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SecretVolume {
    name: String,
    secret: SecretVolumeSource,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SecretVolumeSource {
    secret_name: String,
    default_mode: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SecretVolumeMount {
    name: String,
    mount_path: String,
    read_only: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkPolicyDocument {
    api_version: &'static str,
    kind: &'static str,
    metadata: ObjectMetadata,
    spec: NetworkPolicySettings,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkPolicySettings {
    pod_selector: LabelSelector,
    policy_types: [&'static str; 1],
    egress: Vec<NetworkPolicyEgressRule>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LabelSelector {
    match_labels: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkPolicyEgressRule {
    to: Vec<NetworkPolicyPeer>,
    ports: Vec<NetworkPolicyPort>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkPolicyPeer {
    ip_block: IpBlock,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IpBlock {
    cidr: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkPolicyPort {
    protocol: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    port: Option<u16>,
}

struct JobPlan {
    expected: Value,
    name: String,
}

struct NetworkPolicyPlan {
    expected: Value,
    name: String,
}

struct NetworkEgressPlan {
    rules: Vec<NetworkPolicyEgressRule>,
    host_aliases: Vec<HostAlias>,
}

pub(crate) struct KubernetesRunner;

impl KubernetesRunner {
    pub(crate) async fn run(
        invocation: &Invocation,
        config: &KubernetesConfig,
        profile: &KubernetesProviderProfile,
    ) -> Result<KubernetesOutput, OperatorError> {
        let kubeconfig_handle = profile.validate_config(config, invocation.hermetic)?;
        let deadline = Self::deadline(invocation, config.timeout_ms);
        if deadline <= Instant::now() {
            return Err(Self::external_error(ExternalErrorKind::Timeout));
        }
        let kubeconfig_bytes = invocation.resolve_secret(&kubeconfig_handle)?;
        let kubeconfig = String::from_utf8(kubeconfig_bytes).map_err(|_| {
            OperatorError::new("EXTERNAL_AUTH_FAILED", "Kubernetes credentials are invalid")
                .with_kind(ConnectorErrorKind::Authentication)
        })?;
        let pinned_addresses = PinnedAddresses::from_metadata(&invocation.metadata)
            .map_err(|_| Self::policy_denied())?;
        let egress_policy = serde_json::from_slice::<EgressPolicy>(&invocation.egress_policy_json)
            .map_err(|_| Self::policy_denied())?;
        let access = KubeClient::connect(
            &kubeconfig,
            deadline.saturating_duration_since(Instant::now()),
            &pinned_addresses,
        )?;
        if !profile.allows_api_server(access.client.server())
            || !Self::egress_allows(&egress_policy, access.client.server(), &pinned_addresses)
        {
            return Err(Self::policy_denied());
        }
        let host_context = invocation
            .services
            .host_context
            .as_ref()
            .and_then(|context| context.downcast_ref::<ConnectorHostContext>())
            .ok_or_else(|| Self::external_error(ExternalErrorKind::ReservationUnavailable))?;
        if invocation
            .metadata
            .get("flektor.scopeKey")
            .and_then(Value::as_str)
            .is_some_and(|scope| scope != host_context.scope_key())
        {
            return Err(Self::policy_denied());
        }
        let run_id = invocation
            .metadata
            .get("runId")
            .and_then(Value::as_str)
            .ok_or_else(Self::policy_denied)?;
        let identity = InvocationIdentity::from_parts(
            invocation.execution_id.clone(),
            run_id,
            invocation.invocation_id.clone(),
            ExternalConnector::Kubernetes,
        )
        .map_err(|error| error.operator_error())?;
        let resource_name = identity.remote_resource_name().to_string();
        let network_egress =
            NetworkEgressPlan::new(&egress_policy, &pinned_addresses, &invocation.metadata)?;
        let plan = JobPlan::new(
            config,
            profile,
            &identity,
            deadline,
            &network_egress.host_aliases,
        )?;
        let network_policy = NetworkPolicyPlan::new(&plan.name, &identity, network_egress.rules)?;
        let reservation_provider = host_context
            .reservation_provider()
            .ok_or_else(|| Self::external_error(ExternalErrorKind::ReservationUnavailable))?;
        let reservation = reservation_provider
            .acquire("kubernetes", &resource_name, profile.max_concurrent())
            .await?;
        let fingerprint =
            match Self::journal_fingerprint(invocation, config, access.client.server()) {
                Ok(fingerprint) => fingerprint,
                Err(error) => {
                    reservation.release().await?;
                    return Err(error);
                }
            };
        let Some(journal_provider) = host_context.journal_provider().cloned() else {
            reservation.release().await?;
            return Err(Self::journal_unavailable());
        };
        let journal_outcome = match journal_provider.claim(&fingerprint).await {
            Ok(outcome) => outcome,
            Err(_) => {
                reservation.release().await?;
                return Err(Self::journal_unavailable());
            }
        };
        let (claim, may_create) = match journal_outcome {
            InvocationJournalOutcome::Claimed { claim } => (claim, true),
            InvocationJournalOutcome::InProgress { claim } => (claim, false),
            InvocationJournalOutcome::Completed { receipt } => {
                let restored = Self::restore_receipt(&receipt);
                let cleanup_ok = timeout_at(
                    Instant::now() + CLEANUP_GRACE,
                    Self::cleanup(&access.client, config, &plan, &network_policy),
                )
                .await
                .is_ok_and(|result| result);
                let result = if cleanup_ok {
                    restored
                } else {
                    Err(ExternalError::outcome_uncertain(&identity).operator_error())
                };
                let result = Self::redact_result(result, access.sensitive_values(), config);
                KubernetesProvider::finalize_reservation(reservation, &result).await?;
                return result;
            }
            InvocationJournalOutcome::Conflict => {
                reservation.release().await?;
                return Err(Self::policy_denied());
            }
            // An outcome that this connector does not know cannot prove that nothing ran.
            _ => {
                let result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
                KubernetesProvider::finalize_reservation(reservation, &result).await?;
                return result;
            }
        };
        if let Err(error) =
            Self::preflight(invocation, &access.client, &config.namespace, deadline).await
        {
            if may_create {
                let release_result = journal_provider.release(claim).await;
                reservation.release().await?;
                release_result.map_err(|_| Self::journal_unavailable())?;
                return Err(error);
            }
            let result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
            KubernetesProvider::finalize_reservation(reservation, &result).await?;
            return result;
        }
        let result = tokio::select! {
            biased;
            _ = invocation.services.cancellation.cancelled() => {
                Err(Self::external_error(ExternalErrorKind::Cancelled))
            }
            _ = sleep_until(deadline) => Err(Self::external_error(ExternalErrorKind::Timeout)),
            result = Self::execute(
                invocation,
                &access,
                config,
                &identity,
                &plan,
                &network_policy,
                deadline,
                may_create,
            ) => result,
        };
        let mut result = Self::redact_result(result, access.sensitive_values(), config);
        if !result
            .as_ref()
            .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
        {
            let receipt = match serde_json::to_vec(&KubernetesJournalReceipt::from_result(&result))
            {
                Ok(receipt) => receipt,
                Err(_) => {
                    result = Err(KubernetesJournalReceipt::journal_uncertain());
                    let cleanup_ok = timeout_at(
                        Instant::now() + CLEANUP_GRACE,
                        Self::cleanup(&access.client, config, &plan, &network_policy),
                    )
                    .await
                    .is_ok_and(|result| result);
                    if !cleanup_ok {
                        result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
                    }
                    KubernetesProvider::finalize_reservation(reservation, &result).await?;
                    return result;
                }
            };
            if journal_provider.complete(claim, receipt).await.is_err() {
                result = Err(KubernetesJournalReceipt::journal_uncertain());
            }
        }
        let cleanup_ok = timeout_at(
            Instant::now() + CLEANUP_GRACE,
            Self::cleanup(&access.client, config, &plan, &network_policy),
        )
        .await
        .is_ok_and(|result| result);
        let result = if cleanup_ok {
            result
        } else {
            Err(ExternalError::outcome_uncertain(&identity).operator_error())
        };
        KubernetesProvider::finalize_reservation(reservation, &result).await?;
        result
    }

    async fn preflight(
        invocation: &Invocation,
        client: &KubeClient,
        namespace: &str,
        deadline: Instant,
    ) -> Result<(), OperatorError> {
        let (_, version) = Self::cancellable(
            invocation,
            deadline,
            client.request_json(Method::GET, "/version", None),
        )
        .await?;
        if version
            .get("gitVersion")
            .and_then(Value::as_str)
            .is_none_or(|value| value.is_empty() || value.len() > 128)
        {
            return Err(Self::remote_failed());
        }
        for (group, resource, subresource, verb) in [
            ("batch", "jobs", "", "create"),
            ("batch", "jobs", "", "get"),
            ("batch", "jobs", "", "delete"),
            ("", "pods", "", "list"),
            ("", "pods", "log", "get"),
            ("networking.k8s.io", "networkpolicies", "", "create"),
            ("networking.k8s.io", "networkpolicies", "", "get"),
            ("networking.k8s.io", "networkpolicies", "", "delete"),
        ] {
            let (_, review) = Self::cancellable(
                invocation,
                deadline,
                client.request_json(
                    Method::POST,
                    "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
                    Some(json!({
                        "apiVersion": "authorization.k8s.io/v1",
                        "kind": "SelfSubjectAccessReview",
                        "spec": {
                            "resourceAttributes": {
                                "namespace": namespace,
                                "verb": verb,
                                "group": group,
                                "resource": resource,
                                "subresource": subresource
                            }
                        }
                    })),
                ),
            )
            .await?;
            if review
                .get("status")
                .and_then(|status| status.get("allowed"))
                .and_then(Value::as_bool)
                != Some(true)
            {
                return Err(Self::policy_denied());
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Job execution keeps the invocation, cluster access, plan, network policy, deadline, and creation permission explicit so each is validated before any cluster call."
    )]
    async fn execute(
        invocation: &Invocation,
        access: &KubeconfigAccess,
        config: &KubernetesConfig,
        identity: &InvocationIdentity,
        plan: &JobPlan,
        network_policy: &NetworkPolicyPlan,
        deadline: Instant,
        may_create: bool,
    ) -> Result<KubernetesOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        Self::ensure_network_policy(&access.client, config, identity, network_policy).await?;
        let (existing_status, existing) = access
            .client
            .request_json(Method::GET, &Self::job_path(config, &plan.name), None)
            .await?;
        let job = if existing_status == StatusCode::NOT_FOUND {
            if !may_create {
                return Err(ExternalError::outcome_uncertain(identity).operator_error());
            }
            let (status, created) = access
                .client
                .request_json(
                    Method::POST,
                    &Self::jobs_path(config),
                    Some(plan.expected.clone()),
                )
                .await
                .map_err(|_| ExternalError::outcome_uncertain(identity).operator_error())?;
            if status == StatusCode::CONFLICT {
                let (status, reconciled) = access
                    .client
                    .request_json(Method::GET, &Self::job_path(config, &plan.name), None)
                    .await
                    .map_err(|_| ExternalError::outcome_uncertain(identity).operator_error())?;
                if status == StatusCode::NOT_FOUND || !plan.matches(&reconciled) {
                    return Err(ExternalError::outcome_uncertain(identity).operator_error());
                }
                reconciled
            } else if status.is_success() {
                created
            } else {
                return Err(Self::remote_failed());
            }
        } else if plan.matches(&existing) {
            existing
        } else {
            return Err(ExternalError::outcome_uncertain(identity).operator_error());
        };
        if !plan.matches(&job) {
            return Err(ExternalError::outcome_uncertain(identity).operator_error());
        }
        Self::observe(invocation, access, config, identity, plan, deadline).await
    }

    async fn observe(
        invocation: &Invocation,
        access: &KubeconfigAccess,
        config: &KubernetesConfig,
        identity: &InvocationIdentity,
        plan: &JobPlan,
        deadline: Instant,
    ) -> Result<KubernetesOutput, OperatorError> {
        loop {
            invocation.services.check_cancelled()?;
            let (status, job) = access
                .client
                .request_json(Method::GET, &Self::job_path(config, &plan.name), None)
                .await
                .map_err(|_| ExternalError::outcome_uncertain(identity).operator_error())?;
            if status == StatusCode::NOT_FOUND || !plan.matches(&job) {
                return Err(ExternalError::outcome_uncertain(identity).operator_error());
            }
            if Self::job_condition(&job, "Complete") {
                let pod = Self::finished_pod(access, config, plan, identity).await?;
                return Self::collect_output(access, config, pod).await;
            }
            if Self::job_timed_out(&job) {
                return Err(Self::external_error(ExternalErrorKind::Timeout));
            }
            if Self::job_condition(&job, "Failed")
                || job
                    .pointer("/status/failed")
                    .and_then(Value::as_u64)
                    .is_some_and(|failed| failed > 0)
            {
                let pod = Self::find_pod(access, config, plan, identity).await?;
                return Err(Self::pod_failure(&pod));
            }
            if Instant::now() >= deadline {
                return Err(Self::external_error(ExternalErrorKind::Timeout));
            }
            tokio::select! {
                biased;
                _ = invocation.services.cancellation.cancelled() => {
                    return Err(Self::external_error(ExternalErrorKind::Cancelled));
                }
                _ = sleep_until(deadline) => return Err(Self::external_error(ExternalErrorKind::Timeout)),
                _ = sleep(OBSERVATION_INTERVAL) => {}
            }
        }
    }

    async fn finished_pod(
        access: &KubeconfigAccess,
        config: &KubernetesConfig,
        plan: &JobPlan,
        identity: &InvocationIdentity,
    ) -> Result<Value, OperatorError> {
        Self::find_pod(access, config, plan, identity).await
    }

    async fn find_pod(
        access: &KubeconfigAccess,
        config: &KubernetesConfig,
        plan: &JobPlan,
        identity: &InvocationIdentity,
    ) -> Result<Value, OperatorError> {
        let selector = format!("{INVOCATION_LABEL}={}", identity.remote_resource_name());
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("labelSelector", &selector)
            .finish();
        let (_, pods) = access
            .client
            .request_json(
                Method::GET,
                &format!("/api/v1/namespaces/{}/pods?{query}", config.namespace),
                None,
            )
            .await?;
        let items = pods
            .get("items")
            .and_then(Value::as_array)
            .ok_or_else(Self::remote_failed)?;
        if items.len() > MAX_PODS_PER_JOB {
            return Err(Self::limit_exceeded());
        }
        items
            .iter()
            .find(|pod| {
                pod.pointer("/metadata/labels/job-name")
                    .and_then(Value::as_str)
                    == Some(plan.name.as_str())
                    && pod
                        .pointer("/metadata/labels/flektor.io~1invocation")
                        .and_then(Value::as_str)
                        == Some(identity.remote_resource_name().as_str())
            })
            .cloned()
            .ok_or_else(|| ExternalError::outcome_uncertain(identity).operator_error())
    }

    async fn collect_output(
        access: &KubeconfigAccess,
        config: &KubernetesConfig,
        pod: Value,
    ) -> Result<KubernetesOutput, OperatorError> {
        let pod_name = pod
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .ok_or_else(Self::remote_failed)?;
        let stdout = access
            .client
            .logs(&config.namespace, pod_name, "Stdout", config.max_log_bytes)
            .await?;
        let stderr = access
            .client
            .logs(&config.namespace, pod_name, "Stderr", config.max_log_bytes)
            .await?;
        let stdout = Self::redact_body(stdout, access.sensitive_values(), config.max_log_bytes);
        let stderr = Self::redact_body(stderr, access.sensitive_values(), config.max_log_bytes);
        let logs_suppressed = !config.secret_names.is_empty();
        let exit_code = pod
            .pointer("/status/containerStatuses/0/state/terminated/exitCode")
            .and_then(Value::as_i64)
            .and_then(|code| i32::try_from(code).ok())
            .unwrap_or(0);
        if exit_code != 0 {
            let mut error = OperatorError::new(
                "EXTERNAL_REMOTE_FAILED",
                "Kubernetes container exited with a non-zero status",
            )
            .with_kind(ConnectorErrorKind::Terminal);
            error.details.insert("exitCode".into(), json!(exit_code));
            if !logs_suppressed {
                error.details.insert(
                    "stdout".into(),
                    json!(String::from_utf8_lossy(&stdout.bytes).into_owned()),
                );
                error.details.insert(
                    "stderr".into(),
                    json!(String::from_utf8_lossy(&stderr.bytes).into_owned()),
                );
            }
            return Err(error);
        }
        Ok(KubernetesOutput {
            success: true,
            exit_code,
            stdout: if logs_suppressed {
                String::new()
            } else {
                String::from_utf8_lossy(&stdout.bytes).into_owned()
            },
            stderr: if logs_suppressed {
                String::new()
            } else {
                String::from_utf8_lossy(&stderr.bytes).into_owned()
            },
            stdout_truncated: stdout.truncated,
            stderr_truncated: stderr.truncated,
            logs_suppressed,
        })
    }

    async fn cleanup(
        client: &KubeClient,
        config: &KubernetesConfig,
        plan: &JobPlan,
        network_policy: &NetworkPolicyPlan,
    ) -> bool {
        let job_removed = Self::cleanup_job(client, config, plan).await;
        job_removed && Self::cleanup_network_policy(client, config, network_policy).await
    }

    async fn cleanup_job(client: &KubeClient, config: &KubernetesConfig, plan: &JobPlan) -> bool {
        let (status, job) = match client
            .request_json(Method::GET, &Self::job_path(config, &plan.name), None)
            .await
        {
            Ok(response) => response,
            Err(_) => return false,
        };
        if status == StatusCode::NOT_FOUND {
            return true;
        }
        if !plan.matches(&job) {
            return false;
        }
        let path = format!(
            "{}?propagationPolicy=Foreground&gracePeriodSeconds=0",
            Self::job_path(config, &plan.name)
        );
        let (status, _) = match client.request_json(Method::DELETE, &path, None).await {
            Ok(response) => response,
            Err(_) => return false,
        };
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return false;
        }
        let deadline = Instant::now() + CLEANUP_GRACE;
        loop {
            match client
                .request_json(Method::GET, &Self::job_path(config, &plan.name), None)
                .await
            {
                Ok((StatusCode::NOT_FOUND, _)) => return true,
                Ok((_, current)) if plan.matches(&current) => {}
                _ => return false,
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(OBSERVATION_INTERVAL).await;
        }
    }

    async fn ensure_network_policy(
        client: &KubeClient,
        config: &KubernetesConfig,
        identity: &InvocationIdentity,
        plan: &NetworkPolicyPlan,
    ) -> Result<(), OperatorError> {
        let (status, existing) = client
            .request_json(
                Method::GET,
                &Self::network_policy_path(config, &plan.name),
                None,
            )
            .await?;
        if status.is_success() {
            return if plan.matches(&existing) {
                Ok(())
            } else {
                Err(ExternalError::outcome_uncertain(identity).operator_error())
            };
        }
        if status != StatusCode::NOT_FOUND {
            return Err(Self::remote_failed());
        }

        let (status, created) = client
            .request_json(
                Method::POST,
                &Self::network_policies_path(config),
                Some(plan.expected.clone()),
            )
            .await
            .map_err(|error| {
                if matches!(
                    error.code.as_str(),
                    "EXTERNAL_AUTH_FAILED" | "EXTERNAL_POLICY_DENIED"
                ) {
                    error
                } else {
                    ExternalError::outcome_uncertain(identity).operator_error()
                }
            })?;
        if status == StatusCode::CONFLICT {
            let (status, reconciled) = client
                .request_json(
                    Method::GET,
                    &Self::network_policy_path(config, &plan.name),
                    None,
                )
                .await
                .map_err(|_| ExternalError::outcome_uncertain(identity).operator_error())?;
            if status == StatusCode::NOT_FOUND || !plan.matches(&reconciled) {
                return Err(ExternalError::outcome_uncertain(identity).operator_error());
            }
            return Ok(());
        }
        if status.is_success() && plan.matches(&created) {
            let (status, verified) = client
                .request_json(
                    Method::GET,
                    &Self::network_policy_path(config, &plan.name),
                    None,
                )
                .await
                .map_err(|_| ExternalError::outcome_uncertain(identity).operator_error())?;
            if status.is_success() && plan.matches(&verified) {
                return Ok(());
            }
        }
        Err(ExternalError::outcome_uncertain(identity).operator_error())
    }

    async fn cleanup_network_policy(
        client: &KubeClient,
        config: &KubernetesConfig,
        plan: &NetworkPolicyPlan,
    ) -> bool {
        let (status, policy) = match client
            .request_json(
                Method::GET,
                &Self::network_policy_path(config, &plan.name),
                None,
            )
            .await
        {
            Ok(response) => response,
            Err(_) => return false,
        };
        if status == StatusCode::NOT_FOUND {
            return true;
        }
        if !plan.matches(&policy) {
            return false;
        }
        let path = format!(
            "{}?gracePeriodSeconds=0",
            Self::network_policy_path(config, &plan.name)
        );
        let (status, _) = match client.request_json(Method::DELETE, &path, None).await {
            Ok(response) => response,
            Err(_) => return false,
        };
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return false;
        }
        let deadline = Instant::now() + CLEANUP_GRACE;
        loop {
            match client
                .request_json(
                    Method::GET,
                    &Self::network_policy_path(config, &plan.name),
                    None,
                )
                .await
            {
                Ok((StatusCode::NOT_FOUND, _)) => return true,
                Ok((_, current)) if plan.matches(&current) => {}
                _ => return false,
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(OBSERVATION_INTERVAL).await;
        }
    }

    fn job_path(config: &KubernetesConfig, name: &str) -> String {
        format!("/apis/batch/v1/namespaces/{}/jobs/{name}", config.namespace)
    }

    fn jobs_path(config: &KubernetesConfig) -> String {
        format!("/apis/batch/v1/namespaces/{}/jobs", config.namespace)
    }

    fn network_policy_path(config: &KubernetesConfig, name: &str) -> String {
        format!(
            "/apis/networking.k8s.io/v1/namespaces/{}/networkpolicies/{name}",
            config.namespace
        )
    }

    fn network_policies_path(config: &KubernetesConfig) -> String {
        format!(
            "/apis/networking.k8s.io/v1/namespaces/{}/networkpolicies",
            config.namespace
        )
    }

    fn egress_allows(
        policy: &EgressPolicy,
        server: &url::Url,
        pinned_addresses: &PinnedAddresses,
    ) -> bool {
        if policy.allowed_origins.is_empty()
            || !policy
                .allowed_origins
                .iter()
                .any(|origin| origin.matches(server))
            || policy.validate_url(server).is_err()
        {
            return false;
        }
        let Some(host) = server.host_str() else {
            return false;
        };
        if host.parse::<IpAddr>().is_ok() {
            return true;
        }
        let Some(port) = server.port_or_known_default() else {
            return false;
        };
        pinned_addresses
            .lookup(host, port)
            .is_some_and(|addresses| {
                !addresses.is_empty()
                    && addresses
                        .iter()
                        .all(|address| policy.validate_resolved_address(host, *address).is_ok())
            })
    }

    async fn cancellable<T>(
        invocation: &Invocation,
        deadline: Instant,
        future: impl Future<Output = Result<T, OperatorError>>,
    ) -> Result<T, OperatorError> {
        tokio::select! {
            biased;
            _ = invocation.services.cancellation.cancelled() => {
                Err(Self::external_error(ExternalErrorKind::Cancelled))
            }
            _ = sleep_until(deadline) => Err(Self::external_error(ExternalErrorKind::Timeout)),
            result = future => result,
        }
    }

    fn deadline(invocation: &Invocation, timeout_ms: u64) -> Instant {
        let configured = Instant::now() + Duration::from_millis(timeout_ms);
        invocation
            .services
            .deadline
            .map(Instant::from_std)
            .map_or(configured, |deadline| deadline.min(configured))
    }

    fn redact_result(
        result: Result<KubernetesOutput, OperatorError>,
        sensitive_values: &[Vec<u8>],
        config: &KubernetesConfig,
    ) -> Result<KubernetesOutput, OperatorError> {
        result.map(|mut output| {
            let stdout = Self::redact_body(
                BoundedBody {
                    bytes: output.stdout.into_bytes(),
                    truncated: output.stdout_truncated,
                },
                sensitive_values,
                config.max_log_bytes,
            );
            let stderr = Self::redact_body(
                BoundedBody {
                    bytes: output.stderr.into_bytes(),
                    truncated: output.stderr_truncated,
                },
                sensitive_values,
                config.max_log_bytes,
            );
            output.stdout = if output.logs_suppressed {
                String::new()
            } else {
                String::from_utf8_lossy(&stdout.bytes).into_owned()
            };
            output.stderr = if output.logs_suppressed {
                String::new()
            } else {
                String::from_utf8_lossy(&stderr.bytes).into_owned()
            };
            output.stdout_truncated |= stdout.truncated;
            output.stderr_truncated |= stderr.truncated;
            output
        })
    }

    fn redact_body(mut body: BoundedBody, values: &[Vec<u8>], maximum: usize) -> BoundedBody {
        let mut content = String::from_utf8_lossy(&body.bytes).into_owned();
        for value in values.iter().filter(|value| !value.is_empty()) {
            if let Ok(value) = StrFromUtf8(value) {
                content = content.replace(value, "[REDACTED]");
            }
        }
        let mut bytes = content.into_bytes();
        body.truncated |= bytes.len() > maximum;
        bytes.truncate(maximum);
        body.bytes = bytes;
        body
    }

    fn job_condition(job: &Value, kind: &str) -> bool {
        job.pointer("/status/conditions")
            .and_then(Value::as_array)
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition.get("type").and_then(Value::as_str) == Some(kind)
                        && condition.get("status").and_then(Value::as_str) == Some("True")
                })
            })
    }

    fn job_timed_out(job: &Value) -> bool {
        job.pointer("/status/conditions")
            .and_then(Value::as_array)
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition.get("type").and_then(Value::as_str) == Some("Failed")
                        && condition.get("status").and_then(Value::as_str) == Some("True")
                        && condition.get("reason").and_then(Value::as_str)
                            == Some("DeadlineExceeded")
                })
            })
    }

    fn pod_failure(pod: &Value) -> OperatorError {
        let pod_conditions = pod.pointer("/status/conditions").and_then(Value::as_array);
        if pod_conditions.is_some_and(|conditions| {
            conditions.iter().any(|condition| {
                condition.get("type").and_then(Value::as_str) == Some("PodScheduled")
                    && condition.get("status").and_then(Value::as_str) == Some("False")
                    && condition.get("reason").and_then(Value::as_str) == Some("Unschedulable")
            })
        }) {
            return Self::external_error(ExternalErrorKind::SpawnFailed);
        }
        let states = pod
            .pointer("/status/containerStatuses")
            .and_then(Value::as_array);
        if states.is_some_and(|containers| {
            containers.iter().any(|container| {
                ["waiting", "terminated"].iter().any(|state| {
                    container
                        .pointer(&format!("/state/{state}/reason"))
                        .and_then(Value::as_str)
                        .is_some_and(|reason| {
                            matches!(
                                reason,
                                "ErrImagePull" | "ImagePullBackOff" | "InvalidImageName"
                            )
                        })
                })
            })
        }) {
            return Self::external_error(ExternalErrorKind::SpawnFailed);
        }
        if let Some(exit_code) = pod
            .pointer("/status/containerStatuses/0/state/terminated/exitCode")
            .and_then(Value::as_i64)
        {
            let mut error = OperatorError::new(
                "EXTERNAL_REMOTE_FAILED",
                "Kubernetes container exited with a non-zero status",
            )
            .with_kind(ConnectorErrorKind::Terminal);
            error.details.insert("exitCode".into(), json!(exit_code));
            return error;
        }
        Self::external_error(ExternalErrorKind::RemoteFailed)
    }

    fn policy_denied() -> OperatorError {
        Self::external_error(ExternalErrorKind::PolicyDenied)
    }

    fn journal_fingerprint(
        invocation: &Invocation,
        config: &KubernetesConfig,
        api_server: &url::Url,
    ) -> Result<String, OperatorError> {
        let egress_policy = serde_json::from_slice::<Value>(&invocation.egress_policy_json)
            .map_err(|_| Self::policy_denied())?;
        let material = json!({
            "receiptSchemaVersion": KUBERNETES_JOURNAL_RECEIPT_SCHEMA_VERSION,
            "config": config,
            "apiServer": api_server.as_str(),
            "egressPolicy": egress_policy,
            "pinnedAddresses": invocation.metadata.get(PINNED_ADDRESSES_METADATA_KEY),
        });
        let bytes = serde_json::to_vec(&material).map_err(|_| Self::remote_failed())?;
        Ok(format!("sha256:{}", sha256_hex(&bytes)))
    }

    fn restore_receipt(receipt: &[u8]) -> Result<KubernetesOutput, OperatorError> {
        serde_json::from_slice::<KubernetesJournalReceipt>(receipt)
            .map_err(|_| KubernetesJournalReceipt::journal_uncertain())?
            .into_result()
    }

    fn journal_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_JOURNAL_UNAVAILABLE",
            "Kubernetes execution journal is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn limit_exceeded() -> OperatorError {
        Self::external_error(ExternalErrorKind::LimitExceeded)
    }

    fn remote_failed() -> OperatorError {
        Self::external_error(ExternalErrorKind::RemoteFailed)
    }

    fn external_error(kind: ExternalErrorKind) -> OperatorError {
        ExternalError::new(kind).operator_error()
    }
}

impl JobPlan {
    fn new(
        config: &KubernetesConfig,
        profile: &KubernetesProviderProfile,
        identity: &InvocationIdentity,
        deadline: Instant,
        host_aliases: &[HostAlias],
    ) -> Result<Self, OperatorError> {
        let remote_name = identity.remote_resource_name();
        let suffix = remote_name
            .as_str()
            .strip_prefix("flektor-")
            .ok_or_else(KubernetesRunner::remote_failed)?;
        let name = format!("{}-{suffix}", config.job_name);
        let remaining = deadline.saturating_duration_since(Instant::now());
        let timeout_seconds = remaining
            .as_secs()
            .saturating_add(u64::from(remaining.subsec_nanos() > 0));
        let active_deadline_seconds = u32::try_from(timeout_seconds.max(1))
            .map_err(|_| KubernetesRunner::limit_exceeded())?;
        let mut labels = BTreeMap::new();
        labels.insert(
            INVOCATION_LABEL.into(),
            identity.remote_resource_name().to_string(),
        );
        labels.insert(OWNER_LABEL.into(), "flektor".into());
        let mut annotations = BTreeMap::new();
        annotations.insert("flektor.io/image".into(), config.image.clone());
        let mut volumes = Vec::with_capacity(config.secret_names.len());
        let mut mounts = Vec::with_capacity(config.secret_names.len());
        for (index, secret_name) in config.secret_names.iter().enumerate() {
            if !profile.allows_secret(secret_name) {
                return Err(KubernetesRunner::policy_denied());
            }
            let volume_name = format!("secret-{index}");
            volumes.push(SecretVolume {
                name: volume_name.clone(),
                secret: SecretVolumeSource {
                    secret_name: secret_name.clone(),
                    // The files belong to root and the container never runs as root.
                    default_mode: 0o444,
                },
            });
            mounts.push(SecretVolumeMount {
                name: volume_name,
                mount_path: format!("/run/secrets/{secret_name}"),
                read_only: true,
            });
        }
        let cpu = format!("{}m", profile.max_cpu_millicores());
        let memory = profile.max_memory_bytes().to_string();
        let resources = ResourceRequirements {
            requests: BTreeMap::from([("cpu", cpu.clone()), ("memory", memory.clone())]),
            limits: BTreeMap::from([("cpu", cpu), ("memory", memory)]),
        };
        let document = JobDocument {
            api_version: "batch/v1",
            kind: "Job",
            metadata: ObjectMetadata {
                name: name.clone(),
                labels: labels.clone(),
                annotations,
            },
            spec: JobSettings {
                backoff_limit: 0,
                active_deadline_seconds,
                ttl_seconds_after_finished: JOB_TTL_SECONDS,
                template: PodTemplate {
                    metadata: TemplateMetadata { labels },
                    spec: PodSettings {
                        restart_policy: "Never",
                        service_account_name: config.service_account_name.clone(),
                        automount_service_account_token: profile.automount_service_account_token(),
                        host_network: false,
                        host_pid: false,
                        host_ipc: false,
                        security_context: PodSecurityContext {
                            run_as_non_root: true,
                            seccomp_profile: SeccompProfile {
                                kind: "RuntimeDefault",
                            },
                        },
                        containers: vec![ContainerSettings {
                            name: "main",
                            image: config.image.clone(),
                            image_pull_policy: "IfNotPresent",
                            command: config.command.clone(),
                            args: config.args.clone(),
                            security_context: ContainerSecurityContext {
                                read_only_root_filesystem: true,
                                allow_privilege_escalation: false,
                                capabilities: LinuxCapabilities { drop: ["ALL"] },
                            },
                            resources,
                            volume_mounts: mounts,
                        }],
                        volumes,
                        host_aliases: host_aliases.to_vec(),
                    },
                },
            },
        };
        let expected =
            serde_json::to_value(&document).map_err(|_| KubernetesRunner::remote_failed())?;
        Ok(Self { expected, name })
    }

    fn matches(&self, actual: &Value) -> bool {
        let expected = &self.expected;
        actual.pointer("/kind").and_then(Value::as_str) == Some("Job")
            && actual.pointer("/metadata/name").and_then(Value::as_str) == Some(self.name.as_str())
            && Self::same(actual, expected, "/metadata/labels/flektor.io~1invocation")
            && Self::same(actual, expected, "/metadata/labels/flektor.io~1managed-by")
            && Self::same(actual, expected, "/metadata/annotations/flektor.io~1image")
            && Self::same(actual, expected, "/spec/backoffLimit")
            && Self::same(actual, expected, "/spec/activeDeadlineSeconds")
            && Self::same(actual, expected, "/spec/ttlSecondsAfterFinished")
            && Self::same(
                actual,
                expected,
                "/spec/template/metadata/labels/flektor.io~1invocation",
            )
            && Self::same(
                actual,
                expected,
                "/spec/template/metadata/labels/flektor.io~1managed-by",
            )
            && Self::same(actual, expected, "/spec/template/spec/restartPolicy")
            && Self::same(actual, expected, "/spec/template/spec/serviceAccountName")
            && Self::same(
                actual,
                expected,
                "/spec/template/spec/automountServiceAccountToken",
            )
            && Self::same_boolean(actual, expected, "/spec/template/spec/hostNetwork")
            && Self::same_boolean(actual, expected, "/spec/template/spec/hostPID")
            && Self::same_boolean(actual, expected, "/spec/template/spec/hostIPC")
            && Self::same(actual, expected, "/spec/template/spec/securityContext")
            && Self::same(actual, expected, "/spec/template/spec/volumes")
            && Self::host_aliases_match(actual, expected)
            && Self::safe_pod_extensions(actual)
            && Self::containers_match(actual, expected)
    }

    fn safe_pod_extensions(actual: &Value) -> bool {
        let Some(pod) = actual.pointer("/spec/template/spec") else {
            return false;
        };
        ["initContainers", "ephemeralContainers", "imagePullSecrets"]
            .iter()
            .all(|field| {
                pod.get(*field)
                    .is_none_or(|value| value.as_array().is_some_and(Vec::is_empty))
            })
            && pod.get("nodeName").is_none_or(Value::is_null)
            && pod
                .get("hostUsers")
                .and_then(Value::as_bool)
                .is_none_or(|host_users| host_users)
            && pod
                .get("shareProcessNamespace")
                .and_then(Value::as_bool)
                .is_none_or(|shared| !shared)
    }

    fn containers_match(actual: &Value, expected: &Value) -> bool {
        let Some(actual) = actual
            .pointer("/spec/template/spec/containers")
            .and_then(Value::as_array)
        else {
            return false;
        };
        let Some(expected) = expected
            .pointer("/spec/template/spec/containers")
            .and_then(Value::as_array)
        else {
            return false;
        };
        if actual.len() != 1 || expected.len() != 1 {
            return false;
        }
        [
            "name",
            "image",
            "imagePullPolicy",
            "command",
            "args",
            "securityContext",
            "volumeMounts",
        ]
        .iter()
        .all(|field| actual[0].get(*field) == expected[0].get(*field))
            && Self::resources_match(&actual[0], &expected[0])
            && actual[0].get("env").is_none_or(Value::is_null)
            && actual[0].get("envFrom").is_none_or(Value::is_null)
    }

    fn resources_match(actual: &Value, expected: &Value) -> bool {
        ["requests", "limits"].iter().all(|requirement| {
            ["cpu", "memory"].iter().all(|resource| {
                let actual = actual
                    .pointer(&format!("/resources/{requirement}/{resource}"))
                    .and_then(Value::as_str);
                let expected = expected
                    .pointer(&format!("/resources/{requirement}/{resource}"))
                    .and_then(Value::as_str);
                match (*resource, actual, expected) {
                    ("cpu", Some(actual), Some(expected)) => {
                        Self::cpu_millicores(actual) == Self::cpu_millicores(expected)
                    }
                    ("memory", Some(actual), Some(expected)) => {
                        Self::memory_bytes(actual) == Self::memory_bytes(expected)
                    }
                    _ => false,
                }
            })
        })
    }

    fn cpu_millicores(value: &str) -> Option<u64> {
        if let Some(millicores) = value.strip_suffix('m') {
            return millicores.parse().ok();
        }
        let (whole, fractional) = value.split_once('.').unwrap_or((value, ""));
        if fractional.len() > 3 || !fractional.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let whole = whole.parse::<u64>().ok()?.checked_mul(1000)?;
        let fraction = if fractional.is_empty() {
            0
        } else {
            fractional.parse::<u64>().ok()? * 10_u64.pow((3 - fractional.len()) as u32)
        };
        whole.checked_add(fraction)
    }

    fn memory_bytes(value: &str) -> Option<u64> {
        let suffix = value
            .chars()
            .rev()
            .take_while(|character| !character.is_ascii_digit() && *character != '.')
            .collect::<String>()
            .chars()
            .rev()
            .collect::<String>();
        let amount = value.strip_suffix(&suffix)?.parse::<u64>().ok()?;
        let multiplier = match suffix.as_str() {
            "" => 1,
            "k" => 1_000,
            "M" => 1_000_000,
            "G" => 1_000_000_000,
            "T" => 1_000_000_000_000,
            "P" => 1_000_000_000_000_000,
            "E" => 1_000_000_000_000_000_000,
            "Ki" => 1 << 10,
            "Mi" => 1 << 20,
            "Gi" => 1 << 30,
            "Ti" => 1 << 40,
            "Pi" => 1 << 50,
            "Ei" => 1 << 60,
            _ => return None,
        };
        amount.checked_mul(multiplier)
    }

    fn same(actual: &Value, expected: &Value, pointer: &str) -> bool {
        actual.pointer(pointer) == expected.pointer(pointer)
    }

    fn same_boolean(actual: &Value, expected: &Value, pointer: &str) -> bool {
        let expected = expected.pointer(pointer).and_then(Value::as_bool);
        let actual = actual.pointer(pointer).and_then(Value::as_bool);
        match (actual, expected) {
            (None, Some(false)) => true,
            (Some(actual), Some(expected)) => actual == expected,
            _ => false,
        }
    }

    fn host_aliases_match(actual: &Value, expected: &Value) -> bool {
        let actual = actual.pointer("/spec/template/spec/hostAliases");
        let expected = expected.pointer("/spec/template/spec/hostAliases");
        match (actual, expected) {
            (None, None) => true,
            (Some(actual), None) => actual.as_array().is_some_and(Vec::is_empty),
            (Some(actual), Some(expected)) => actual == expected,
            _ => false,
        }
    }
}

impl NetworkEgressPlan {
    fn new(
        policy: &EgressPolicy,
        pinned_addresses: &PinnedAddresses,
        metadata: &BTreeMap<String, Value>,
    ) -> Result<Self, OperatorError> {
        let mut destinations = BTreeMap::<Option<u16>, BTreeSet<IpAddr>>::new();
        let mut alias_names = BTreeMap::<IpAddr, BTreeSet<String>>::new();
        let mut destination_count = 0;
        for origin in &policy.allowed_origins {
            if !matches!(origin.scheme.as_str(), "http" | "https") || origin.port == Some(0) {
                return Err(KubernetesRunner::policy_denied());
            }
            let hostname = origin.host.trim_end_matches('.').to_ascii_lowercase();
            let ip = hostname.trim_matches(['[', ']']).parse::<IpAddr>().ok();
            let display_host =
                if ip.is_some_and(|address| address.is_ipv6()) && !hostname.starts_with('[') {
                    format!("[{hostname}]")
                } else {
                    hostname.clone()
                };
            let port_suffix = origin
                .port
                .map_or_else(String::new, |port| format!(":{port}"));
            let url = url::Url::parse(&format!(
                "{}://{}{port_suffix}/",
                origin.scheme, display_host
            ))
            .map_err(|_| KubernetesRunner::policy_denied())?;
            if !origin.matches(&url) || policy.validate_url(&url).is_err() {
                return Err(KubernetesRunner::policy_denied());
            }

            let addresses = if let Some(address) = ip {
                vec![(origin.port, address)]
            } else if let Some(port) = origin.port {
                pinned_addresses
                    .lookup(&hostname, port)
                    .unwrap_or_default()
                    .iter()
                    .copied()
                    .map(|address| (Some(port), address))
                    .collect()
            } else {
                Self::pinned_targets_for_host(metadata, pinned_addresses, &hostname)?
            };
            for (port, address) in addresses {
                if policy
                    .validate_resolved_address(&hostname, address)
                    .is_err()
                {
                    return Err(KubernetesRunner::policy_denied());
                }
                if destinations.entry(port).or_default().insert(address) {
                    destination_count += 1;
                    if destination_count > MAX_NETWORK_POLICY_DESTINATIONS {
                        return Err(KubernetesRunner::policy_denied());
                    }
                }
                if ip.is_none() {
                    alias_names
                        .entry(address)
                        .or_default()
                        .insert(hostname.clone());
                }
            }
        }
        let rules = destinations
            .into_iter()
            .map(|(port, addresses)| NetworkPolicyEgressRule {
                to: addresses
                    .into_iter()
                    .map(|address| NetworkPolicyPeer {
                        ip_block: IpBlock {
                            cidr: match address {
                                IpAddr::V4(address) => format!("{address}/32"),
                                IpAddr::V6(address) => format!("{address}/128"),
                            },
                        },
                    })
                    .collect(),
                ports: vec![NetworkPolicyPort {
                    protocol: "TCP",
                    port,
                }],
            })
            .collect();
        let host_aliases = alias_names
            .into_iter()
            .map(|(address, hostnames)| HostAlias {
                ip: address.to_string(),
                hostnames: hostnames.into_iter().collect(),
            })
            .collect();
        Ok(Self {
            rules,
            host_aliases,
        })
    }

    fn pinned_targets_for_host(
        metadata: &BTreeMap<String, Value>,
        pinned_addresses: &PinnedAddresses,
        hostname: &str,
    ) -> Result<Vec<(Option<u16>, IpAddr)>, OperatorError> {
        let Some(entries) = metadata
            .get(PINNED_ADDRESSES_METADATA_KEY)
            .and_then(Value::as_object)
        else {
            return Ok(Vec::new());
        };
        let mut targets = Vec::new();
        for key in entries.keys() {
            let Some((pinned_host, raw_port)) = key.rsplit_once(':') else {
                return Err(KubernetesRunner::policy_denied());
            };
            if pinned_host
                .trim_end_matches('.')
                .eq_ignore_ascii_case(hostname)
            {
                let port = raw_port
                    .parse::<u16>()
                    .ok()
                    .filter(|port| *port > 0)
                    .ok_or_else(KubernetesRunner::policy_denied)?;
                let addresses = pinned_addresses
                    .lookup(hostname, port)
                    .ok_or_else(KubernetesRunner::policy_denied)?;
                targets.extend(
                    addresses
                        .iter()
                        .copied()
                        .map(|address| (Some(port), address)),
                );
            }
        }
        Ok(targets)
    }
}

impl NetworkPolicyPlan {
    fn new(
        name: &str,
        identity: &InvocationIdentity,
        egress: Vec<NetworkPolicyEgressRule>,
    ) -> Result<Self, OperatorError> {
        let labels = BTreeMap::from([
            (
                INVOCATION_LABEL.into(),
                identity.remote_resource_name().to_string(),
            ),
            (OWNER_LABEL.into(), "flektor".into()),
        ]);
        let document = NetworkPolicyDocument {
            api_version: "networking.k8s.io/v1",
            kind: "NetworkPolicy",
            metadata: ObjectMetadata {
                name: name.to_owned(),
                labels: labels.clone(),
                annotations: BTreeMap::new(),
            },
            spec: NetworkPolicySettings {
                pod_selector: LabelSelector {
                    match_labels: labels,
                },
                policy_types: ["Egress"],
                egress,
            },
        };
        let expected =
            serde_json::to_value(&document).map_err(|_| KubernetesRunner::remote_failed())?;
        Ok(Self {
            expected,
            name: name.to_owned(),
        })
    }

    fn matches(&self, actual: &Value) -> bool {
        actual.get("apiVersion") == self.expected.get("apiVersion")
            && actual.get("kind") == self.expected.get("kind")
            && actual.pointer("/metadata/name") == self.expected.pointer("/metadata/name")
            && actual.pointer("/metadata/labels/flektor.io~1invocation")
                == self
                    .expected
                    .pointer("/metadata/labels/flektor.io~1invocation")
            && actual.pointer("/metadata/labels/flektor.io~1managed-by")
                == self
                    .expected
                    .pointer("/metadata/labels/flektor.io~1managed-by")
            && actual.get("spec") == self.expected.get("spec")
    }
}

#[cfg(test)]
mod tests {
    use super::{
        KubernetesJournalReceipt, KubernetesOutput, KubernetesProviderProfile, KubernetesRunner,
    };
    use crate::provider_kubernetes::runner::JobPlan;
    use flektor_host::external_execution::{ExternalConnector, InvocationIdentity};
    use flektor_kubernetes::KubernetesConfig;
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::Instant;

    fn identity() -> InvocationIdentity {
        InvocationIdentity::from_parts(
            "execution",
            "run",
            "invocation",
            ExternalConnector::Kubernetes,
        )
        .expect("invocation identity")
    }

    fn config() -> KubernetesConfig {
        KubernetesConfig {
            image: "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            namespace: "jobs".into(),
            job_name: "batch".into(),
            service_account_name: "worker".into(),
            command: vec!["/app/run".into()],
            args: Vec::new(),
            secret_names: vec!["job-secret".into()],
            kubeconfig: Some("@secret.KUBECONFIG".into()),
            timeout_ms: 1000,
            max_log_bytes: 64,
        }
    }

    #[test]
    fn old_journal_receipt_schema_is_rejected_as_uncertain() {
        // Arrange
        let mut receipt = KubernetesJournalReceipt::from_result(&Ok(KubernetesOutput {
            success: true,
            exit_code: 0,
            stdout: "completed".into(),
            stderr: String::new(),
            stdout_truncated: false,
            stderr_truncated: false,
            logs_suppressed: false,
        }));
        receipt.schema_version = 0;
        let encoded = serde_json::to_vec(&receipt).expect("serialized old receipt");

        // Act
        let result = KubernetesRunner::restore_receipt(&encoded);

        // Assert
        assert_eq!(
            result
                .err()
                .expect("old receipt must not be reinterpreted")
                .code,
            "EXTERNAL_OUTCOME_UNCERTAIN"
        );
    }

    fn profile() -> KubernetesProviderProfile {
        KubernetesProviderProfile::parse(json!({
            "allowedApiServers": ["https://kube.example:6443"],
            "allowedNamespaces": {"jobs": ["worker"]},
            "kubeconfigSecretHandles": ["KUBECONFIG"],
            "maxCpuMillicores": 1000,
            "maxMemoryBytes": 536870912,
            "allowedSecretNames": ["job-secret"]
        }))
        .expect("valid provider profile")
    }

    #[test]
    fn job_plan_is_deterministic_and_has_closed_security_and_resource_settings() {
        // Arrange
        let first = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("job plan");

        // Act
        let second = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("same identity has a stable name");
        let job = &first.expected;

        // Assert
        assert_eq!(first.name, second.name);
        assert!(first.name.len() <= 63);
        assert_eq!(
            job.pointer("/spec/template/spec/hostPID"),
            Some(&json!(false))
        );
        assert_eq!(
            job.pointer("/spec/template/spec/hostIPC"),
            Some(&json!(false))
        );
        assert_eq!(
            job.pointer("/spec/template/spec/securityContext/seccompProfile/type"),
            Some(&json!("RuntimeDefault"))
        );
        assert!(job.pointer("/spec/template/spec/hostPid").is_none());
        assert!(job.pointer("/spec/template/spec/hostIpc").is_none());
        assert_eq!(job.pointer("/spec/backoffLimit"), Some(&json!(0)));
        assert_eq!(
            job.pointer("/spec/template/spec/automountServiceAccountToken"),
            Some(&json!(false))
        );
        assert_eq!(
            job.pointer("/spec/template/spec/containers/0/resources/limits/cpu"),
            Some(&json!("1000m"))
        );
        assert_eq!(
            job.pointer("/spec/template/spec/containers/0/securityContext/capabilities/drop/0"),
            Some(&json!("ALL"))
        );
        assert_eq!(
            job.pointer("/spec/template/spec/volumes/0/secret/defaultMode"),
            Some(&json!(0o444)),
            "the non-root container user must be able to read the Secret"
        );
        assert_eq!(
            job.pointer("/spec/template/spec/volumes/0/secret/secretName"),
            Some(&json!("job-secret"))
        );
        assert!(
            job.pointer("/spec/template/spec/containers/0/env")
                .is_none()
        );
    }

    #[test]
    fn job_reconciliation_rejects_mutated_image_and_identity() {
        // Arrange
        let plan = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("job plan");
        let mut existing = plan.expected.clone();

        // Act
        existing["spec"]["template"]["spec"]["containers"][0]["image"] = json!(
            "registry.example/other@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        );

        // Assert
        assert!(!plan.matches(&existing));
    }

    #[test]
    fn job_reconciliation_accepts_kubernetes_normalized_resource_quantities() {
        // Arrange
        let plan = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("job plan");
        let mut existing = plan.expected.clone();
        let resources = &mut existing["spec"]["template"]["spec"]["containers"][0]["resources"];
        for requirement in ["requests", "limits"] {
            resources[requirement]["cpu"] = json!("1");
            resources[requirement]["memory"] = json!("512Mi");
        }

        // Act
        let matches = plan.matches(&existing);

        // Assert
        assert!(matches);
    }

    #[test]
    fn job_reconciliation_accepts_omitted_false_host_network_defaults() {
        // Arrange
        let plan = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("job plan");
        let mut existing = plan.expected.clone();
        let spec = existing["spec"]["template"]["spec"]
            .as_object_mut()
            .expect("pod spec is an object");
        spec.remove("hostNetwork");
        spec.remove("hostPID");
        spec.remove("hostIPC");

        // Act
        let matches = plan.matches(&existing);

        // Assert
        assert!(matches);
    }

    #[test]
    fn job_reconciliation_rejects_injected_init_containers() {
        // Arrange
        let plan = JobPlan::new(
            &config(),
            &profile(),
            &identity(),
            Instant::now() + Duration::from_secs(10),
            &[],
        )
        .expect("job plan");
        let mut existing = plan.expected.clone();
        existing["spec"]["template"]["spec"]["initContainers"] = json!([{
            "name": "injected",
            "image": "registry.example/other@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        }]);

        // Act
        let matches = plan.matches(&existing);

        // Assert
        assert!(!matches);
    }
}
