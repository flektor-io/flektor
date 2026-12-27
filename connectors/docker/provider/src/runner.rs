use std::ffi::OsStr as FfiOsStr;
use std::path::Path as PathPath;
use std::time::Duration;

use flektor_docker::{DockerConfig, DockerMount, DockerNetworkMode, DockerOutput, PullPolicy};
use flektor_host::external_execution::{ExternalConnector, ExternalError, InvocationIdentity};
use flektor_plugin_sdk::{
    ConnectorErrorKind, ConnectorHostContext, Invocation, InvocationJournalOutcome, OperatorError,
    sha256_hex,
};
use hyper::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::provider_docker::DockerHandler;
use crate::provider_docker::engine::DockerEngineClient;
use crate::provider_docker::profile::{DockerProviderProfile, ValidatedDockerAccess};
use crate::provider_docker::secrets::SecretFileSet;

const MAX_PULL_LINE_BYTES: usize = 64 * 1024;
const CLEANUP_GRACE: Duration = Duration::from_secs(5);
const INVOCATION_LABEL: &str = "io.flektor.invocation";
const OWNER_LABEL: &str = "io.flektor.owner";
const DOCKER_JOURNAL_RECEIPT_SCHEMA_VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DockerJournalReceipt {
    schema_version: u32,
    outcome: DockerJournalOutcome,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", content = "receipt", rename_all = "snake_case")]
enum DockerJournalOutcome {
    Succeeded(DockerOutput),
    Failed(OperatorError),
}

impl DockerJournalReceipt {
    fn from_result(result: &Result<DockerOutput, OperatorError>) -> Self {
        Self {
            schema_version: DOCKER_JOURNAL_RECEIPT_SCHEMA_VERSION,
            outcome: match result {
                Ok(output) => DockerJournalOutcome::Succeeded(output.clone()),
                Err(error) => DockerJournalOutcome::Failed(error.clone()),
            },
        }
    }

    fn into_result(self) -> Result<DockerOutput, OperatorError> {
        if self.schema_version != DOCKER_JOURNAL_RECEIPT_SCHEMA_VERSION {
            return Err(Self::journal_uncertain());
        }
        match self.outcome {
            DockerJournalOutcome::Succeeded(output) => Ok(output),
            DockerJournalOutcome::Failed(error) => Err(error),
        }
    }

    fn journal_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "Docker execution outcome could not be reconciled",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }
}

pub(crate) struct DockerRunner;

impl DockerRunner {
    pub(crate) async fn run(
        invocation: &Invocation,
        config: &DockerConfig,
        profile: &DockerProviderProfile,
    ) -> Result<DockerOutput, OperatorError> {
        let access = profile.validate_config(config, invocation.hermetic)?;
        if config.network_mode == DockerNetworkMode::Bridge
            && (!profile.allows_network() || !Self::has_explicit_egress_grant(invocation))
        {
            return Err(Self::policy_denied());
        }
        if config.network_mode == DockerNetworkMode::Bridge {
            return Err(Self::egress_enforcement_unavailable());
        }
        let deadline = Self::deadline(invocation, config.timeout_ms);
        let host_context = invocation
            .services
            .host_context
            .as_ref()
            .and_then(|context| context.downcast_ref::<ConnectorHostContext>())
            .ok_or_else(Self::reservation_unavailable)?;
        let metadata_scope = invocation
            .metadata
            .get("flektor.scopeKey")
            .and_then(Value::as_str);
        if metadata_scope.is_some_and(|scope| scope != host_context.scope_key()) {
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
            ExternalConnector::Docker,
        )
        .map_err(|error| error.operator_error())?;
        let resource_name = identity.remote_resource_name().to_string();
        let reservation_provider = host_context
            .reservation_provider()
            .ok_or_else(Self::reservation_unavailable)?;
        let reservation = reservation_provider
            .acquire("docker", &resource_name, profile.max_concurrent())
            .await?;
        let fingerprint = match Self::journal_fingerprint(invocation, config, &access) {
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
                let cleanup_client =
                    match DockerEngineClient::connect(&access.daemon_socket, deadline).await {
                        Ok(client) => client,
                        Err(_) => {
                            let result =
                                Err(ExternalError::outcome_uncertain(&identity).operator_error());
                            DockerHandler::finalize_reservation(reservation, &result).await?;
                            return result;
                        }
                    };
                let cleanup_ok = Self::cleanup(&cleanup_client, &identity, &resource_name).await;
                let result = if cleanup_ok {
                    restored
                } else {
                    Err(ExternalError::outcome_uncertain(&identity).operator_error())
                };
                DockerHandler::finalize_reservation(reservation, &result).await?;
                return result;
            }
            InvocationJournalOutcome::Conflict => {
                reservation.release().await?;
                return Err(Self::policy_denied());
            }
            // An outcome that this connector does not know cannot prove that nothing ran.
            _ => {
                let result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
                DockerHandler::finalize_reservation(reservation, &result).await?;
                return result;
            }
        };
        let client = match DockerEngineClient::connect(&access.daemon_socket, deadline).await {
            Ok(client) => client,
            Err(error) if may_create => {
                let release_result = journal_provider.release(claim).await;
                reservation.release().await?;
                release_result.map_err(|_| Self::journal_unavailable())?;
                return Err(error);
            }
            Err(_) => {
                let result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
                DockerHandler::finalize_reservation(reservation, &result).await?;
                return result;
            }
        };
        let scoped_secrets = invocation.organization_scoped_secrets()?;
        let secrets = match SecretFileSet::prepare(config, &scoped_secrets) {
            Ok(secrets) => secrets,
            Err(error) => {
                let release_result = journal_provider.release(claim).await;
                reservation.release().await?;
                release_result.map_err(|_| Self::journal_unavailable())?;
                return Err(error);
            }
        };
        let result = Self::execute(
            invocation,
            config,
            &client,
            &access,
            &secrets,
            &identity,
            &resource_name,
            may_create,
        )
        .await;
        let mut result = result;
        if !result
            .as_ref()
            .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
        {
            let receipt = match serde_json::to_vec(&DockerJournalReceipt::from_result(&result)) {
                Ok(receipt) => receipt,
                Err(_) => {
                    result = Err(DockerJournalReceipt::journal_uncertain());
                    drop(secrets);
                    DockerHandler::finalize_reservation(reservation, &result).await?;
                    return result;
                }
            };
            if journal_provider.complete(claim, receipt).await.is_err() {
                result = Err(DockerJournalReceipt::journal_uncertain());
            }
        }
        if !Self::cleanup(&client, &identity, &resource_name).await {
            result = Err(ExternalError::outcome_uncertain(&identity).operator_error());
        }
        drop(secrets);
        DockerHandler::finalize_reservation(reservation, &result).await?;
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Container execution keeps the invocation, access grant, secret files, identity, and creation permission explicit so each is validated before the engine call."
    )]
    async fn execute(
        invocation: &Invocation,
        config: &DockerConfig,
        client: &DockerEngineClient,
        access: &ValidatedDockerAccess,
        secrets: &SecretFileSet,
        identity: &InvocationIdentity,
        resource_name: &str,
        may_create: bool,
    ) -> Result<DockerOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let existing = Self::inspect_container(client, resource_name).await?;
        let container = if let Some(existing) = existing {
            if !Self::container_matches(&existing, config, access, secrets, identity, resource_name)
            {
                return Err(ExternalError::outcome_uncertain(identity).operator_error());
            }
            existing
        } else {
            if !may_create {
                return Err(ExternalError::outcome_uncertain(identity).operator_error());
            }
            Self::ensure_image(invocation, client, config).await?;
            invocation.services.check_cancelled()?;
            let body = Self::container_spec(config, access, secrets, identity)?;
            let create = client
                .request_json(
                    Method::POST,
                    &format!(
                        "/containers/create?name={}",
                        Self::encode_query(resource_name)
                    ),
                    Some(body),
                )
                .await?;
            let id = if create.status == StatusCode::CONFLICT {
                let Some(existing) = Self::inspect_container(client, resource_name).await? else {
                    return Err(ExternalError::outcome_uncertain(identity).operator_error());
                };
                if !Self::container_matches(
                    &existing,
                    config,
                    access,
                    secrets,
                    identity,
                    resource_name,
                ) {
                    return Err(ExternalError::outcome_uncertain(identity).operator_error());
                }
                existing
                    .get("Id")
                    .and_then(Value::as_str)
                    .ok_or_else(DockerEngineClient::remote_failed)?
                    .to_owned()
            } else if create.status.is_success() {
                let value: Value = serde_json::from_slice(&create.body)
                    .map_err(|_| DockerEngineClient::remote_failed())?;
                value
                    .get("Id")
                    .and_then(Value::as_str)
                    .ok_or_else(DockerEngineClient::remote_failed)?
                    .to_owned()
            } else {
                return Err(DockerEngineClient::status_error(create.status));
            };
            let start = client
                .request_json(Method::POST, &format!("/containers/{id}/start"), None)
                .await?;
            if !start.status.is_success() && start.status != StatusCode::NOT_MODIFIED {
                return Err(DockerEngineClient::status_error(start.status));
            }
            Self::inspect_container(client, resource_name)
                .await?
                .ok_or_else(|| ExternalError::outcome_uncertain(identity).operator_error())?
        };
        invocation.services.check_cancelled()?;
        let container_id = container
            .get("Id")
            .and_then(Value::as_str)
            .ok_or_else(DockerEngineClient::remote_failed)?;
        let state = Self::container_state(&container)?;
        let waited_status = if state.get("Running").and_then(Value::as_bool) == Some(true) {
            Some(Self::wait_for_container(invocation, client, container_id).await?)
        } else if state.get("Status").and_then(Value::as_str) == Some("created") {
            let start = client
                .request_json(
                    Method::POST,
                    &format!("/containers/{container_id}/start"),
                    None,
                )
                .await?;
            if !start.status.is_success() && start.status != StatusCode::NOT_MODIFIED {
                return Err(DockerEngineClient::status_error(start.status));
            }
            Some(Self::wait_for_container(invocation, client, container_id).await?)
        } else if state.get("Running").and_then(Value::as_bool) != Some(false) {
            return Err(ExternalError::outcome_uncertain(identity).operator_error());
        } else {
            None
        };
        invocation.services.check_cancelled()?;
        let inspected = Self::inspect_container(client, resource_name)
            .await?
            .ok_or_else(|| ExternalError::outcome_uncertain(identity).operator_error())?;
        let state = Self::container_state(&inspected)?;
        let logs_response = client
            .request_stream(
                Method::GET,
                &format!("/containers/{container_id}/logs?stdout=1&stderr=1&follow=0"),
                None,
            )
            .await?;
        if !logs_response.status().is_success() {
            return Err(DockerEngineClient::status_error(logs_response.status()));
        }
        let logs = tokio::select! {
            biased;
            _ = invocation.services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
            logs = client.read_logs(logs_response.into_body(), config.max_output_bytes) => logs?,
        };
        let mut logs = logs;
        secrets.redact(&mut logs);
        let oom_killed = state
            .get("OOMKilled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let exit_code = state
            .get("ExitCode")
            .and_then(Value::as_i64)
            .and_then(|value| i32::try_from(value).ok());
        if waited_status.is_some_and(|status| Some(status) != exit_code) {
            return Err(ExternalError::outcome_uncertain(identity).operator_error());
        }
        let stdout = String::from_utf8_lossy(&logs.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&logs.stderr).into_owned();
        if oom_killed || exit_code.is_none_or(|code| code != 0) {
            let reason = if oom_killed {
                "Docker container was terminated after exceeding its memory limit".to_owned()
            } else {
                format!(
                    "Docker container exited with status {}",
                    exit_code.unwrap_or(-1)
                )
            };
            let mut error = OperatorError::new("EXTERNAL_REMOTE_FAILED", reason)
                .with_kind(ConnectorErrorKind::Terminal);
            if let Some(code) = exit_code {
                error.details.insert("exitCode".into(), json!(code));
            }
            if oom_killed {
                error.details.insert("oomKilled".into(), json!(true));
            }
            error.details.insert("stdout".into(), json!(stdout));
            error.details.insert("stderr".into(), json!(stderr));
            error
                .details
                .insert("stdoutTruncated".into(), json!(logs.stdout_truncated));
            error
                .details
                .insert("stderrTruncated".into(), json!(logs.stderr_truncated));
            return Err(error);
        }
        Ok(DockerOutput {
            exit_code,
            success: true,
            stdout,
            stderr,
            stdout_truncated: logs.stdout_truncated,
            stderr_truncated: logs.stderr_truncated,
            oom_killed,
            failure_reason: None,
        })
    }

    fn journal_fingerprint(
        invocation: &Invocation,
        config: &DockerConfig,
        access: &ValidatedDockerAccess,
    ) -> Result<String, OperatorError> {
        let egress_policy = if invocation.egress_policy_json.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice::<Value>(&invocation.egress_policy_json)
                .map_err(|_| Self::policy_denied())?
        };
        let material = json!({
            "receiptSchemaVersion": DOCKER_JOURNAL_RECEIPT_SCHEMA_VERSION,
            "config": config,
            "daemonSocket": access.daemon_socket,
            "mountSources": access.mount_sources,
            "egressPolicy": egress_policy,
            "pinnedAddresses": invocation.metadata.get("flektor.egress.pinned.v1"),
        });
        let bytes =
            serde_json::to_vec(&material).map_err(|_| DockerEngineClient::remote_failed())?;
        Ok(format!("sha256:{}", sha256_hex(&bytes)))
    }

    fn restore_receipt(receipt: &[u8]) -> Result<DockerOutput, OperatorError> {
        serde_json::from_slice::<DockerJournalReceipt>(receipt)
            .map_err(|_| DockerJournalReceipt::journal_uncertain())?
            .into_result()
    }

    fn journal_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_JOURNAL_UNAVAILABLE",
            "Docker execution journal is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    async fn ensure_image(
        invocation: &Invocation,
        client: &DockerEngineClient,
        config: &DockerConfig,
    ) -> Result<(), OperatorError> {
        let present = Self::inspect_image(client, &config.image).await?;
        let should_pull = match &config.pull_policy {
            PullPolicy::Never => false,
            PullPolicy::IfNotPresent => !present,
            PullPolicy::Always => true,
        };
        if matches!(&config.pull_policy, PullPolicy::Never) && !present {
            return Err(DockerEngineClient::remote_failed());
        }
        if should_pull {
            invocation.services.check_cancelled()?;
            let path = format!(
                "/images/create?fromImage={}",
                Self::encode_query(&config.image)
            );
            let response = tokio::select! {
                biased;
                _ = invocation.services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
                response = client.request_stream(Method::POST, &path, None) => response?,
            };
            if !response.status().is_success() {
                return Err(DockerEngineClient::status_error(response.status()));
            }
            tokio::select! {
                biased;
                _ = invocation.services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
                result = client.read_json_lines(response.into_body(), MAX_PULL_LINE_BYTES) => result?,
            }
        }
        if !Self::inspect_image(client, &config.image).await? {
            return Err(DockerEngineClient::remote_failed());
        }
        Ok(())
    }

    async fn inspect_image(
        client: &DockerEngineClient,
        image_ref: &str,
    ) -> Result<bool, OperatorError> {
        let response = client
            .request_json(
                Method::GET,
                &format!("/images/{}/json", Self::encode_path(image_ref)),
                None,
            )
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !response.status.is_success() {
            return Err(DockerEngineClient::status_error(response.status));
        }
        let inspected: Value = serde_json::from_slice(&response.body)
            .map_err(|_| DockerEngineClient::remote_failed())?;
        let requested = inspected
            .get("RepoDigests")
            .and_then(Value::as_array)
            .is_some_and(|digests| {
                digests
                    .iter()
                    .any(|digest| digest.as_str() == Some(image_ref))
            });
        Ok(requested)
    }

    async fn inspect_container(
        client: &DockerEngineClient,
        name: &str,
    ) -> Result<Option<Value>, OperatorError> {
        let response = client
            .request_json(
                Method::GET,
                &format!("/containers/{}/json", Self::encode_path(name)),
                None,
            )
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status.is_success() {
            return Err(DockerEngineClient::status_error(response.status));
        }
        let container: Value = serde_json::from_slice(&response.body)
            .map_err(|_| DockerEngineClient::remote_failed())?;
        Ok(Some(container))
    }

    fn container_matches(
        container: &Value,
        config: &DockerConfig,
        access: &ValidatedDockerAccess,
        secrets: &SecretFileSet,
        identity: &InvocationIdentity,
        name: &str,
    ) -> bool {
        let labels = container
            .get("Config")
            .and_then(|value| value.get("Labels"));
        if labels
            .and_then(|value| value.get(INVOCATION_LABEL))
            .and_then(Value::as_str)
            != Some(identity.remote_resource_name().as_str())
            || labels
                .and_then(|value| value.get(OWNER_LABEL))
                .and_then(Value::as_str)
                != Some("flektor")
            || container.get("Name").and_then(Value::as_str) != Some(format!("/{name}").as_str())
            || container
                .get("Config")
                .and_then(|value| value.get("Image"))
                .and_then(Value::as_str)
                != Some(config.image.as_str())
        {
            return false;
        }
        let config_value = container.get("Config");
        let mut expected_environment = config
            .environment
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>();
        expected_environment.extend(secrets.environment());
        let mut expected_command = Vec::with_capacity(config.args.len() + config.command.len());
        expected_command.extend(config.args.iter().cloned());
        expected_command.extend(config.command.iter().cloned());
        if config_value
            .and_then(|value| value.get("Env"))
            .and_then(Value::as_array)
            .is_none_or(|environment| {
                expected_environment.iter().any(|expected| {
                    !environment
                        .iter()
                        .any(|actual| actual.as_str() == Some(expected.as_str()))
                })
            })
            || config_value
                .and_then(|value| value.get("Cmd"))
                .and_then(Value::as_array)
                .is_none_or(|command| command != &expected_command)
        {
            return false;
        }
        let host = container.get("HostConfig");
        host.and_then(|value| value.get("Memory"))
            .and_then(Value::as_u64)
            == Some(config.memory_bytes)
            && host
                .and_then(|value| value.get("MemorySwap"))
                .and_then(Value::as_i64)
                == i64::try_from(config.memory_bytes).ok()
            && host
                .and_then(|value| value.get("NanoCpus"))
                .and_then(Value::as_u64)
                == Some(config.cpu_nano_cpus)
            && host
                .and_then(|value| value.get("PidsLimit"))
                .and_then(Value::as_i64)
                == Some(i64::from(config.pids_limit))
            && host
                .and_then(|value| value.get("ReadonlyRootfs"))
                .and_then(Value::as_bool)
                == Some(true)
            && host
                .and_then(|value| value.get("Privileged"))
                .and_then(Value::as_bool)
                == Some(false)
            && Self::is_empty_array(host.and_then(|value| value.get("CapAdd")))
            && Self::is_empty_array(host.and_then(|value| value.get("Devices")))
            && Self::is_empty_array(host.and_then(|value| value.get("DeviceRequests")))
            && Self::is_empty_array(host.and_then(|value| value.get("Binds")))
            && Self::is_empty_array(host.and_then(|value| value.get("VolumesFrom")))
            && host
                .and_then(|value| value.get("NetworkMode"))
                .and_then(Value::as_str)
                == Some(match config.network_mode {
                    DockerNetworkMode::None => "none",
                    DockerNetworkMode::Bridge => "bridge",
                })
            && host
                .and_then(|value| value.get("StorageOpt"))
                .and_then(|value| value.get("size"))
                .and_then(Value::as_str)
                == Some(format!("{}b", config.writable_bytes).as_str())
            && host
                .and_then(|value| value.get("Tmpfs"))
                .and_then(|value| value.get("/tmp"))
                .and_then(Value::as_str)
                == Some(Self::tmpfs_options(config).as_str())
            && host
                .and_then(|value| value.get("ShmSize"))
                .and_then(Value::as_u64)
                == Some(Self::tmpfs_bytes(config))
            && Self::contains_string(host.and_then(|value| value.get("CapDrop")), "ALL")
            && Self::contains_string(
                host.and_then(|value| value.get("SecurityOpt")),
                "no-new-privileges:true",
            )
            && Self::mounts_match(container, config, access, secrets)
    }

    fn contains_string(value: Option<&Value>, expected: &str) -> bool {
        value
            .and_then(Value::as_array)
            .is_some_and(|values| values.iter().any(|value| value.as_str() == Some(expected)))
    }

    fn is_empty_array(value: Option<&Value>) -> bool {
        value.is_none_or(|value| value.is_null() || value.as_array().is_some_and(Vec::is_empty))
    }

    fn mounts_match(
        container: &Value,
        config: &DockerConfig,
        access: &ValidatedDockerAccess,
        secrets: &SecretFileSet,
    ) -> bool {
        // The top-level `Mounts` list uses other field names and includes the image volumes.
        let mounts = container
            .get("HostConfig")
            .and_then(|value| value.get("Mounts"))
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        if mounts.len() != config.mounts.len() + secrets.targets().count() {
            return false;
        }
        for (mount, source) in config.mounts.iter().zip(&access.mount_sources) {
            let source = source.to_string_lossy();
            if !mounts.iter().any(|candidate| {
                candidate.get("Source").and_then(Value::as_str) == Some(source.as_ref())
                    && candidate.get("Target").and_then(Value::as_str)
                        == Some(mount.target.as_str())
                    && candidate
                        .get("ReadOnly")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                        == mount.read_only
            }) {
                return false;
            }
        }
        secrets.targets().all(|target| {
            mounts.iter().any(|candidate| {
                let source = candidate.get("Source").and_then(Value::as_str);
                candidate.get("Target").and_then(Value::as_str) == Some(target.as_str())
                    && candidate.get("ReadOnly").and_then(Value::as_bool) == Some(true)
                    && source.is_some_and(Self::is_secret_file_source)
                    && source != Some(access.daemon_socket.to_string_lossy().as_ref())
            })
        })
    }

    fn is_secret_file_source(source: &str) -> bool {
        let path = PathPath::new(source);
        path.file_name()
            .and_then(FfiOsStr::to_str)
            .is_some_and(|name| name.starts_with("secret-"))
            && path
                .parent()
                .and_then(PathPath::file_name)
                .and_then(FfiOsStr::to_str)
                .is_some_and(|name| name.starts_with("flektor-docker-"))
    }

    fn container_spec(
        config: &DockerConfig,
        access: &ValidatedDockerAccess,
        secrets: &SecretFileSet,
        identity: &InvocationIdentity,
    ) -> Result<Value, OperatorError> {
        let secret_mounts = secrets.bind_mounts();
        let mut mounts = Vec::with_capacity(config.mounts.len() + secret_mounts.len());
        for (mount, source) in config.mounts.iter().zip(&access.mount_sources) {
            mounts.push(Self::mount_spec(mount, source.to_string_lossy().as_ref()));
        }
        mounts.extend(secret_mounts);
        let mut environment = config
            .environment
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>();
        environment.extend(secrets.environment());
        let mut command = Vec::with_capacity(config.args.len() + config.command.len());
        command.extend(config.args.iter().cloned());
        command.extend(config.command.iter().cloned());
        Ok(json!({
            "Image": config.image.as_str(),
            "Cmd": command,
            "Env": environment,
            "AttachStdout": true,
            "AttachStderr": true,
            "Tty": false,
            "Labels": {
                (INVOCATION_LABEL): identity.remote_resource_name().as_str(),
                (OWNER_LABEL): "flektor"
            },
            "HostConfig": {
                "AutoRemove": false,
                "Memory": config.memory_bytes,
                "MemorySwap": config.memory_bytes,
                "NanoCpus": config.cpu_nano_cpus,
                "PidsLimit": i64::from(config.pids_limit),
                "StorageOpt": {"size": format!("{}b", config.writable_bytes)},
                "ReadonlyRootfs": true,
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges:true"],
                "NetworkMode": match config.network_mode {
                    DockerNetworkMode::None => "none",
                    DockerNetworkMode::Bridge => "bridge"
                },
                "Tmpfs": {"/tmp": Self::tmpfs_options(config)},
                "ShmSize": Self::tmpfs_bytes(config),
                "Mounts": mounts
            }
        }))
    }

    fn mount_spec(mount: &DockerMount, source: &str) -> Value {
        json!({
            "Type": "bind",
            "Source": source,
                "Target": mount.target.as_str(),
            "ReadOnly": mount.read_only
        })
    }

    fn tmpfs_bytes(config: &DockerConfig) -> u64 {
        config.writable_bytes.min(64 * 1024 * 1024)
    }

    fn tmpfs_options(config: &DockerConfig) -> String {
        format!("rw,noexec,nosuid,nodev,size={}", Self::tmpfs_bytes(config))
    }

    async fn wait_for_container(
        invocation: &Invocation,
        client: &DockerEngineClient,
        id: &str,
    ) -> Result<i32, OperatorError> {
        let path = format!("/containers/{id}/wait?condition=not-running");
        let response = tokio::select! {
            biased;
            _ = invocation.services.cancellation.cancelled() => return Err(OperatorError::cancelled()),
            response = client.request_json(
                Method::POST,
                &path,
                None,
            ) => response?,
        };
        if !response.status.is_success() {
            return Err(DockerEngineClient::status_error(response.status));
        }
        let result: Value = serde_json::from_slice(&response.body)
            .map_err(|_| DockerEngineClient::remote_failed())?;
        if result.get("Error").is_some_and(|error| !error.is_null()) {
            return Err(DockerEngineClient::remote_failed());
        }
        result
            .get("StatusCode")
            .and_then(Value::as_i64)
            .and_then(|code| i32::try_from(code).ok())
            .ok_or_else(DockerEngineClient::remote_failed)
    }

    async fn cleanup(
        client: &DockerEngineClient,
        identity: &InvocationIdentity,
        name: &str,
    ) -> bool {
        let cleanup_client = client.with_deadline(Instant::now() + CLEANUP_GRACE);
        let inspected = match Self::inspect_container(&cleanup_client, name).await {
            Ok(None) => return true,
            Ok(Some(container)) => container,
            Err(_) => return false,
        };
        let labels = inspected
            .get("Config")
            .and_then(|value| value.get("Labels"));
        let is_owned = labels
            .and_then(|value| value.get(INVOCATION_LABEL))
            .and_then(Value::as_str)
            == Some(identity.remote_resource_name().as_str())
            && labels
                .and_then(|value| value.get(OWNER_LABEL))
                .and_then(Value::as_str)
                == Some("flektor");
        if !is_owned {
            return false;
        }
        let id = match inspected.get("Id").and_then(Value::as_str) {
            Some(id) => id,
            None => return false,
        };
        let deleted = match cleanup_client
            .request_json(
                Method::DELETE,
                &format!("/containers/{id}?force=true&v=true"),
                None,
            )
            .await
        {
            Ok(response) => {
                response.status.is_success() || response.status == StatusCode::NOT_FOUND
            }
            Err(_) => false,
        };
        if !deleted {
            return false;
        }
        matches!(
            Self::inspect_container(&cleanup_client, name).await,
            Ok(None)
        )
    }

    fn container_state(container: &Value) -> Result<&Value, OperatorError> {
        container
            .get("State")
            .ok_or_else(DockerEngineClient::remote_failed)
    }

    fn has_explicit_egress_grant(invocation: &Invocation) -> bool {
        let Ok(policy) = serde_json::from_slice::<Value>(&invocation.egress_policy_json) else {
            return false;
        };
        policy
            .get("allowedOrigins")
            .and_then(Value::as_array)
            .is_some_and(|origins| !origins.is_empty())
    }

    fn deadline(invocation: &Invocation, timeout_ms: u64) -> Instant {
        let configured = Instant::now() + Duration::from_millis(timeout_ms);
        invocation
            .services
            .deadline
            .map(Instant::from_std)
            .map_or(configured, |invocation| invocation.min(configured))
    }

    fn encode_query(value: &str) -> String {
        Self::percent_encode(value, false)
    }

    fn encode_path(value: &str) -> String {
        Self::percent_encode(value, true)
    }

    fn percent_encode(value: &str, keep_slash: bool) -> String {
        let mut encoded = String::with_capacity(value.len());
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric()
                || matches!(byte, b'-' | b'_' | b'.' | b'~')
                || (keep_slash && matches!(byte, b'/' | b':' | b'@'))
            {
                encoded.push(char::from(byte));
            } else {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                encoded.push('%');
                encoded.push(char::from(HEX[usize::from(byte >> 4)]));
                encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
            }
        }
        encoded
    }

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Docker request is outside the Host and tenant network profile",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn reservation_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_RESERVATION_UNAVAILABLE",
            "Host external execution reservation is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn egress_enforcement_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            "Docker egress filtering is unavailable; bridge networking is disabled",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{DockerJournalReceipt, DockerRunner};
    use flektor_plugin_sdk::OperatorError;

    #[test]
    fn old_journal_receipt_schema_is_rejected_as_uncertain() {
        // Arrange
        let mut receipt = DockerJournalReceipt::from_result(&Err(OperatorError::new(
            "EXTERNAL_REMOTE_FAILED",
            "remote command failed",
        )));
        receipt.schema_version = 0;
        let encoded = serde_json::to_vec(&receipt).expect("serialized old receipt");

        // Act
        let result = DockerRunner::restore_receipt(&encoded);

        // Assert
        assert_eq!(
            result
                .expect_err("old receipt must not be reinterpreted")
                .code,
            "EXTERNAL_OUTCOME_UNCERTAIN"
        );
    }
}
