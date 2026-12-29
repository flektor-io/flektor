#![allow(unexpected_cfgs)]

use std::env::var as EnvVar;
#[cfg(target_os = "linux")]
use std::iter::once as IterOnce;
use std::path::Path as PathPath;
use std::process::ExitStatus as ProcessExitStatus;
use tokio::time::timeout as TimeTimeout;
extern crate self as provider_shell;

mod profile;
mod runner;

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use crate::provider_shell::profile::ShellProviderProfile;
use crate::provider_shell::runner::ShellRunner;
use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorErrorKind, ConnectorHostContext,
    ConnectorPackageManifest, Invocation, InvocationJournalOutcome, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, OrganizationScopedSecretResolver, SecretHandleResolver,
    StaticConnectorPackage,
};
use flektor_shell::{CAPABILITY, KIND, OWNER, ShellConfig, ShellOutput, descriptor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};

struct ShellHandler {
    profile: Option<Arc<ShellProviderProfile>>,
}

#[async_trait]
impl OperatorHandler for ShellHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let organization = self
            .profile
            .as_ref()
            .map(|_| {
                invocation
                    .organization_id()
                    .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))
                    .map(str::to_owned)
            })
            .transpose()?;
        let config: ShellConfig = serde_json::from_value(invocation.input).map_err(|_error| {
            OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
        })?;
        config.validate()?;
        if invocation.hermetic {
            return Err(OperatorError::new(
                "FLEKTOR.SHELL.POLICY_DENIED",
                "shell execution is denied for a hermetic activity",
            ));
        }
        if let Some(profile) = &self.profile {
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
                return Err(OperatorError::new(
                    "EXTERNAL_POLICY_DENIED",
                    "Shell invocation scope does not match the Host context",
                )
                .with_kind(ConnectorErrorKind::Policy));
            }
            let reservation_provider = host_context
                .reservation_provider()
                .ok_or_else(Self::reservation_unavailable)?;
            let reservation = reservation_provider
                .acquire("shell", "shell", profile.max_concurrent())
                .await?;
            let fingerprint = match profile.journal_fingerprint(&config) {
                Ok(fingerprint) => fingerprint,
                Err(error) => {
                    reservation.release().await?;
                    return Err(error);
                }
            };
            let Some(journal_provider) = host_context.journal_provider() else {
                reservation.release().await?;
                return Err(Self::journal_unavailable());
            };
            let journal = match journal_provider.claim(&fingerprint).await {
                Ok(journal) => journal,
                Err(_) => {
                    reservation.retain_on_uncertain().await?;
                    return Err(Self::journal_uncertain());
                }
            };
            let claim = match journal {
                InvocationJournalOutcome::Claimed { claim } => claim,
                InvocationJournalOutcome::InProgress { .. } => {
                    reservation.retain_on_uncertain().await?;
                    return Err(Self::journal_uncertain());
                }
                InvocationJournalOutcome::Completed { receipt } => {
                    let restored = match serde_json::from_slice::<ShellJournalReceipt>(&receipt) {
                        Ok(receipt) => receipt.into_result(),
                        Err(_) => Err(Self::journal_uncertain()),
                    };
                    return match restored {
                        Ok(output) => {
                            reservation.release().await?;
                            Self::operator_output(output)
                        }
                        Err(error) if error.code == "EXTERNAL_OUTCOME_UNCERTAIN" => {
                            reservation.retain_on_uncertain().await?;
                            Err(error)
                        }
                        Err(error) => {
                            reservation.release().await?;
                            Err(error)
                        }
                    };
                }
                InvocationJournalOutcome::Conflict => {
                    reservation.release().await?;
                    return Err(Self::journal_conflict());
                }
                // An outcome that this connector does not know cannot prove that nothing ran.
                _ => {
                    reservation.retain_on_uncertain().await?;
                    return Err(Self::journal_uncertain());
                }
            };
            let scoped_secrets = OrganizationScopedSecretResolver::new(
                organization
                    .as_deref()
                    .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?,
                invocation.services.secrets.as_ref(),
            );
            let result = ShellRunner::run(
                &config,
                profile,
                &scoped_secrets,
                &invocation.services.cancellation,
                invocation.services.deadline,
            )
            .await;
            if result
                .as_ref()
                .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
            {
                reservation.retain_on_uncertain().await?;
                return match result {
                    Ok(_) => Err(Self::journal_uncertain()),
                    Err(error) => Err(error),
                };
            }
            let receipt = ShellJournalReceipt::from_result(&result);
            let receipt = match serde_json::to_vec(&receipt) {
                Ok(receipt) => receipt,
                Err(_) => {
                    reservation.retain_on_uncertain().await?;
                    return Err(Self::journal_uncertain());
                }
            };
            if journal_provider.complete(claim, receipt).await.is_err() {
                reservation.retain_on_uncertain().await?;
                return Err(Self::journal_uncertain());
            }
            reservation.release().await?;
            let output = result?;
            return Self::operator_output(output);
        }
        let output = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(CAPABILITY)?,
                serde_json::to_value(config).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.SHELL.INVALID_INPUT",
                        "shell input is not serializable",
                    )
                })?,
            )
            .await?;
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

impl ShellHandler {
    fn operator_output(output: ShellOutput) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: serde_json::to_value(output).map_err(|_| {
                OperatorError::new("INTERNAL", "Shell output could not be serialized")
            })?,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }

    fn reservation_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_RESERVATION_UNAVAILABLE",
            "Host external execution reservation is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn journal_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_JOURNAL_UNAVAILABLE",
            "Host external execution journal is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn journal_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "Shell execution outcome could not be reconciled",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn journal_conflict() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Shell invocation identity was reused with different input",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

const SHELL_JOURNAL_RECEIPT_SCHEMA_VERSION: u32 = 1;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShellJournalReceipt {
    schema_version: u32,
    outcome: ShellJournalOutcome,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", content = "receipt", rename_all = "snake_case")]
enum ShellJournalOutcome {
    Succeeded(ShellOutput),
    Failed(OperatorError),
}

impl ShellJournalReceipt {
    fn from_result(result: &Result<ShellOutput, OperatorError>) -> Self {
        Self {
            schema_version: SHELL_JOURNAL_RECEIPT_SCHEMA_VERSION,
            outcome: match result {
                Ok(output) => ShellJournalOutcome::Succeeded(output.clone()),
                Err(error) => ShellJournalOutcome::Failed(error.clone()),
            },
        }
    }

    fn into_result(self) -> Result<ShellOutput, OperatorError> {
        if self.schema_version != SHELL_JOURNAL_RECEIPT_SCHEMA_VERSION {
            return Err(ShellHandler::journal_uncertain());
        }
        match self.outcome {
            ShellJournalOutcome::Succeeded(output) => Ok(output),
            ShellJournalOutcome::Failed(error) => Err(error),
        }
    }
}

pub async fn run_shell(
    config: &ShellConfig,
    secrets: &dyn SecretHandleResolver,
    hermetic: bool,
    tool_paths: Option<&Value>,
) -> Result<ShellOutput, OperatorError> {
    let mut command = hermetic_command(config, hermetic)?;
    command
        .envs(&config.environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    prepend_tool_paths(&mut command, tool_paths)?;
    let mut secret_values = Vec::new();
    for (name, reference) in &config.secret_environment {
        let handle = reference.strip_prefix("@secret.").ok_or_else(|| {
            OperatorError::invalid(format!("{KIND} secretEnvironment reference is invalid"))
        })?;
        let value = secrets.resolve(handle)?;
        let text = String::from_utf8(value.clone()).map_err(|_| {
            OperatorError::new("FLEKTOR.SHELL.SECRET_INVALID", "secret is not UTF-8")
        })?;
        secret_values.push(value);
        command.env(name, text);
    }
    if let Some(working_directory) = &config.working_directory {
        command.current_dir(working_directory);
    }
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command.spawn().map_err(|_| {
        OperatorError::new(
            "FLEKTOR.SHELL.SPAWN_FAILED",
            "shell command could not be started",
        )
    })?;
    let stdout = child.stdout.take().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.SHELL.CAPTURE_FAILED",
            "shell stdout is unavailable",
        )
    })?;
    let stderr = child.stderr.take().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.SHELL.CAPTURE_FAILED",
            "shell stderr is unavailable",
        )
    })?;
    let collected = TimeTimeout(
        Duration::from_millis(config.timeout_ms),
        collect_output(
            &mut child,
            stdout,
            stderr,
            config.max_output_bytes,
            &secret_values,
        ),
    )
    .await;
    let (status, stdout, stderr) = match collected {
        Ok(result) => result?,
        Err(_) => {
            terminate_process_tree(&mut child).await;
            return Err(OperatorError::new(
                "FLEKTOR.SHELL.TIMEOUT",
                "shell command exceeded its deadline",
            ));
        }
    };
    let (stdout, stdout_truncated) =
        redact_captured_output(stdout, config.max_output_bytes, &secret_values);
    let (stderr, stderr_truncated) =
        redact_captured_output(stderr, config.max_output_bytes, &secret_values);
    Ok(ShellOutput {
        exit_code: status.code(),
        success: status.success(),
        stdout_truncated,
        stderr_truncated,
        stdout: output_text(&stdout, config.max_output_bytes),
        stderr: output_text(&stderr, config.max_output_bytes),
    })
}

fn prepend_tool_paths(
    command: &mut Command,
    tool_paths: Option<&Value>,
) -> Result<(), OperatorError> {
    let Some(paths) = tool_paths.and_then(Value::as_object) else {
        return Ok(());
    };
    let mut directories = Vec::new();
    for path in paths.values().filter_map(Value::as_str) {
        let path = PathPath::new(path);
        let Some(parent) = path.parent() else {
            continue;
        };
        directories.push(parent.to_string_lossy().into_owned());
    }
    if directories.is_empty() {
        return Ok(());
    }
    directories.push(EnvVar("PATH").unwrap_or_default());
    command.env(
        "PATH",
        directories.join(if cfg!(windows) { ";" } else { ":" }),
    );
    Ok(())
}

fn hermetic_command(config: &ShellConfig, hermetic: bool) -> Result<Command, OperatorError> {
    if !hermetic {
        let mut command = Command::new(&config.command);
        command.args(&config.args);
        return Ok(command);
    }
    let args = hermetic_command_args(config)?;
    let mut command = Command::new(&args[0]);
    command.args(&args[1..]);
    Ok(command)
}

fn hermetic_command_args(config: &ShellConfig) -> Result<Vec<String>, OperatorError> {
    #[cfg(target_os = "linux")]
    {
        Ok(["unshare", "--user", "--map-root-user", "--net", "--"]
            .into_iter()
            .map(String::from)
            .chain(IterOnce(config.command.clone()))
            .chain(config.args.iter().cloned())
            .collect())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = config;
        Err(OperatorError::new(
            "FLEKTOR.EGRESS.DENIED",
            "hermetic network enforcement is unavailable on this platform",
        ))
    }
}

fn redact_bytes(mut output: Vec<u8>, secrets: &[Vec<u8>]) -> Vec<u8> {
    const REDACTED_PLACEHOLDER: &[u8] = b"*****";
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        let mut offset = 0;
        while let Some(relative) = output[offset..]
            .windows(secret.len())
            .position(|window| window == secret.as_slice())
        {
            let start = offset + relative;
            output.splice(
                start..start + secret.len(),
                REDACTED_PLACEHOLDER.iter().copied(),
            );
            offset = start + REDACTED_PLACEHOLDER.len();
            if offset >= output.len() {
                break;
            }
        }
        if secret.len() > 1 {
            let maximum_prefix = output.len().min(secret.len() - 1);
            if let Some(prefix_length) = (1..=maximum_prefix)
                .rev()
                .find(|length| output.ends_with(&secret[..*length]))
            {
                let start = output.len() - prefix_length;
                output.splice(start.., REDACTED_PLACEHOLDER.iter().copied());
            }
        }
    }
    output
}

struct CapturedOutput {
    bytes: Vec<u8>,
    truncated: bool,
}

async fn collect_output(
    child: &mut Child,
    stdout: impl AsyncRead + Unpin,
    stderr: impl AsyncRead + Unpin,
    maximum: usize,
    secrets: &[Vec<u8>],
) -> Result<(ProcessExitStatus, CapturedOutput, CapturedOutput), OperatorError> {
    let status = child.wait();
    let stdout = read_limited(stdout, maximum, secrets);
    let stderr = read_limited(stderr, maximum, secrets);
    let (status, stdout, stderr) = tokio::join!(status, stdout, stderr);
    let status = status.map_err(|_| {
        OperatorError::new("FLEKTOR.SHELL.WAIT_FAILED", "shell process wait failed")
    })?;
    Ok((status, stdout?, stderr?))
}

async fn read_limited(
    reader: impl AsyncRead + Unpin,
    maximum: usize,
    secrets: &[Vec<u8>],
) -> Result<CapturedOutput, OperatorError> {
    // Keep enough lookahead to redact a secret that starts just before the visible output cap.
    // The retained output stays bounded even if a resolver returns an unusually large secret.
    let lookahead = secrets
        .iter()
        .map(Vec::len)
        .max()
        .unwrap_or_default()
        .saturating_sub(1)
        .min(maximum);
    let retain_limit = maximum.saturating_add(lookahead);
    let mut bytes = Vec::new();
    let mut total = 0usize;
    let mut chunk = [0_u8; 8192];
    let mut reader = reader;
    loop {
        let read = reader.read(&mut chunk).await.map_err(|_| {
            OperatorError::new(
                "FLEKTOR.SHELL.CAPTURE_FAILED",
                "shell output could not be captured",
            )
        })?;
        if read == 0 {
            break;
        }
        total = total.saturating_add(read);
        let retained = retain_limit.saturating_sub(bytes.len()).min(read);
        bytes.extend_from_slice(&chunk[..retained]);
    }
    Ok(CapturedOutput {
        bytes,
        truncated: total > maximum,
    })
}

fn redact_captured_output(
    captured: CapturedOutput,
    maximum: usize,
    secrets: &[Vec<u8>],
) -> (Vec<u8>, bool) {
    let redacted = redact_bytes(captured.bytes, secrets);
    let truncated = captured.truncated || redacted.len() > maximum;
    (redacted, truncated)
}

fn output_text(bytes: &[u8], maximum: usize) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(maximum)]).into_owned()
}

async fn terminate_process_tree(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let group = format!("-{pid}");
        let _ = Command::new("kill")
            .args(["-KILL", group.as_str()])
            .status()
            .await;
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

fn validate_config(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<ShellConfig>(Value::Object(input.clone()))
        .map_err(|_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

pub struct ShellProvider;

impl ShellProvider {
    pub fn registration() -> OperatorRegistration {
        Self::registration_with_profile(None)
    }

    pub fn package() -> StaticConnectorPackage {
        Self::package_with_profile(None)
    }

    pub fn configured_package(
        profile: Value,
        development_mode: bool,
    ) -> Result<StaticConnectorPackage, OperatorError> {
        let profile = ShellProviderProfile::parse(profile, development_mode)?;
        Ok(Self::package_with_profile(Some(Arc::new(profile))))
    }

    fn registration_with_profile(
        profile: Option<Arc<ShellProviderProfile>>,
    ) -> OperatorRegistration {
        let mut descriptor = descriptor();
        if profile.is_some() {
            descriptor
                .capabilities
                .retain(|capability| capability != CAPABILITY);
            descriptor.capability_requirements.clear();
            descriptor
                .required_ports
                .push("external_execution_reservation".into());
            descriptor
                .required_ports
                .push("external_execution_journal".into());
            descriptor.description =
                "Runs an allowlisted Host command with bounded process isolation.".into();
            descriptor.error_codes.extend([
                "EXTERNAL_CANCELLED".into(),
                "EXTERNAL_AUTH_FAILED".into(),
                "EXTERNAL_CAPABILITY_UNAVAILABLE".into(),
                "EXTERNAL_LIMIT_EXCEEDED".into(),
                "EXTERNAL_JOURNAL_UNAVAILABLE".into(),
                "EXTERNAL_OUTCOME_UNCERTAIN".into(),
                "EXTERNAL_POLICY_DENIED".into(),
                "EXTERNAL_REMOTE_FAILED".into(),
                "EXTERNAL_RESERVATION_UNAVAILABLE".into(),
                "EXTERNAL_SPAWN_FAILED".into(),
                "EXTERNAL_TIMEOUT".into(),
            ]);
        }
        OperatorRegistration::new(descriptor, Arc::new(ShellHandler { profile }))
            .with_validator(Arc::new(validate_config))
    }

    fn package_with_profile(profile: Option<Arc<ShellProviderProfile>>) -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.shell", env!("CARGO_PKG_VERSION"));
        manifest
            .capabilities
            .extend(["process".into(), "bounded".into()]);
        manifest.permissions.insert("process.execute".into());
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            vec![Self::registration_with_profile(profile)],
            Arc::new(validate_config),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{CAPABILITY, output_text};
    #[cfg(unix)]
    use crate::provider_shell::ShellConfig;
    use crate::provider_shell::ShellProvider;
    #[cfg(unix)]
    use crate::provider_shell::run_shell;
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CapabilityInvoker, ConnectorError, ConnectorPackage, Invocation, OperatorError,
    };
    #[cfg(unix)]
    use flektor_plugin_sdk::{
        ConnectorHostContext, InvocationExecutionJournalProvider, InvocationJournalClaim,
        InvocationJournalOutcome, InvocationReservation, InvocationReservationProvider,
        SecretHandleResolver, StaticConnectorPackage,
    };
    use serde_json::json;
    #[cfg(unix)]
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex;

    #[cfg(unix)]
    #[derive(Default)]
    struct ReservationCounts {
        acquired: AtomicUsize,
        released: AtomicUsize,
        retained: AtomicUsize,
    }

    #[cfg(unix)]
    struct TestReservationProvider(Arc<ReservationCounts>);

    #[cfg(unix)]
    struct TestReservation(Arc<ReservationCounts>);

    #[cfg(unix)]
    type JournalEntries = BTreeMap<String, (i64, Option<Vec<u8>>)>;

    #[cfg(unix)]
    #[derive(Default)]
    struct JournalCounts {
        next_id: AtomicUsize,
        entries: Mutex<JournalEntries>,
    }

    #[cfg(unix)]
    struct TestJournalProvider(Arc<JournalCounts>);

    #[cfg(unix)]
    struct InProgressJournalProvider;

    #[cfg(unix)]
    struct CompletedJournalProvider(Vec<u8>);

    #[cfg(unix)]
    #[async_trait]
    impl InvocationReservationProvider for TestReservationProvider {
        async fn acquire(
            &self,
            connector: &str,
            resource_scope: &str,
            max_concurrent: u32,
        ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
            assert_eq!(connector, "shell");
            assert_eq!(resource_scope, "shell");
            assert_eq!(max_concurrent, 1);
            self.0.acquired.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(TestReservation(Arc::clone(&self.0))))
        }
    }

    #[cfg(unix)]
    #[async_trait]
    impl InvocationReservation for TestReservation {
        async fn release(self: Box<Self>) -> Result<(), OperatorError> {
            self.0.released.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
            self.0.retained.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[cfg(unix)]
    #[async_trait]
    impl InvocationExecutionJournalProvider for TestJournalProvider {
        async fn claim(
            &self,
            fingerprint: &str,
        ) -> Result<InvocationJournalOutcome, OperatorError> {
            let mut entries = self.0.entries.lock().await;
            if let Some((_, Some(receipt))) = entries.get(fingerprint) {
                return Ok(InvocationJournalOutcome::Completed {
                    receipt: receipt.clone(),
                });
            }
            if let Some((claim_id, None)) = entries.get(fingerprint) {
                return Ok(InvocationJournalOutcome::InProgress {
                    claim: InvocationJournalClaim {
                        claim_id: *claim_id,
                        fingerprint: fingerprint.into(),
                    },
                });
            }
            let claim_id = i64::try_from(self.0.next_id.fetch_add(1, Ordering::Relaxed) + 1)
                .map_err(|_| OperatorError::new("INTERNAL", "journal test id overflow"))?;
            entries.insert(fingerprint.into(), (claim_id, None));
            Ok(InvocationJournalOutcome::Claimed {
                claim: InvocationJournalClaim {
                    claim_id,
                    fingerprint: fingerprint.into(),
                },
            })
        }

        async fn complete(
            &self,
            claim: InvocationJournalClaim,
            receipt: Vec<u8>,
        ) -> Result<(), OperatorError> {
            let mut entries = self.0.entries.lock().await;
            let Some((claim_id, stored_receipt)) = entries.get_mut(&claim.fingerprint) else {
                return Err(OperatorError::new("INTERNAL", "journal claim is missing"));
            };
            if *claim_id != claim.claim_id || stored_receipt.is_some() {
                return Err(OperatorError::new("INTERNAL", "journal claim is stale"));
            }
            *stored_receipt = Some(receipt);
            Ok(())
        }

        async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
            let mut entries = self.0.entries.lock().await;
            if entries
                .get(&claim.fingerprint)
                .is_some_and(|(claim_id, receipt)| *claim_id == claim.claim_id && receipt.is_none())
            {
                entries.remove(&claim.fingerprint);
                Ok(())
            } else {
                Err(OperatorError::new("INTERNAL", "journal claim is stale"))
            }
        }
    }

    #[cfg(unix)]
    #[async_trait]
    impl InvocationExecutionJournalProvider for InProgressJournalProvider {
        async fn claim(
            &self,
            fingerprint: &str,
        ) -> Result<InvocationJournalOutcome, OperatorError> {
            Ok(InvocationJournalOutcome::InProgress {
                claim: InvocationJournalClaim {
                    claim_id: 1,
                    fingerprint: fingerprint.into(),
                },
            })
        }

        async fn complete(
            &self,
            _claim: InvocationJournalClaim,
            _receipt: Vec<u8>,
        ) -> Result<(), OperatorError> {
            Err(OperatorError::new("INTERNAL", "no test claim exists"))
        }

        async fn release(&self, _claim: InvocationJournalClaim) -> Result<(), OperatorError> {
            Err(OperatorError::new("INTERNAL", "no test claim exists"))
        }
    }

    #[cfg(unix)]
    #[async_trait]
    impl InvocationExecutionJournalProvider for CompletedJournalProvider {
        async fn claim(
            &self,
            _fingerprint: &str,
        ) -> Result<InvocationJournalOutcome, OperatorError> {
            Ok(InvocationJournalOutcome::Completed {
                receipt: self.0.clone(),
            })
        }

        async fn complete(
            &self,
            _claim: InvocationJournalClaim,
            _receipt: Vec<u8>,
        ) -> Result<(), OperatorError> {
            Err(OperatorError::new("INTERNAL", "no test claim exists"))
        }

        async fn release(&self, _claim: InvocationJournalClaim) -> Result<(), OperatorError> {
            Err(OperatorError::new("INTERNAL", "no test claim exists"))
        }
    }

    #[cfg(unix)]
    struct Secrets;

    #[cfg(unix)]
    impl SecretHandleResolver for Secrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(handle.as_bytes().to_vec())
        }

        fn resolve_for_organization(
            &self,
            organization: &str,
            handle: &str,
        ) -> Result<Vec<u8>, OperatorError> {
            if organization == "org" {
                self.resolve(handle)
            } else {
                Err(OperatorError::capability_unauthorized("secret handle"))
            }
        }
    }

    #[cfg(unix)]
    struct InvalidUtf8Secrets;

    #[cfg(unix)]
    impl SecretHandleResolver for InvalidUtf8Secrets {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(vec![0xff])
        }

        fn resolve_for_organization(
            &self,
            organization: &str,
            handle: &str,
        ) -> Result<Vec<u8>, OperatorError> {
            if organization == "org" {
                self.resolve(handle)
            } else {
                Err(OperatorError::capability_unauthorized("secret handle"))
            }
        }
    }

    #[cfg(unix)]
    struct CountingSecrets(Arc<AtomicUsize>);

    #[cfg(unix)]
    impl SecretHandleResolver for CountingSecrets {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(b"journal-secret".to_vec())
        }

        fn resolve_for_organization(
            &self,
            organization: &str,
            handle: &str,
        ) -> Result<Vec<u8>, OperatorError> {
            if organization == "org" {
                self.resolve(handle)
            } else {
                Err(OperatorError::capability_unauthorized("secret handle"))
            }
        }
    }

    #[cfg(unix)]
    fn host_context(
        reservations: Arc<ReservationCounts>,
        journal: Arc<dyn InvocationExecutionJournalProvider>,
    ) -> Arc<ConnectorHostContext> {
        Arc::new(
            ConnectorHostContext::new(
                "org/project/dev",
                Some(Arc::new(TestReservationProvider(reservations))),
            )
            .with_journal_provider(Some(journal)),
        )
    }

    #[derive(Default)]
    struct ForwardCapability {
        calls: AtomicUsize,
        input: Mutex<Option<serde_json::Value>>,
    }

    #[async_trait]
    impl CapabilityInvoker for ForwardCapability {
        async fn invoke(
            &self,
            capability: &str,
            input: serde_json::Value,
        ) -> Result<serde_json::Value, OperatorError> {
            assert_eq!(capability, CAPABILITY);
            self.calls.fetch_add(1, Ordering::Relaxed);
            *self.input.lock().await = Some(input);
            Ok(json!({"forwarded": true}))
        }
    }

    #[cfg(unix)]
    fn config() -> ShellConfig {
        ShellConfig {
            command: "printf".into(),
            args: vec!["%s".into(), "secret-value".into()],
            working_directory: None,
            environment: BTreeMap::new(),
            secret_environment: BTreeMap::new(),
            timeout_ms: 1000,
            max_output_bytes: 4,
        }
    }

    #[cfg(unix)]
    fn configured_package() -> StaticConnectorPackage {
        ShellProvider::configured_package(
            json!({
                "allowedExecutables": [{"path": "/bin/sh"}],
                "hermeticNetwork": false
            }),
            true,
        )
        .expect("configured Shell provider")
    }

    fn invocation_input(command: &str, args: &[&str]) -> serde_json::Value {
        json!({
            "command": command,
            "args": args,
            "timeoutMs": 1000,
            "maxOutputBytes": 128
        })
    }

    #[cfg(unix)]
    fn configured_invocation(input: serde_json::Value) -> Invocation {
        let mut invocation = Invocation {
            input,
            ..Invocation::default()
        };
        invocation.metadata = BTreeMap::from([
            ("organizationId".into(), json!("org")),
            ("flektor.scopeKey".into(), json!("org/project/dev")),
        ]);
        invocation
    }

    fn validate_registration_config(input: &serde_json::Value) -> Result<(), ConnectorError> {
        let package = ShellProvider::package();
        let config = input.as_object().expect("object config");
        package.operators()[0].validate_config(config)
    }

    #[test]
    fn package_preserves_shell_operator() {
        // Arrange
        let package = ShellProvider::package();

        // Act
        let result = package.validate();

        // Assert
        assert!(result.is_ok());
        assert_eq!(package.operators()[0].descriptor.kind, "FLEKTOR.SHELL:RUN");
    }

    #[tokio::test]
    async fn default_handler_forwards_validated_config_to_the_capability() {
        // Arrange
        let package = ShellProvider::package();
        let registration = &package.operators()[0];
        let capability = Arc::new(ForwardCapability::default());
        let mut invocation = Invocation {
            input: invocation_input("/bin/sh", &["-c", "printf forwarded"]),
            ..Invocation::default()
        };
        invocation.services.capabilities = Arc::clone(&capability) as Arc<dyn CapabilityInvoker>;

        // Act
        let output = registration
            .in_process
            .as_ref()
            .expect("Shell handler")
            .invoke(invocation)
            .await
            .expect("capability invocation");

        // Assert
        assert_eq!(output.output, json!({"forwarded": true}));
        assert_eq!(capability.calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            capability
                .input
                .lock()
                .await
                .as_ref()
                .expect("forwarded input")["command"],
            "/bin/sh"
        );
    }

    #[test]
    #[cfg(unix)]
    fn configured_package_replaces_the_external_capability_with_reservation() {
        // Arrange
        let package = ShellProvider::configured_package(
            json!({
                "allowedExecutables": [{"path": "/bin/sh"}],
                "hermeticNetwork": false
            }),
            true,
        )
        .expect("configured Shell provider");

        // Act
        let registration = &package.operators()[0];

        // Assert
        assert!(registration.descriptor.capability_requirements.is_empty());
        assert!(
            registration
                .descriptor
                .required_ports
                .contains(&"external_execution_reservation".into())
        );
        assert!(
            registration
                .descriptor
                .required_ports
                .contains(&"external_execution_journal".into())
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn configured_handler_reserves_before_run_and_releases_known_outcome() {
        // Arrange
        let package = ShellProvider::configured_package(
            json!({
                "allowedExecutables": [{"path": "/bin/sh"}],
                "hermeticNetwork": false
            }),
            true,
        )
        .expect("configured Shell provider");
        let registration = &package.operators()[0];
        let counts = Arc::new(ReservationCounts::default());
        let journal = Arc::new(JournalCounts::default());
        let mut invocation = configured_invocation(json!({
            "command": "/bin/sh",
            "args": ["-c", "printf shell-ok"],
            "timeoutMs": 1000,
            "maxOutputBytes": 32
        }));
        invocation.services.secrets = Arc::new(Secrets);
        invocation.services.host_context = Some(host_context(
            Arc::clone(&counts),
            Arc::new(TestJournalProvider(Arc::clone(&journal))),
        ));

        // Act
        let output = registration
            .in_process
            .as_ref()
            .expect("configured Shell handler")
            .invoke(invocation)
            .await
            .expect("configured Shell command");

        // Assert
        assert_eq!(output.output["stdout"], "shell-ok");
        assert_eq!(counts.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(counts.released.load(Ordering::Relaxed), 1);
        assert_eq!(counts.retained.load(Ordering::Relaxed), 0);
        assert_eq!(journal.entries.lock().await.len(), 1);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn configured_handler_retains_reservation_after_uncertain_outcome() {
        // Arrange
        let package = configured_package();
        let handler = package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Shell handler");
        let counts = Arc::new(ReservationCounts::default());
        let mut invocation = configured_invocation(invocation_input("/bin/sh", &["-c", "exit 0"]));
        invocation.services.host_context = Some(host_context(
            Arc::clone(&counts),
            Arc::new(InProgressJournalProvider),
        ));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("an unresolved identity must not relaunch Shell");

        // Assert
        assert_eq!(error.code, "EXTERNAL_OUTCOME_UNCERTAIN");
        assert_eq!(counts.released.load(Ordering::Relaxed), 0);
        assert_eq!(counts.retained.load(Ordering::Relaxed), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn configured_handler_adopts_a_completed_receipt_without_rerunning_shell() {
        // Arrange
        let package = configured_package();
        let handler = &package.operators()[0].in_process.as_ref().expect("handler");
        let reservations = Arc::new(ReservationCounts::default());
        let journal = Arc::new(JournalCounts::default());
        let secrets_resolved = Arc::new(AtomicUsize::new(0));
        let context = host_context(
            Arc::clone(&reservations),
            Arc::new(TestJournalProvider(Arc::clone(&journal))),
        );
        let mut first = configured_invocation(json!({
            "command": "/bin/sh",
            "args": ["-c", "printf '%s' \"$TOKEN\""],
            "secretEnvironment": {"TOKEN": "@secret.TOKEN"},
            "timeoutMs": 1000,
            "maxOutputBytes": 32
        }));
        first.services.secrets = Arc::new(CountingSecrets(Arc::clone(&secrets_resolved)));
        first.services.host_context = Some(context.clone());
        let mut retry = first.clone();
        retry.services.secrets = Arc::new(CountingSecrets(Arc::clone(&secrets_resolved)));
        retry.services.host_context = Some(context);

        // Act
        let first_output = handler
            .invoke(first)
            .await
            .expect("first configured Shell execution");
        let recovered_output = handler
            .invoke(retry)
            .await
            .expect("completed Shell receipt is adopted");

        // Assert
        assert_eq!(first_output.output, recovered_output.output);
        assert_eq!(secrets_resolved.load(Ordering::Relaxed), 1);
        assert_eq!(reservations.acquired.load(Ordering::Relaxed), 2);
        assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
        assert_eq!(journal.entries.lock().await.len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn configured_handler_rejects_an_older_receipt_schema_without_rerunning_shell() {
        // Arrange
        let package = configured_package();
        let handler = &package.operators()[0].in_process.as_ref().expect("handler");
        let reservations = Arc::new(ReservationCounts::default());
        let secrets_resolved = Arc::new(AtomicUsize::new(0));
        let old_receipt = serde_json::to_vec(&json!({
            "schemaVersion": 0,
            "outcome": {
                "status": "succeeded",
                "receipt": {
                    "exitCode": 0,
                    "success": true,
                    "stdout": "old-result",
                    "stderr": "",
                    "stdoutTruncated": false,
                    "stderrTruncated": false
                }
            }
        }))
        .expect("older receipt fixture");
        let mut invocation = configured_invocation(json!({
            "command": "/bin/sh",
            "args": ["-c", "printf '%s' \"$TOKEN\""],
            "secretEnvironment": {"TOKEN": "@secret.TOKEN"},
            "timeoutMs": 1000,
            "maxOutputBytes": 32
        }));
        invocation.services.secrets = Arc::new(CountingSecrets(Arc::clone(&secrets_resolved)));
        invocation.services.host_context = Some(host_context(
            Arc::clone(&reservations),
            Arc::new(CompletedJournalProvider(old_receipt)),
        ));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("an incompatible receipt must remain unresolved");

        // Assert
        assert_eq!(error.code, "EXTERNAL_OUTCOME_UNCERTAIN");
        assert_eq!(secrets_resolved.load(Ordering::Relaxed), 0);
        assert_eq!(reservations.released.load(Ordering::Relaxed), 0);
        assert_eq!(reservations.retained.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn configured_handler_requires_host_reservation_context() {
        // Arrange
        let package = configured_package();
        let handler = package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Shell handler");
        let invocation = configured_invocation(invocation_input("/bin/sh", &["-c", "exit 0"]));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("missing context");

        // Assert
        assert_eq!(error.code, "EXTERNAL_RESERVATION_UNAVAILABLE");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn configured_handler_rejects_a_scope_mismatch_before_reserving() {
        // Arrange
        let package = configured_package();
        let handler = package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Shell handler");
        let counts = Arc::new(ReservationCounts::default());
        let mut invocation = configured_invocation(invocation_input("/bin/sh", &["-c", "exit 0"]));
        invocation.metadata.insert(
            "flektor.scopeKey".into(),
            serde_json::Value::String("org/project/other".into()),
        );
        invocation.services.host_context = Some(Arc::new(ConnectorHostContext::new(
            "org/project/dev",
            Some(Arc::new(TestReservationProvider(Arc::clone(&counts)))),
        )));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("scope mismatch");

        // Assert
        assert_eq!(error.code, "EXTERNAL_POLICY_DENIED");
        assert_eq!(counts.acquired.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn configured_handler_releases_reservation_when_allowlist_rejects_command() {
        // Arrange
        let package = configured_package();
        let handler = package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Shell handler");
        let counts = Arc::new(ReservationCounts::default());
        let mut invocation = configured_invocation(invocation_input("sh", &["-c", "exit 0"]));
        invocation.services.host_context = Some(Arc::new(ConnectorHostContext::new(
            "org/project/dev",
            Some(Arc::new(TestReservationProvider(Arc::clone(&counts)))),
        )));

        // Act
        let error = handler
            .invoke(invocation)
            .await
            .expect_err("relative command rejected");

        // Assert
        assert_eq!(error.code, "EXTERNAL_POLICY_DENIED");
        assert_eq!(counts.acquired.load(Ordering::Relaxed), 1);
        assert_eq!(counts.released.load(Ordering::Relaxed), 1);
        assert_eq!(counts.retained.load(Ordering::Relaxed), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn execution_is_bounded_and_returns_success() {
        // Arrange
        let shell_config = config();

        // Act
        let result = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect("shell output");

        // Assert
        assert!(result.success);
        assert_eq!(result.stdout, "secr");
        assert!(result.stdout_truncated);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_does_not_report_truncation_for_exactly_capped_output() {
        let mut shell_config = config();
        shell_config.command = "/bin/sh".into();
        shell_config.args = vec!["-c".into(), "printf abc; printf xyz >&2".into()];
        shell_config.max_output_bytes = 3;

        let output = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect("exactly capped output completes");

        assert_eq!(output.stdout, "abc");
        assert_eq!(output.stderr, "xyz");
        assert!(!output.stdout_truncated);
        assert!(!output.stderr_truncated);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_drains_large_stdout_and_stderr_without_blocking_the_child() {
        let completion_dir = tempfile::tempdir().expect("completion marker directory");
        let completion_marker = completion_dir.path().join("completed");
        let mut shell_config = config();
        shell_config.command = "/bin/sh".into();
        shell_config.args = vec![
            "-c".into(),
            "set -e; i=0; while [ \"$i\" -lt 20000 ]; do printf 1234567890; printf abcdefghij >&2; i=$((i + 1)); done; printf done; : > \"$FLEKTOR_TEST_COMPLETION_MARKER\"".into(),
        ];
        shell_config.timeout_ms = 10_000;
        shell_config.max_output_bytes = 3;
        shell_config.environment.insert(
            "FLEKTOR_TEST_COMPLETION_MARKER".into(),
            completion_marker.to_string_lossy().into_owned(),
        );

        let output = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect("large output is drained and command exits");

        assert!(output.success);
        assert_eq!(output.stdout, "123");
        assert_eq!(output.stderr, "abc");
        assert!(output.stdout_truncated);
        assert!(output.stderr_truncated);
        assert!(
            completion_marker.is_file(),
            "child completed after the output cap"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_redacts_a_secret_that_crosses_the_visible_output_limit() {
        let mut shell_config = config();
        shell_config.command = "/bin/sh".into();
        shell_config.args = vec!["-c".into(), "printf '1234567%sTAIL' \"$TOKEN\"".into()];
        shell_config.max_output_bytes = 8;
        shell_config
            .secret_environment
            .insert("TOKEN".into(), "@secret.sensitive-shell-value".into());

        let output = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect("command completes");

        assert_eq!(output.stdout, "1234567*");
        assert!(output.stdout_truncated);
        assert!(!output.stdout.contains("sensitive"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_resolves_and_redacts_secret_environment() {
        // Arrange
        let mut shell_config = config();
        shell_config.command = "/bin/sh".into();
        shell_config.args = vec!["-c".into(), "printf '%s' \"$SECRET_VALUE\"".into()];
        shell_config
            .secret_environment
            .insert("SECRET_VALUE".into(), "@secret.sensitive-value".into());
        shell_config.max_output_bytes = 64;

        // Act
        let output = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect("legacy Shell execution");

        // Assert
        assert!(output.success);
        assert_eq!(output.stdout, "*****");
        assert!(!output.stdout.contains("sensitive-value"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_rejects_invalid_secret_references_before_spawn() {
        // Arrange
        let mut shell_config = config();
        shell_config
            .secret_environment
            .insert("SECRET_VALUE".into(), "plain-value".into());

        // Act
        let error = run_shell(&shell_config, &Secrets, false, None)
            .await
            .expect_err("invalid secret reference");

        // Assert
        assert_eq!(error.code, "FLEKTOR.OPERATOR.INVALID_INVOCATION");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_rejects_non_utf8_secret_environment_values() {
        // Arrange
        let mut shell_config = config();
        shell_config
            .secret_environment
            .insert("SECRET_VALUE".into(), "@secret.invalid-utf8".into());

        // Act
        let error = run_shell(&shell_config, &InvalidUtf8Secrets, false, None)
            .await
            .expect_err("non UTF-8 secret");

        // Assert
        assert_eq!(error.code, "FLEKTOR.SHELL.SECRET_INVALID");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_uses_tool_path_directories_for_command_lookup() {
        // Arrange
        let mut shell_config = config();
        shell_config.command = "echo".into();
        shell_config.args = vec!["tool-path-ok".into()];
        shell_config.max_output_bytes = 64;
        let tool_paths = json!({"echo": "/bin/echo"});

        // Act
        let output = run_shell(&shell_config, &Secrets, false, Some(&tool_paths))
            .await
            .expect("tool path command");

        // Assert
        assert!(output.success);
        assert_eq!(output.stdout, "tool-path-ok\n");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn legacy_runner_reports_spawn_and_exit_status_separately() {
        // Arrange
        let mut missing_command = config();
        missing_command.command = "/no/such/flektor-shell-command".into();

        // Act
        let spawn_error = run_shell(&missing_command, &Secrets, false, None)
            .await
            .expect_err("missing command");
        let mut nonzero_command = config();
        nonzero_command.command = "/bin/sh".into();
        nonzero_command.args = vec!["-c".into(), "exit 7".into()];
        let output = run_shell(&nonzero_command, &Secrets, false, None)
            .await
            .expect("non-zero process exit is an output");

        // Assert
        assert_eq!(spawn_error.code, "FLEKTOR.SHELL.SPAWN_FAILED");
        assert!(!output.success);
        assert_eq!(output.exit_code, Some(7));
    }

    #[test]
    fn registration_config_validator_rejects_invalid_shell_configuration() {
        // Arrange
        let invalid = json!({
            "command": "",
            "args": [],
            "timeoutMs": 1000,
            "maxOutputBytes": 32
        });

        // Act
        let result = validate_registration_config(&invalid);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn output_text_truncates_and_replaces_invalid_utf8() {
        // Arrange
        let bytes = [b'a', 0xff, b'b'];

        // Act
        let output = output_text(&bytes, 2);

        // Assert
        assert_eq!(output, "a�");
    }
}
