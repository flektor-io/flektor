use std::sync::Arc;
use std::time::Duration;

use flektor_host::external_execution::{ExternalConnector, InvocationIdentity};
use flektor_plugin_sdk::{
    ConnectorErrorKind, ConnectorHostContext, Invocation, InvocationJournalOutcome,
    InvocationReservation, OperatorError,
};
use flektor_ssh::{Operation, SshConfig};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use crate::provider_ssh::client::{SshClient, SshCredentials, SshSession, TransferState};
use crate::provider_ssh::profile::{SshProviderProfile, ValidatedSshTarget};

const JOURNAL_SCHEMA_VERSION: u32 = 1;
const CONNECTOR_ERROR: &str = "EXTERNAL_CONNECT_FAILED";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SshJournalReceipt {
    schema_version: u32,
    outcome: SshJournalOutcome,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", content = "receipt", rename_all = "snake_case")]
enum SshJournalOutcome {
    Succeeded(Value),
    Failed(OperatorError),
}

pub(crate) struct SshRunner;

impl SshRunner {
    pub(crate) async fn run(
        invocation: &Invocation,
        config: &SshConfig,
        profile: &SshProviderProfile,
        operation: Operation,
    ) -> Result<Value, OperatorError> {
        let target = profile.validate_target(&config.host, config.port, config.timeout_ms)?;
        let addresses =
            SshClient::authorize_egress(&config.host, config.port, &invocation.egress_policy_json)
                .await?;
        let host_context = invocation
            .services
            .host_context
            .as_ref()
            .and_then(|context| context.downcast_ref::<ConnectorHostContext>())
            .ok_or_else(Self::reservation_unavailable)?;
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
            ExternalConnector::Ssh,
        )
        .map_err(|error| error.operator_error())?;
        let identity_name = identity.remote_resource_name().to_string();
        let reservation_provider = host_context
            .reservation_provider()
            .ok_or_else(Self::reservation_unavailable)?;
        let reservation = reservation_provider
            .acquire("ssh", &identity_name, profile.max_concurrent())
            .await?;
        let fingerprint = match Self::fingerprint(config, operation) {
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
        let outcome = match journal_provider.claim(&fingerprint).await {
            Ok(outcome) => outcome,
            Err(_) => {
                reservation.release().await?;
                return Err(Self::journal_unavailable());
            }
        };
        let (claim, may_start_transfer) = match outcome {
            InvocationJournalOutcome::Claimed { claim } => (Some(claim), true),
            InvocationJournalOutcome::InProgress { claim } => {
                if operation == Operation::Run {
                    reservation.retain_on_uncertain().await?;
                    return Err(Self::outcome_uncertain());
                }
                (Some(claim), false)
            }
            InvocationJournalOutcome::Completed { receipt } => {
                let result = Self::restore_receipt(&receipt);
                Self::finalize_reservation(reservation, &result).await?;
                return result;
            }
            InvocationJournalOutcome::Conflict => {
                reservation.release().await?;
                return Err(Self::policy_denied());
            }
            // An outcome that this connector does not know cannot prove that nothing ran.
            _ => {
                reservation.retain_on_uncertain().await?;
                return Err(Self::outcome_uncertain());
            }
        };
        let claim = claim.ok_or_else(Self::journal_unavailable)?;
        let scoped_secrets = invocation.organization_scoped_secrets()?;
        let credentials = match SshCredentials::resolve(config, &scoped_secrets) {
            Ok(credentials) => credentials,
            Err(error) => {
                let release_result = journal_provider.release(claim).await;
                reservation.release().await?;
                release_result.map_err(|_| Self::journal_unavailable())?;
                return Err(error);
            }
        };
        let deadline = Self::deadline(invocation, config.timeout_ms);
        let mut session = match SshClient::connect(
            &addresses,
            &config.username,
            &credentials,
            &config.host,
            config.port,
            &config.host_key,
            &config.known_hosts,
            profile,
            deadline,
        )
        .await
        {
            Ok(session) => session,
            Err(error) if !may_start_transfer || error.code == "EXTERNAL_OUTCOME_UNCERTAIN" => {
                reservation.retain_on_uncertain().await?;
                return Err(Self::outcome_uncertain());
            }
            Err(error) => {
                let release_result = journal_provider.release(claim).await;
                reservation.release().await?;
                release_result.map_err(|_| Self::journal_unavailable())?;
                return Err(error);
            }
        };
        let mut state = TransferState::new();
        let mut command_started = false;
        let cancellation = Arc::clone(&invocation.services.cancellation);
        let execution = tokio::select! {
            result = Self::execute(
                invocation,
                config,
                profile,
                operation,
                &target,
                &identity_name,
                may_start_transfer,
                &credentials,
                &mut session,
                &mut state,
                &mut command_started,
                deadline,
            ) => Some(result),
            _ = cancellation.cancelled() => None,
        };
        let mut result = match execution {
            Some(result) => result,
            None if operation == Operation::Sftp => {
                let cleanup_deadline = Instant::now() + Duration::from_secs(5);
                if SshClient::cleanup_transfer(&mut session, &state, cleanup_deadline).await {
                    Err(Self::cancelled())
                } else {
                    Err(Self::outcome_uncertain())
                }
            }
            None if command_started => Err(Self::outcome_uncertain()),
            None => Err(Self::cancelled()),
        };
        if operation == Operation::Sftp
            && result
                .as_ref()
                .is_err_and(|error| error.code == "EXTERNAL_LIMIT_EXCEEDED")
        {
            let cleanup_deadline = Instant::now() + Duration::from_secs(5);
            if !SshClient::cleanup_transfer(&mut session, &state, cleanup_deadline).await {
                result = Err(Self::outcome_uncertain());
            }
        }
        session.close().await;
        if let Ok(output) = &mut result {
            credentials.redact_value(output);
        }
        drop(credentials);
        if !may_start_transfer && result.is_err() {
            result = Err(Self::outcome_uncertain());
        }
        let result = if operation == Operation::Run
            && command_started
            && result.as_ref().is_err_and(|error| {
                error.code == "EXTERNAL_TIMEOUT" || error.code == CONNECTOR_ERROR
            }) {
            Err(Self::outcome_uncertain())
        } else {
            result
        };
        if result
            .as_ref()
            .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
        {
            Self::finalize_reservation(reservation, &result).await?;
            return result;
        }
        let receipt = match serde_json::to_vec(&SshJournalReceipt::from_result(&result)) {
            Ok(receipt) => receipt,
            Err(_) => {
                let uncertain = Err(Self::journal_uncertain());
                Self::finalize_reservation(reservation, &uncertain).await?;
                return uncertain;
            }
        };
        if journal_provider.complete(claim, receipt).await.is_err() {
            let uncertain = Err(Self::journal_uncertain());
            Self::finalize_reservation(reservation, &uncertain).await?;
            return uncertain;
        }
        Self::finalize_reservation(reservation, &result).await?;
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Operator execution keeps the invocation, configuration, target policy, credentials, session, transfer state, and deadline explicit so each is validated before any remote call."
    )]
    async fn execute(
        invocation: &Invocation,
        config: &SshConfig,
        profile: &SshProviderProfile,
        operation: Operation,
        target: &ValidatedSshTarget,
        identity_name: &str,
        may_start_transfer: bool,
        credentials: &SshCredentials,
        session: &mut SshSession,
        transfer_state: &mut TransferState,
        command_started: &mut bool,
        deadline: Instant,
    ) -> Result<Value, OperatorError> {
        invocation.services.check_cancelled()?;
        match operation {
            Operation::Run => {
                let argv = config.argv.as_deref().ok_or_else(Self::policy_denied)?;
                let output = SshClient::run(
                    session,
                    argv,
                    profile.max_stdout_bytes(),
                    profile.max_stderr_bytes(),
                    command_started,
                    deadline,
                )
                .await?;
                let mut value = output.output;
                credentials.redact_value(&mut value);
                Ok(value)
            }
            Operation::Sftp => {
                let source = config.source.as_deref().ok_or_else(Self::policy_denied)?;
                let destination = config
                    .destination
                    .as_deref()
                    .ok_or_else(Self::policy_denied)?;
                let direction = config
                    .direction
                    .as_deref()
                    .ok_or_else(Self::policy_denied)?;
                let value = SshClient::sftp(
                    session,
                    source,
                    destination,
                    direction,
                    target,
                    profile,
                    identity_name,
                    may_start_transfer,
                    transfer_state,
                    deadline,
                )
                .await?;
                Ok(value)
            }
        }
    }

    fn fingerprint(config: &SshConfig, operation: Operation) -> Result<String, OperatorError> {
        let value = serde_json::to_vec(config).map_err(|_| Self::journal_unavailable())?;
        let mut digest = Sha256::new();
        digest.update(match operation {
            Operation::Run => b"run".as_slice(),
            Operation::Sftp => b"sftp".as_slice(),
        });
        digest.update(value);
        Ok(digest
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }

    fn deadline(invocation: &Invocation, timeout_ms: u64) -> Instant {
        let requested = Instant::now() + Duration::from_millis(timeout_ms);
        invocation.services.deadline.map_or(requested, |deadline| {
            requested.min(Instant::from_std(deadline))
        })
    }

    fn restore_receipt(bytes: &[u8]) -> Result<Value, OperatorError> {
        let receipt = serde_json::from_slice::<SshJournalReceipt>(bytes)
            .map_err(|_| Self::outcome_uncertain())?;
        if receipt.schema_version != JOURNAL_SCHEMA_VERSION {
            return Err(Self::outcome_uncertain());
        }
        match receipt.outcome {
            SshJournalOutcome::Succeeded(output) => Ok(output),
            SshJournalOutcome::Failed(error) => Err(error),
        }
    }

    async fn finalize_reservation(
        reservation: Box<dyn InvocationReservation>,
        result: &Result<Value, OperatorError>,
    ) -> Result<(), OperatorError> {
        if result
            .as_ref()
            .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
        {
            reservation.retain_on_uncertain().await
        } else {
            reservation.release().await
        }
    }

    fn reservation_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_RESERVATION_UNAVAILABLE",
            "SSH Host reservation service is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn journal_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_JOURNAL_UNAVAILABLE",
            "SSH Host execution journal is unavailable",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn journal_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "SSH execution receipt could not be persisted",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn outcome_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "SSH remote outcome could not be reconciled",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn cancelled() -> OperatorError {
        OperatorError::new("EXTERNAL_CANCELLED", "SSH operation was cancelled")
            .with_kind(ConnectorErrorKind::Cancelled)
    }

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "SSH request is denied by Host policy",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

impl SshJournalReceipt {
    fn from_result(result: &Result<Value, OperatorError>) -> Self {
        Self {
            schema_version: JOURNAL_SCHEMA_VERSION,
            outcome: match result {
                Ok(output) => SshJournalOutcome::Succeeded(output.clone()),
                Err(error) => SshJournalOutcome::Failed(error.clone()),
            },
        }
    }
}
