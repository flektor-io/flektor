use super::super::EmbeddedControlHost;
use crate::contracts::ports::{
    DurableScheduleDispatchPort, ScheduleDispatchLease, ScheduleOccurrenceDisposition,
    ScheduleOccurrenceSkipReason, ScheduleTarget,
};
use crate::contracts::telemetry::Metrics;
use crate::core_runtime::schedule_api::{OverlapDecision, ScheduleSpec};
use crate::domain::context::{ExecutionContext, ExecutionRef};
use crate::domain::error::{CoreError, ErrorCode};
use crate::domain::runtime::{Idempotency, IdempotencyKey};
use crate::domain::utils::Version;
use crate::domain::workflow::{VersionSelector, WorkflowRegistryError};
use crate::engine_core::internal::{
    ControlScope, ExecutionControlRequest, RemoteControlAction, StartOptions,
};
use crate::protocol_impl::control::{ControlError, ControlErrorCode};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tokio::time::interval as TimeInterval;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SCHEDULE_DISPATCH_BATCH_SIZE: usize = 32;
const SCHEDULE_DISPATCH_LEASE: Duration = Duration::from_secs(30);
const SCHEDULE_DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(250);

fn should_defer_schedule_start(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::HostAdmissionPaused
            | ErrorCode::HostBacklogPressure
            | ErrorCode::TenantQuotaExceeded
    )
}

pub(in crate::embedded_host) struct ScheduleDispatcher {
    port: Arc<dyn DurableScheduleDispatchPort>,
    holder: String,
}

impl ScheduleDispatcher {
    pub(in crate::embedded_host) fn spawn(
        port: Arc<dyn DurableScheduleDispatchPort>,
        host: Weak<EmbeddedControlHost>,
        cancellation: CancellationToken,
    ) -> Result<JoinHandle<()>, String> {
        let dispatcher = Self {
            port,
            holder: Uuid::new_v4().to_string(),
        };
        let runtime = RuntimeHandle::try_current()
            .map_err(|_| "schedule dispatcher requires a Tokio runtime".to_owned())?;
        Ok(runtime.spawn(async move {
            dispatcher.run(host, cancellation).await;
        }))
    }

    async fn run(self, host: Weak<EmbeddedControlHost>, cancellation: CancellationToken) {
        let mut interval = TimeInterval(SCHEDULE_DISPATCH_POLL_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = interval.tick() => {}
            }
            let leases = match self
                .port
                .claim_due_schedule_occurrences(
                    Utc::now(),
                    &self.holder,
                    SCHEDULE_DISPATCH_LEASE,
                    SCHEDULE_DISPATCH_BATCH_SIZE,
                )
                .await
            {
                Ok(leases) => leases,
                Err(_) => {
                    tracing::warn!("schedule dispatcher could not claim due occurrences");
                    continue;
                }
            };
            for (index, lease) in leases.iter().enumerate() {
                if cancellation.is_cancelled() {
                    self.release_pending(&leases[index..]).await;
                    return;
                }
                let Some(host) = host.upgrade() else {
                    self.release_pending(&leases[index..]).await;
                    return;
                };
                if host
                    .dispatch_schedule_occurrence(self.port.as_ref(), lease)
                    .await
                    .is_err()
                {
                    let _ = self.port.release_schedule_occurrence(lease).await;
                    tracing::warn!("schedule dispatcher could not settle an occurrence");
                }
            }
        }
    }

    async fn release_pending(&self, leases: &[ScheduleDispatchLease]) {
        for lease in leases {
            let _ = self.port.release_schedule_occurrence(lease).await;
        }
    }
}

enum ScheduleDispatchDecision {
    Start,
    CancelPrevious(Vec<ExecutionRef>),
    Buffer,
    Skip(ScheduleOccurrenceSkipReason),
}

enum ScheduleVersionResolution {
    Enabled(String),
    Disabled(String),
}

impl ScheduleDispatchDecision {
    fn resolve(
        spec: &ScheduleSpec,
        running: &[ExecutionRef],
        buffered_occurrence_at: Option<DateTime<Utc>>,
    ) -> Result<Self, CoreError> {
        match spec.overlap_decision(!running.is_empty(), buffered_occurrence_at.is_some()) {
            OverlapDecision::Start => Ok(Self::Start),
            OverlapDecision::Skip => running
                .first()
                .cloned()
                .map(|running| Self::Skip(ScheduleOccurrenceSkipReason::Overlap { running }))
                .ok_or_else(|| CoreError::Store {
                    reason: "schedule overlap state is invalid".into(),
                }),
            OverlapDecision::CancelPrevious => {
                if running.is_empty() {
                    return Err(CoreError::Store {
                        reason: "schedule overlap state is invalid".into(),
                    });
                }
                Ok(Self::CancelPrevious(running.to_vec()))
            }
            OverlapDecision::BufferOne => match buffered_occurrence_at {
                Some(replaced_occurrence_at) => {
                    Ok(Self::Skip(ScheduleOccurrenceSkipReason::Buffered {
                        replaced_occurrence_at,
                    }))
                }
                None => Ok(Self::Buffer),
            },
        }
    }
}

impl EmbeddedControlHost {
    pub(super) async fn dispatch_schedule_occurrence(
        &self,
        port: &dyn DurableScheduleDispatchPort,
        lease: &ScheduleDispatchLease,
    ) -> Result<(), ControlError> {
        let spec: ScheduleSpec =
            serde_json::from_value(lease.schedule.spec.clone()).map_err(|_| {
                EmbeddedControlHost::schedule_error(CoreError::InvalidCommand {
                    reason: "schedule specification is invalid".into(),
                })
            })?;
        spec.validate()
            .map_err(EmbeddedControlHost::schedule_error)?;
        let next_run_at = spec
            .next_occurrence_after(lease.occurrence_at)
            .map_err(EmbeddedControlHost::schedule_error)?;
        let now = Utc::now();
        if lease.explicit_backfill
            && spec.skip_if_succeeded
            && let Some(successful) = port
                .latest_succeeded_schedule_execution(
                    &lease.schedule.scope,
                    &lease.schedule.schedule_id,
                )
                .await
                .map_err(EmbeddedControlHost::schedule_error)?
        {
            return port
                .settle_schedule_occurrence(
                    lease,
                    now,
                    next_run_at,
                    ScheduleOccurrenceDisposition::Skipped {
                        reason: ScheduleOccurrenceSkipReason::AlreadySucceeded {
                            execution: successful.execution,
                            finished_at: successful.finished_at,
                        },
                        resolved_version: None,
                    },
                )
                .await
                .map_err(EmbeddedControlHost::schedule_error);
        }
        if !lease.explicit_backfill
            && !spec
                .occurrence_is_within_catchup_window(lease.occurrence_at, now)
                .map_err(EmbeddedControlHost::schedule_error)?
        {
            let reason = if lease.admission_deferred {
                Metrics::durable_schedule("skipped_by_admission");
                ScheduleOccurrenceSkipReason::SkippedByAdmission
            } else {
                ScheduleOccurrenceSkipReason::CatchupWindowExpired
            };
            return port
                .settle_schedule_occurrence(
                    lease,
                    now,
                    next_run_at,
                    ScheduleOccurrenceDisposition::Skipped {
                        reason,
                        resolved_version: None,
                    },
                )
                .await
                .map_err(EmbeddedControlHost::schedule_error);
        }
        let running = port
            .running_schedule_executions(&lease.schedule.scope, &lease.schedule.schedule_id)
            .await
            .map_err(EmbeddedControlHost::schedule_error)?;
        match ScheduleDispatchDecision::resolve(&spec, &running, lease.buffered_occurrence_at)
            .map_err(EmbeddedControlHost::schedule_error)?
        {
            ScheduleDispatchDecision::Skip(reason) => port
                .settle_schedule_occurrence(
                    lease,
                    now,
                    next_run_at,
                    ScheduleOccurrenceDisposition::Skipped {
                        reason,
                        resolved_version: None,
                    },
                )
                .await
                .map_err(EmbeddedControlHost::schedule_error),
            ScheduleDispatchDecision::Buffer => port
                .settle_schedule_occurrence(
                    lease,
                    now,
                    next_run_at,
                    ScheduleOccurrenceDisposition::Buffered,
                )
                .await
                .map_err(EmbeddedControlHost::schedule_error),
            ScheduleDispatchDecision::Start => {
                self.start_and_settle_schedule_occurrence(port, lease, now, next_run_at)
                    .await
            }
            ScheduleDispatchDecision::CancelPrevious(executions) => {
                for execution in executions {
                    self.cancel_previous_schedule_execution(lease, &execution)
                        .await
                        .map_err(EmbeddedControlHost::schedule_error)?;
                }
                self.start_and_settle_schedule_occurrence(port, lease, now, next_run_at)
                    .await
            }
        }
    }

    async fn start_and_settle_schedule_occurrence(
        &self,
        port: &dyn DurableScheduleDispatchPort,
        lease: &ScheduleDispatchLease,
        now: DateTime<Utc>,
        next_run_at: Option<DateTime<Utc>>,
    ) -> Result<(), ControlError> {
        let key = Self::schedule_occurrence_key(lease)?;
        let scope = ControlScope {
            organization: lease.schedule.scope.organization_id.clone(),
            namespace: lease.schedule.scope.project_id.clone(),
            environment: lease.schedule.scope.environment.clone(),
        };
        let resolved_version = match self.resolve_schedule_version(lease).await? {
            ScheduleVersionResolution::Enabled(version) => port
                .record_schedule_occurrence_resolution(lease, &version, now)
                .await
                .map_err(EmbeddedControlHost::schedule_error)?,
            ScheduleVersionResolution::Disabled(version) => {
                return port
                    .settle_schedule_occurrence(
                        lease,
                        now,
                        next_run_at,
                        ScheduleOccurrenceDisposition::Skipped {
                            reason: ScheduleOccurrenceSkipReason::TargetDisabled {
                                resolved_version: version.clone(),
                            },
                            resolved_version: Some(version),
                        },
                    )
                    .await
                    .map_err(EmbeddedControlHost::schedule_error);
            }
        };
        // The port reads above can outlive the Host; the caller releases the lease on this error.
        if self.background_cancel.is_cancelled() {
            return Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "embedded host is shutting down",
            ));
        }
        let execution = match self
            .start_registered(
                &scope,
                &lease.schedule.workflow_id,
                &resolved_version,
                Value::Object(Map::new()),
                StartOptions {
                    metadata: ExecutionContext {
                        invocation_id: key.as_str().to_owned(),
                        ..Default::default()
                    },
                    idempotency: Idempotency::Key(key),
                    ..Default::default()
                },
            )
            .await
        {
            Ok(start) => start.execution,
            Err(error) if should_defer_schedule_start(error.envelope.code) => {
                if port
                    .defer_schedule_occurrence_for_admission(lease, now)
                    .await
                    .map_err(EmbeddedControlHost::schedule_error)?
                {
                    Metrics::durable_schedule("deferred");
                }
                return Ok(());
            }
            Err(error) if error.envelope.code == ErrorCode::WorkflowVersionDisabled => {
                return port
                    .settle_schedule_occurrence(
                        lease,
                        now,
                        next_run_at,
                        ScheduleOccurrenceDisposition::Skipped {
                            reason: ScheduleOccurrenceSkipReason::TargetDisabled {
                                resolved_version: resolved_version.clone(),
                            },
                            resolved_version: Some(resolved_version),
                        },
                    )
                    .await
                    .map_err(EmbeddedControlHost::schedule_error);
            }
            Err(error) => return Err(error),
        };
        port.settle_schedule_occurrence(
            lease,
            now,
            next_run_at,
            ScheduleOccurrenceDisposition::Started {
                execution,
                resolved_version,
            },
        )
        .await
        .map_err(EmbeddedControlHost::schedule_error)
    }

    async fn resolve_schedule_version(
        &self,
        lease: &ScheduleDispatchLease,
    ) -> Result<ScheduleVersionResolution, ControlError> {
        let selector = match lease.resolved_version.as_deref() {
            Some(version) => {
                VersionSelector::Version(version.parse::<Version>().map_err(|_| {
                    EmbeddedControlHost::schedule_error(CoreError::InvalidCommand {
                        reason: "resolved schedule version is invalid".into(),
                    })
                })?)
            }
            None => match &lease.schedule.target {
                ScheduleTarget::Version { version } => {
                    VersionSelector::Version(version.parse::<Version>().map_err(|_| {
                        EmbeddedControlHost::schedule_error(CoreError::InvalidCommand {
                            reason: "schedule workflow reference is invalid".into(),
                        })
                    })?)
                }
                ScheduleTarget::VersionTag { version_tag } => {
                    VersionSelector::Tag(version_tag.clone())
                }
            },
        };
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        match handle
            .lookup_workflow_selector(&lease.schedule.scope, &lease.schedule.workflow_id, selector)
            .await
        {
            Ok(Some(registration)) => Ok(ScheduleVersionResolution::Enabled(
                registration.version.to_string(),
            )),
            Ok(None) => Err(EmbeddedControlHost::schedule_error(
                CoreError::InvalidCommand {
                    reason: "schedule workflow reference is unavailable".into(),
                },
            )),
            Err(WorkflowRegistryError::VersionDisabled { version, .. }) => {
                Ok(ScheduleVersionResolution::Disabled(version.to_string()))
            }
            Err(error) => Err(EmbeddedControlHost::schedule_error(error.into_core_error())),
        }
    }

    async fn cancel_previous_schedule_execution(
        &self,
        lease: &ScheduleDispatchLease,
        execution: &ExecutionRef,
    ) -> Result<(), CoreError> {
        let scope = ControlScope {
            organization: lease.schedule.scope.organization_id.clone(),
            namespace: lease.schedule.scope.project_id.clone(),
            environment: lease.schedule.scope.environment.clone(),
        };
        let command_id = Self::schedule_cancel_command_id(lease, execution)?;
        let handle = {
            let runtime = self.runtime.read().await;
            runtime.read_handle()
        };
        for _ in 0..3 {
            let Some(view) = handle.load_execution(execution).await? else {
                return Ok(());
            };
            if view.status.is_terminal() {
                return Ok(());
            }
            match handle
                .control_execution(ExecutionControlRequest {
                    scope: scope.clone(),
                    execution: execution.clone(),
                    command_id: command_id.clone(),
                    expected_revision: view.revision,
                    reason: "superseded by a newer schedule occurrence".into(),
                    action: RemoteControlAction::Cancel,
                })
                .await
            {
                Ok(_) => return Ok(()),
                Err(CoreError::AdminRevisionConflict { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Err(CoreError::Store {
            reason: "schedule cancellation could not acquire a current execution revision".into(),
        })
    }

    fn schedule_occurrence_key(
        lease: &ScheduleDispatchLease,
    ) -> Result<IdempotencyKey, ControlError> {
        let encoded = if let Some(trigger_id) = &lease.manual_trigger_id {
            let identity = (
                &lease.schedule.scope.organization_id,
                &lease.schedule.scope.project_id,
                &lease.schedule.scope.environment,
                &lease.schedule.schedule_id,
                format!("manual:{trigger_id}"),
            );
            serde_json::to_vec(&identity)
        } else {
            let identity = (
                &lease.schedule.scope.organization_id,
                &lease.schedule.scope.project_id,
                &lease.schedule.scope.environment,
                &lease.schedule.schedule_id,
                lease.occurrence_at,
            );
            serde_json::to_vec(&identity)
        }
        .map_err(|_| {
            EmbeddedControlHost::schedule_error(CoreError::InvalidCommand {
                reason: "schedule occurrence identity is invalid".into(),
            })
        })?;
        let digest = Sha256::digest(encoded);
        IdempotencyKey::new(format!("schedule-occurrence:{}", hex::encode(digest))).map_err(|_| {
            EmbeddedControlHost::schedule_error(CoreError::InvalidCommand {
                reason: "schedule occurrence identity is invalid".into(),
            })
        })
    }

    fn schedule_cancel_command_id(
        lease: &ScheduleDispatchLease,
        execution: &ExecutionRef,
    ) -> Result<String, CoreError> {
        let identity = (
            &lease.schedule.scope.organization_id,
            &lease.schedule.scope.project_id,
            &lease.schedule.scope.environment,
            &lease.schedule.schedule_id,
            lease.occurrence_at,
            execution,
        );
        let encoded = serde_json::to_vec(&identity).map_err(|_| CoreError::InvalidCommand {
            reason: "schedule cancellation identity is invalid".into(),
        })?;
        let digest = Sha256::digest(encoded);
        Ok(format!("schedule-cancel:{}", hex::encode(digest)))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "postgres-promises")]
    use super::EmbeddedControlHost;
    use super::ScheduleDispatchDecision;
    use super::{ErrorCode, should_defer_schedule_start};
    use crate::contracts::ports::ScheduleOccurrenceSkipReason;
    #[cfg(feature = "postgres-promises")]
    use crate::contracts::ports::{
        AcceptedTokens, AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AuthorizationDecision,
        AuthorizationPort, AuthorizationRequest, DurableScheduleDispatchPort, IdentityError,
        RequestIdentityVerifier, ScheduleStatus, ScheduleStorePort, ScheduleTarget,
        VerifiedIdentity,
    };
    use crate::core_runtime::schedule_api::{ScheduleExpression, ScheduleOverlap, ScheduleSpec};
    use crate::domain::context::ExecutionRef;
    #[cfg(feature = "postgres-promises")]
    use crate::domain::context::{ExecutionContext, Principal, PrincipalKind, ProductScope};
    #[cfg(feature = "postgres-promises")]
    use crate::domain::error::{CoreError, FlektorError};
    #[cfg(feature = "postgres-promises")]
    use crate::domain::runtime::Idempotency;
    #[cfg(feature = "postgres-promises")]
    use crate::domain::utils::Version;
    #[cfg(feature = "postgres-promises")]
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, RegistryMutationContext, WorkflowProgram,
        WorkflowRegistration, WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionsQuery,
    };
    #[cfg(feature = "postgres-promises")]
    use crate::engine_core::internal::{
        ControlScope, FlektorRuntime, HostBuilder, StartOptions, WorkflowSource,
    };
    #[cfg(feature = "postgres-promises")]
    use crate::protocol_impl::control::{CONTROL_PROTOCOL, ControlRequestContext};
    #[cfg(feature = "postgres-promises")]
    use crate::protocol_impl::flektor_control_v1 as pb;
    #[cfg(feature = "postgres-promises")]
    use crate::storage_postgres_implementation::{
        PostgresBase, PostgresJobOutbox, PostgresModule, PostgresOptions,
        PostgresScheduleControlStore, PostgresStorage, PostgresTls, TlsMode,
    };
    #[cfg(feature = "postgres-promises")]
    use crate::transport_impl::ControlHost;
    #[cfg(feature = "postgres-promises")]
    use chrono::Duration as ChronoDuration;
    use chrono::{DateTime, TimeZone, Utc};
    #[cfg(feature = "postgres-promises")]
    use flektor_hosting_testkit::FixturePort;
    #[cfg(feature = "postgres-promises")]
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
    #[cfg(feature = "postgres-promises")]
    use serde_json::{Map, Value, json};
    #[cfg(feature = "postgres-promises")]
    use sqlx::Row;
    #[cfg(feature = "postgres-promises")]
    use std::env;
    #[cfg(feature = "postgres-promises")]
    use std::process::Command;
    #[cfg(feature = "postgres-promises")]
    use std::sync::Arc;
    #[cfg(feature = "postgres-promises")]
    use std::time::Duration as StdDuration;
    #[cfg(feature = "postgres-promises")]
    use testcontainers_modules::postgres::Postgres;

    #[cfg(feature = "postgres-promises")]
    struct TestSecretResolver(String);

    #[cfg(feature = "postgres-promises")]
    impl SecretHandleResolver for TestSecretResolver {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            if handle != "postgres/test-dsn" {
                return Err(OperatorError::new(
                    "secret.not_found",
                    "unknown test handle",
                ));
            }
            Ok(self.0.as_bytes().to_vec())
        }
    }

    #[cfg(feature = "postgres-promises")]
    struct TestScheduleAuthorization;

    #[cfg(feature = "postgres-promises")]
    #[async_trait::async_trait]
    impl AuthorizationPort for TestScheduleAuthorization {
        async fn authorize(
            &self,
            request: AuthorizationRequest,
        ) -> Result<AuthorizationDecision, FlektorError> {
            Ok(AuthorizationDecision::Allow {
                decision_id: "schedule-test-allow".into(),
                policy_revision: "1".into(),
                granting_permission: request.permission,
            })
        }
    }

    #[cfg(feature = "postgres-promises")]
    struct TestScheduleIdentityVerifier {
        accepted_tokens: Arc<AcceptedTokens>,
    }

    #[cfg(feature = "postgres-promises")]
    #[async_trait::async_trait]
    impl RequestIdentityVerifier for TestScheduleIdentityVerifier {
        async fn verify(
            &self,
            token: &str,
            expected_audience: &str,
            now: DateTime<Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            if expected_audience != CONTROL_PROTOCOL || !self.accepted_tokens.accepts(token, now) {
                return Err(IdentityError::BadSignature);
            }
            Ok(VerifiedIdentity {
                principal: Principal {
                    subject: "schedule-test-operator".into(),
                    kind: PrincipalKind::User,
                    on_behalf_of: None,
                },
                issuer: "schedule-test-issuer".into(),
                key_id: "schedule-test-key".into(),
                expires_at: now + ChronoDuration::minutes(5),
            })
        }

        fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
            Some(Arc::clone(&self.accepted_tokens))
        }
    }

    #[cfg(feature = "postgres-promises")]
    struct TestScheduleAudit;

    #[cfg(feature = "postgres-promises")]
    #[async_trait::async_trait]
    impl AdminAuditPort for TestScheduleAudit {
        async fn record(
            &self,
            _event: AdminAuditEvent,
            _policy: AdminAuditPolicy,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    fn fixture_spec(overlap: ScheduleOverlap) -> ScheduleSpec {
        ScheduleSpec {
            expression: ScheduleExpression::Interval { every_ms: 1_000 },
            timezone: "UTC".into(),
            overlap,
            skip_if_succeeded: false,
            catchup_window_ms: 60_000,
            max_backfill: 1,
        }
    }

    fn at(hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 20, hour, 0, 0)
            .single()
            .expect("valid fixture time")
    }

    #[test]
    fn overlap_policy_decisions_are_deterministic() {
        // Arrange
        let running = vec![ExecutionRef::new("execution", "run-0").expect("valid ref")];

        // Act
        let skip =
            ScheduleDispatchDecision::resolve(&fixture_spec(ScheduleOverlap::Skip), &running, None)
                .expect("skip decision");
        let allow = ScheduleDispatchDecision::resolve(
            &fixture_spec(ScheduleOverlap::Allow),
            &running,
            None,
        )
        .expect("allow decision");
        let cancel = ScheduleDispatchDecision::resolve(
            &fixture_spec(ScheduleOverlap::CancelPrevious),
            &running,
            None,
        )
        .expect("cancel decision");
        let buffer = ScheduleDispatchDecision::resolve(
            &fixture_spec(ScheduleOverlap::BufferOne),
            &running,
            None,
        )
        .expect("buffer decision");
        let buffered_again = ScheduleDispatchDecision::resolve(
            &fixture_spec(ScheduleOverlap::BufferOne),
            &running,
            Some(at(1)),
        )
        .expect("single-buffer decision");

        // Assert
        assert!(matches!(
            skip,
            ScheduleDispatchDecision::Skip(ScheduleOccurrenceSkipReason::Overlap { .. })
        ));
        assert!(matches!(allow, ScheduleDispatchDecision::Start));
        assert!(matches!(
            cancel,
            ScheduleDispatchDecision::CancelPrevious(ref executions) if executions == &running
        ));
        assert!(matches!(buffer, ScheduleDispatchDecision::Buffer));
        assert!(matches!(
            buffered_again,
            ScheduleDispatchDecision::Skip(ScheduleOccurrenceSkipReason::Buffered { .. })
        ));
    }

    #[test]
    fn manual_trigger_applies_the_schedule_overlap_and_records_the_skip_reason() {
        // Arrange
        let running = vec![ExecutionRef::new("execution", "run-1").expect("valid ref")];
        let spec = fixture_spec(ScheduleOverlap::Skip);

        // Act
        let decision = ScheduleDispatchDecision::resolve(&spec, &running, None)
            .expect("skip policy produces a deterministic decision");

        // Assert
        assert!(matches!(
            decision,
            ScheduleDispatchDecision::Skip(ScheduleOccurrenceSkipReason::Overlap {
                running: ref execution
            }) if execution == &running[0]
        ));
    }

    #[test]
    fn tenant_quota_denials_are_deferred_with_other_admission_pauses() {
        assert!(should_defer_schedule_start(ErrorCode::TenantQuotaExceeded));
        assert!(should_defer_schedule_start(ErrorCode::HostAdmissionPaused));
        assert!(should_defer_schedule_start(ErrorCode::HostBacklogPressure));
        assert!(!should_defer_schedule_start(ErrorCode::InvalidInput));
    }

    #[tokio::test]
    #[cfg(feature = "postgres-promises")]
    #[expect(
        clippy::disallowed_methods,
        reason = "This integration fixture requires an explicit operator opt-in."
    )]
    async fn schedule_start_recovers_idempotently_before_outbox_publication() {
        if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP scheduled start recovery: set FLEKTOR_TEST_SERVICES=1");
            return;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP scheduled start recovery: Docker is unavailable");
            return;
        }

        // Arrange
        let container = FixturePort::start(Postgres::default(), 5432)
            .await
            .expect("start PostgreSQL");
        let host_address = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        let resolver = TestSecretResolver(format!(
            "postgres://postgres:postgres@{host_address}:{port}/postgres?sslmode=disable"
        ));
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_modules(
                PostgresBase::Standard
                    .modules()
                    .with(PostgresModule::Schedules),
            )
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("test TLS options");
        let storage = Arc::new(
            PostgresStorage::connect(options, &resolver)
                .await
                .expect("connect PostgreSQL"),
        );
        storage
            .migrate_schema()
            .await
            .expect("apply PostgreSQL migrations");
        let scope =
            ProductScope::new("test-org", "schedule-project", "production").expect("product scope");
        let workflow_id = "scheduled-workflow";
        let workflow_version = Version::init();
        let document = WorkflowSource::Json(
            json!({
                "api_version": "1.0.0",
                "workflow": {"id": workflow_id, "entry": ["finish"]},
                "nodes": [{"id": "finish", "operation": "end", "input": {"done": true}}]
            })
            .to_string(),
        )
        .normalize()
        .expect("normalize scheduled workflow");
        let registration = WorkflowRegistration {
            scope: scope.clone(),
            definition_id: workflow_id.into(),
            version: workflow_version,
            version_tag: Some("stable".into()),
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        let authorization: Arc<dyn AuthorizationPort> = Arc::new(TestScheduleAuthorization);
        let runtime_host = HostBuilder::in_memory()
            .store(storage.clone())
            .authorization(authorization)
            .build()
            .expect("build PostgreSQL-backed Host");
        let mut runtime = FlektorRuntime::from_host(runtime_host).expect("build Runtime");
        runtime
            .register_workflow(registration)
            .await
            .expect("register scheduled workflow");
        let store = Arc::new(
            PostgresScheduleControlStore::new(storage.as_ref().clone())
                .expect("selected schema module"),
        );
        let dispatch: Arc<dyn DurableScheduleDispatchPort> =
            store.dispatch_port().expect("durable dispatcher");
        let store_port: Arc<dyn ScheduleStorePort> = store.clone();
        let identity_verifier = Arc::new(TestScheduleIdentityVerifier {
            accepted_tokens: Arc::new(AcceptedTokens::new("schedule-token").expect("token")),
        });
        let audit: Arc<dyn AdminAuditPort> = Arc::new(TestScheduleAudit);
        let host = EmbeddedControlHost::from_runtime_with_schedule_control(
            "x".repeat(64),
            runtime,
            store_port,
            identity_verifier,
            Some(audit),
        )
        .expect("build control Host with durable schedule dispatcher");
        let create_request = pb::CreateScheduleRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            schedule_id: "hourly".into(),
            command_id: "create-hourly".into(),
            workflow_id: workflow_id.into(),
            target: Some(pb::ScheduleTarget {
                selector: Some(pb::schedule_target::Selector::VersionTag("stable".into())),
            }),
            spec_json: br#"{"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC","overlap":"allow","catchupWindowMs":3600000,"maxBackfill":0}"#.to_vec(),
        };
        let create_receipt = host
            .handle_create_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                create_request.clone(),
            )
            .await
            .expect("create durable schedule through Host control API");
        let repeated_create = host
            .handle_create_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                create_request,
            )
            .await
            .expect("recover the create receipt after a lost response");
        let control_read = host
            .handle_get_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                pb::GetScheduleRequest {
                    scope: Some(pb::Scope {
                        organization: scope.organization_id.clone(),
                        project: scope.project_id.clone(),
                        environment: scope.environment.clone(),
                    }),
                    schedule_id: "hourly".into(),
                },
            )
            .await
            .expect("read durable schedule through Host control API");
        let host_status = host
            .host_status(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                ControlScope {
                    organization: "test-org".into(),
                    namespace: scope.project_id.clone(),
                    environment: scope.environment.clone(),
                },
            )
            .await
            .expect("read durable schedule status");
        let created_schedule = store
            .get_schedule(&scope, "hourly")
            .await
            .expect("read created schedule")
            .expect("schedule created by Host control API");
        let schedule_status = host_status.schedules.expect("schedule status summary");
        assert!(schedule_status.durable);
        assert_eq!(schedule_status.active, 1);
        assert_eq!(schedule_status.paused, 0);
        let occurrence_at = created_schedule
            .next_run_at
            .expect("created schedule has its next run");
        let first_claim = dispatch
            .claim_due_schedule_occurrences(occurrence_at, "host-a", StdDuration::from_secs(30), 1)
            .await
            .expect("claim scheduled occurrence");
        let first_lease = first_claim.first().expect("first lease");
        let stored_spec: ScheduleSpec =
            serde_json::from_value(first_lease.schedule.spec.clone()).expect("parse stored spec");
        stored_spec.validate().expect("validate stored spec");
        let key = EmbeddedControlHost::schedule_occurrence_key(first_lease)
            .expect("stable occurrence key");
        let control_scope = ControlScope {
            organization: "test-org".into(),
            namespace: scope.project_id.clone(),
            environment: scope.environment.clone(),
        };
        let first_execution = host
            .start_registered(
                &control_scope,
                workflow_id,
                "1.0.0",
                Value::Object(Map::new()),
                StartOptions {
                    metadata: ExecutionContext {
                        invocation_id: key.as_str().to_owned(),
                        ..Default::default()
                    },
                    idempotency: Idempotency::Key(key.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("commit scheduled start before relay publication")
            .execution;
        let outbox = PostgresJobOutbox::new(storage.as_ref().clone());
        let outbox_before_recovery = outbox.stats().await.expect("read pending outbox");
        let recovered_claim = dispatch
            .claim_due_schedule_occurrences(
                occurrence_at + ChronoDuration::seconds(31),
                "host-b",
                StdDuration::from_secs(30),
                1,
            )
            .await
            .expect("recover uncompleted schedule occurrence");

        // Act
        host.dispatch_schedule_occurrence(
            dispatch.as_ref(),
            recovered_claim.first().expect("recovered lease"),
        )
        .await
        .expect("replay the same start and settle the occurrence");
        let replayed_execution = host
            .start_registered(
                &control_scope,
                workflow_id,
                "1.0.0",
                Value::Object(Map::new()),
                StartOptions {
                    metadata: ExecutionContext {
                        invocation_id: key.as_str().to_owned(),
                        ..Default::default()
                    },
                    idempotency: Idempotency::Key(key),
                    ..Default::default()
                },
            )
            .await
            .expect("repeat scheduled start after settlement")
            .execution;
        let settled_schedule = store
            .get_schedule(&scope, "hourly")
            .await
            .expect("read settled schedule")
            .expect("schedule still exists");
        assert_eq!(
            settled_schedule.target,
            ScheduleTarget::VersionTag {
                version_tag: "stable".into()
            }
        );

        let next_version = Version::new(2, 0, 0);
        let next_document = WorkflowSource::Json(
            json!({
                "api_version": "1.0.0",
                "workflow": {"id": workflow_id, "entry": ["finish"]},
                "nodes": [{"id": "finish", "operation": "end", "input": {"done": false}}]
            })
            .to_string(),
        )
        .normalize()
        .expect("normalize the next scheduled workflow version");
        host.runtime
            .write()
            .await
            .register_workflow(WorkflowRegistration {
                scope: scope.clone(),
                definition_id: workflow_id.into(),
                version: next_version,
                version_tag: None,
                source_ref: None,
                artifact: DefinitionArtifact::from_workflow_document(
                    &next_document,
                    DefinitionProvenance::local(),
                ),
                lifecycle: Default::default(),
                program: WorkflowProgram::Graph {
                    document: next_document,
                },
                invocation_triggers: Vec::new(),
                migration_map: None,
            })
            .await
            .expect("register the next scheduled workflow version");
        let registry = host
            .runtime
            .read()
            .await
            .workflow_registry()
            .expect("workflow registry");
        let registry_page = registry
            .list_versions(
                &scope,
                WorkflowVersionsQuery {
                    workflow_id: workflow_id.into(),
                    after: None,
                    limit: 10,
                },
            )
            .await
            .expect("list workflow versions before promotion");
        assert_eq!(registry_page.revision, 2);
        let first_version_summary = registry_page
            .items
            .iter()
            .find(|summary| summary.version == workflow_version)
            .expect("list the first registered workflow version");
        assert_eq!(first_version_summary.tags, vec!["stable"]);
        assert_eq!(first_version_summary.active_executions, 1);
        let tag_update = registry
            .update_tag(
                &scope,
                WorkflowTagMutation {
                    workflow_id: workflow_id.into(),
                    tag: "stable".into(),
                    expected_version: Some(workflow_version),
                    target_version: next_version,
                    expected_revision: registry_page.revision,
                    context: RegistryMutationContext {
                        actor: "schedule-test-operator".into(),
                        reason: "move stable to the next workflow version".into(),
                        command_id: "move-stable-to-v2".into(),
                        at: Utc::now(),
                    },
                },
            )
            .await
            .expect("move stable to the next workflow version");
        let tag_history = registry
            .tag_history(&scope, workflow_id, "stable")
            .await
            .expect("read durable tag history");
        assert_eq!(tag_update.previous, Some(workflow_version));
        assert_eq!(tag_update.current, next_version);
        assert_eq!(tag_history.len(), 1);
        assert_eq!(tag_history[0].command_id, "move-stable-to-v2");
        assert_eq!(tag_history[0].previous, Some(workflow_version));
        assert_eq!(tag_history[0].current, next_version);
        let second_occurrence_at = settled_schedule
            .next_run_at
            .expect("tag-following schedule has its next occurrence");
        let first_resolved_version: String = sqlx::query_scalar(
            "SELECT resolved_version FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind("hourly")
        .bind(occurrence_at)
        .fetch_one(storage.pool())
        .await
        .expect("read the first occurrence resolution");
        assert_eq!(first_resolved_version, "1.0.0");
        let second_claim = dispatch
            .claim_due_schedule_occurrences(
                second_occurrence_at,
                "host-c",
                StdDuration::from_secs(30),
                1,
            )
            .await
            .expect("claim the next tag-following occurrence");
        host.dispatch_schedule_occurrence(
            dispatch.as_ref(),
            second_claim.first().expect("second occurrence lease"),
        )
        .await
        .expect("dispatch the occurrence after the tag moves");
        let second_occurrence = sqlx::query(
            "SELECT status, resolved_version, execution_id, run_id
             FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind("hourly")
        .bind(second_occurrence_at)
        .fetch_one(storage.pool())
        .await
        .expect("read the second occurrence receipt");
        let second_status: String = second_occurrence
            .try_get("status")
            .expect("read second occurrence status");
        let second_resolved_version: String = second_occurrence
            .try_get("resolved_version")
            .expect("read resolved workflow version");
        let second_execution_id: String = second_occurrence
            .try_get("execution_id")
            .expect("read second occurrence execution");
        let second_run_id: String = second_occurrence
            .try_get("run_id")
            .expect("read second occurrence run");
        let second_execution = ExecutionRef::new(second_execution_id, second_run_id)
            .expect("second scheduled execution reference");
        let second_execution_view = host
            .runtime
            .read()
            .await
            .read_handle()
            .load_execution(&second_execution)
            .await
            .expect("load execution started after the tag move")
            .expect("tag-following execution exists");
        assert_eq!(second_status, "started");
        assert_eq!(second_resolved_version, "2.0.0");
        assert_eq!(second_execution_view.metadata.version, "2.0.0");

        host
            .handle_create_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                pb::CreateScheduleRequest {
                    scope: Some(pb::Scope {
                        organization: scope.organization_id.clone(),
                        project: scope.project_id.clone(),
                        environment: scope.environment.clone(),
                    }),
                    schedule_id: "disabled-target".into(),
                    command_id: "create-disabled-target".into(),
                    workflow_id: workflow_id.into(),
                    target: Some(pb::ScheduleTarget {
                        selector: Some(pb::schedule_target::Selector::Version("2.0.0".into())),
                    }),
                    spec_json: br#"{"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC","overlap":"allow","catchupWindowMs":3600000,"maxBackfill":0}"#.to_vec(),
                },
            )
            .await
            .expect("create a schedule for the version that will be disabled");
        let disabled_schedule = store
            .get_schedule(&scope, "disabled-target")
            .await
            .expect("read disabled-target schedule")
            .expect("disabled-target schedule exists");
        let current_registry_page = registry
            .list_versions(
                &scope,
                WorkflowVersionsQuery {
                    workflow_id: workflow_id.into(),
                    after: None,
                    limit: 10,
                },
            )
            .await
            .expect("list versions before moving stable back");
        registry
            .update_tag(
                &scope,
                WorkflowTagMutation {
                    workflow_id: workflow_id.into(),
                    tag: "stable".into(),
                    expected_version: Some(next_version),
                    target_version: workflow_version,
                    expected_revision: current_registry_page.revision,
                    context: RegistryMutationContext {
                        actor: "schedule-test-operator".into(),
                        reason: "move stable away from the version being disabled".into(),
                        command_id: "move-stable-to-v1".into(),
                        at: Utc::now(),
                    },
                },
            )
            .await
            .expect("move stable away from the disabled version");
        let disable_revision = registry
            .list_versions(
                &scope,
                WorkflowVersionsQuery {
                    workflow_id: workflow_id.into(),
                    after: None,
                    limit: 10,
                },
            )
            .await
            .expect("list versions before disabling target")
            .revision;
        registry
            .set_version_disabled(
                &scope,
                WorkflowVersionMutation {
                    workflow_id: workflow_id.into(),
                    version: next_version,
                    disabled: true,
                    expected_revision: disable_revision,
                    context: RegistryMutationContext {
                        actor: "schedule-test-operator".into(),
                        reason: "exercise a disabled scheduled target".into(),
                        command_id: "disable-v2".into(),
                        at: Utc::now(),
                    },
                },
            )
            .await
            .expect("disable the scheduled target version");
        let disabled_occurrence_at = disabled_schedule
            .next_run_at
            .expect("disabled-target schedule has its next occurrence");
        let disabled_claim = dispatch
            .claim_due_schedule_occurrences(
                disabled_occurrence_at,
                "host-d",
                StdDuration::from_secs(30),
                1,
            )
            .await
            .expect("claim disabled-target occurrence");
        host.dispatch_schedule_occurrence(
            dispatch.as_ref(),
            disabled_claim.first().expect("disabled occurrence lease"),
        )
        .await
        .expect("settle a disabled target as a skipped occurrence");
        let disabled_occurrence = sqlx::query(
            "SELECT status, resolved_version, skip_reason
             FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind("disabled-target")
        .bind(disabled_occurrence_at)
        .fetch_one(storage.pool())
        .await
        .expect("read skipped disabled occurrence");
        let disabled_status: String = disabled_occurrence
            .try_get("status")
            .expect("read disabled occurrence status");
        let disabled_resolved_version: String = disabled_occurrence
            .try_get("resolved_version")
            .expect("read disabled occurrence version");
        let disabled_skip_reason: String = disabled_occurrence
            .try_get("skip_reason")
            .expect("read disabled occurrence skip reason");
        let disabled_schedule_after_skip = store
            .get_schedule(&scope, "disabled-target")
            .await
            .expect("read schedule after disabled target skip")
            .expect("disabled-target schedule remains available");
        let wire_skip_reason = EmbeddedControlHost::schedule_skip_reason(
            ScheduleOccurrenceSkipReason::TargetDisabled {
                resolved_version: "2.0.0".into(),
            },
        );
        assert_eq!(disabled_status, "skipped");
        assert_eq!(disabled_resolved_version, "2.0.0");
        assert!(disabled_skip_reason.contains("target_disabled"));
        assert_eq!(
            wire_skip_reason.code,
            pb::ScheduleOccurrenceSkipCode::TargetDisabled as i32
        );
        assert_eq!(wire_skip_reason.resolved_version, "2.0.0");
        assert_eq!(disabled_schedule.status, ScheduleStatus::Active);
        assert!(
            disabled_schedule_after_skip
                .next_run_at
                .is_some_and(|next_run_at| next_run_at > disabled_occurrence_at)
        );
        host.handle_pause_schedule(
            ControlRequestContext {
                authorization: Some("Bearer schedule-token".into()),
            },
            pb::ChangeScheduleStateRequest {
                scope: Some(pb::Scope {
                    organization: scope.organization_id.clone(),
                    project: scope.project_id.clone(),
                    environment: scope.environment.clone(),
                }),
                schedule_id: "disabled-target".into(),
                command_id: "pause-disabled-target".into(),
                expected_revision: disabled_schedule_after_skip.revision,
                catch_up_mode: pb::ScheduleCatchUpMode::Skip as i32,
                catch_up_count: 0,
            },
        )
        .await
        .expect("pause the disabled-target fixture after verifying its skip receipt");

        let outbox_after_recovery = outbox.stats().await.expect("read recovered outbox");

        let read_handle = { host.runtime.read().await.read_handle() };
        let execution_before_schedule_changes = read_handle
            .load_execution(&first_execution)
            .await
            .expect("load scheduled execution before schedule changes")
            .expect("scheduled execution exists");
        let update_request = pb::UpdateScheduleRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            schedule_id: "hourly".into(),
            command_id: "update-hourly".into(),
            expected_revision: create_receipt.revision,
            workflow_id: workflow_id.into(),
            target: Some(pb::ScheduleTarget {
                selector: Some(pb::schedule_target::Selector::VersionTag("stable".into())),
            }),
            spec_json: br#"{"expression":{"kind":"interval","everyMs":120000},"timezone":"UTC","overlap":"allow","catchupWindowMs":3600000,"maxBackfill":0}"#.to_vec(),
        };
        let updated = host
            .handle_update_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                update_request.clone(),
            )
            .await
            .expect("update recurring schedule through Host control API");
        let repeated_update = host
            .handle_update_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                update_request,
            )
            .await
            .expect("recover the update receipt after a lost response");
        let pause_request = pb::ChangeScheduleStateRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            schedule_id: "hourly".into(),
            command_id: "pause-hourly".into(),
            expected_revision: updated.revision,
            catch_up_mode: pb::ScheduleCatchUpMode::Skip as i32,
            catch_up_count: 0,
        };
        let paused = host
            .handle_pause_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                pause_request.clone(),
            )
            .await
            .expect("pause recurring schedule through Host control API");
        let repeated_pause = host
            .handle_pause_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                pause_request,
            )
            .await
            .expect("recover the pause receipt after a lost response");
        let claims_while_paused = dispatch
            .claim_due_schedule_occurrences(
                occurrence_at + ChronoDuration::minutes(3),
                "host-b",
                StdDuration::from_secs(30),
                1,
            )
            .await
            .expect("check that a paused schedule has no due claims");
        let resume_request = pb::ChangeScheduleStateRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            schedule_id: "hourly".into(),
            command_id: "resume-hourly".into(),
            expected_revision: paused.revision,
            catch_up_mode: pb::ScheduleCatchUpMode::Skip as i32,
            catch_up_count: 0,
        };
        let resume_started_at = Utc::now();
        let resumed = host
            .handle_resume_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                resume_request.clone(),
            )
            .await
            .expect("resume recurring schedule through Host control API");
        let repeated_resume = host
            .handle_resume_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                resume_request,
            )
            .await
            .expect("recover the resume receipt after a lost response");
        let resumed_schedule = store
            .get_schedule(&scope, "hourly")
            .await
            .expect("read resumed schedule")
            .expect("schedule remains available after resume");
        let delete_request = pb::ChangeScheduleStateRequest {
            scope: Some(pb::Scope {
                organization: scope.organization_id.clone(),
                project: scope.project_id.clone(),
                environment: scope.environment.clone(),
            }),
            schedule_id: "hourly".into(),
            command_id: "delete-hourly".into(),
            expected_revision: resumed.revision,
            catch_up_mode: pb::ScheduleCatchUpMode::Skip as i32,
            catch_up_count: 0,
        };
        let deleted = host
            .handle_delete_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                delete_request.clone(),
            )
            .await
            .expect("retire recurring schedule through Host control API");
        let repeated_delete = host
            .handle_delete_schedule(
                ControlRequestContext {
                    authorization: Some("Bearer schedule-token".into()),
                },
                delete_request,
            )
            .await
            .expect("recover the delete receipt after a lost response");
        let execution_after_schedule_changes = read_handle
            .load_execution(&first_execution)
            .await
            .expect("load scheduled execution after schedule changes")
            .expect("scheduled execution remains available");
        let claims_after_delete = dispatch
            .claim_due_schedule_occurrences(
                occurrence_at + ChronoDuration::minutes(10),
                "host-b",
                StdDuration::from_secs(30),
                1,
            )
            .await
            .expect("check that a deleted schedule has no due claims");

        // Assert
        assert_eq!(create_receipt.revision, 1);
        assert!(!create_receipt.duplicate);
        assert!(repeated_create.duplicate);
        assert_eq!(repeated_create.revision, create_receipt.revision);
        assert_eq!(control_read.schedule_id, "hourly");
        assert_eq!(control_read.revision, create_receipt.revision);
        assert_eq!(recovered_claim.len(), 1);
        assert_eq!(replayed_execution, first_execution);
        assert_eq!(settled_schedule.last_occurrence_at, Some(occurrence_at));
        assert_eq!(
            settled_schedule.next_run_at,
            Some(occurrence_at + ChronoDuration::minutes(1))
        );
        assert!(outbox_before_recovery.pending > 0);
        assert_eq!(
            outbox_after_recovery.pending,
            outbox_before_recovery.pending + 1
        );
        assert!(
            !execution_before_schedule_changes.status.is_terminal(),
            "the persisted scheduled execution must remain in progress"
        );
        assert_eq!(
            execution_after_schedule_changes.execution,
            execution_before_schedule_changes.execution
        );
        assert_eq!(
            execution_after_schedule_changes.target,
            execution_before_schedule_changes.target
        );
        assert_eq!(
            execution_after_schedule_changes.definition_hash,
            execution_before_schedule_changes.definition_hash
        );
        assert_eq!(
            execution_after_schedule_changes.pins,
            execution_before_schedule_changes.pins
        );
        assert_eq!(
            execution_after_schedule_changes.metadata.version,
            execution_before_schedule_changes.metadata.version
        );
        assert_eq!(
            execution_after_schedule_changes.status,
            execution_before_schedule_changes.status
        );
        assert_eq!(
            execution_after_schedule_changes.revision,
            execution_before_schedule_changes.revision
        );
        assert_eq!(
            execution_after_schedule_changes.state,
            execution_before_schedule_changes.state
        );
        assert_eq!(
            execution_after_schedule_changes.nodes,
            execution_before_schedule_changes.nodes
        );
        assert_eq!(
            execution_after_schedule_changes.timeline,
            execution_before_schedule_changes.timeline
        );
        assert_eq!(
            execution_after_schedule_changes.pending_invocations,
            execution_before_schedule_changes.pending_invocations
        );
        assert!(repeated_update.duplicate);
        assert_eq!(repeated_update.revision, updated.revision);
        assert_eq!(updated.status, pb::ScheduleStatus::Active as i32);
        assert_eq!(paused.status, pb::ScheduleStatus::Paused as i32);
        assert!(repeated_pause.duplicate);
        assert_eq!(claims_while_paused.len(), 0);
        assert_eq!(resumed.status, pb::ScheduleStatus::Active as i32);
        assert!(resumed_schedule.next_run_at.is_some_and(|next_run_at| {
            next_run_at >= resume_started_at && next_run_at > Utc::now()
        }));
        assert!(repeated_resume.duplicate);
        assert_eq!(deleted.status, pb::ScheduleStatus::Deleted as i32);
        assert!(repeated_delete.duplicate);
        assert!(claims_after_delete.is_empty());
        host.shutdown(StdDuration::from_secs(5))
            .await
            .expect("shut down control Host");
        drop(container);
    }
}
