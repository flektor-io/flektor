use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;

use chrono::{Duration as ChronoDuration, TimeZone, Utc};
use proptest::prelude::*;
use tokio::runtime::Builder;
use tokio::sync::Mutex;

use super::AdmissionLedger;
use crate::contracts::ports::AdminCommandClaim;
use crate::contracts::ports::HostAdminStorePort;
use crate::domain::context::ProductScope;
use crate::domain::error::CoreError;
use crate::domain::runtime::{
    AdminCommandId, AdminCommandIdentity, AdminScope, AdmissionPause, AdmissionSelector,
    AdmissionSnapshot, AdmissionState, RequestFingerprint,
};
use crate::policy::admission_gate::{AdmissionGate, BacklogSample, MAX_ADMISSION_SELECTORS};

fn instant() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 10, 17, 12, 0, 0)
        .single()
        .expect("fixed timestamp")
}

fn scope() -> ProductScope {
    ProductScope::new("org", "project", "prod").expect("valid scope")
}

fn workflow(workflow_id: &str) -> AdmissionSelector {
    AdmissionSelector::Workflow {
        scope: scope(),
        workflow_id: workflow_id.into(),
    }
}

fn job_sample(oldest_age_ms: Option<u64>) -> BacklogSample {
    BacklogSample {
        outbox: "job",
        oldest_age_ms,
        ..BacklogSample::default()
    }
}

#[tokio::test]
async fn an_open_gate_admits_a_new_start() {
    // Arrange
    let gate = AdmissionGate::default();

    // Act
    let result = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(result.is_ok());
}

#[tokio::test]
async fn a_host_pause_rejects_every_new_start_with_a_retryable_error() {
    // Arrange
    let gate = AdmissionGate::default();
    let paused = gate
        .pause(
            AdmissionSelector::Host,
            "maintenance window".into(),
            Some(Duration::from_secs(60)),
            Some(0),
            instant(),
        )
        .await
        .expect("pause accepted");

    // Act
    let result = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(matches!(paused, AdmissionState::Paused { .. }));
    assert!(matches!(
        result,
        Err(CoreError::HostAdmissionPaused {
            retry_after_ms: Some(60_000)
        })
    ));
}

#[tokio::test]
async fn unmeasured_work_keeps_a_pause_with_its_last_measurement_and_never_starts_one() {
    // Arrange
    let gate = AdmissionGate::default();
    let unmeasured = BacklogSample {
        unmeasured_outbox: true,
        ..job_sample(None)
    };
    gate.observe_outbox_backlog(unmeasured, 300_000, 1_800_000)
        .expect("observe unmeasured work");
    let never_paused = gate.admit(&scope(), "checkout", instant()).await.is_ok();
    gate.observe_outbox_backlog(job_sample(Some(1_800_000)), 300_000, 1_800_000)
        .expect("observe critical backlog");

    // Act
    let young_beside_unmeasured = BacklogSample {
        outbox: "blob_upload",
        oldest_age_ms: Some(10_000),
        ..unmeasured
    };
    gate.observe_outbox_backlog(young_beside_unmeasured, 300_000, 1_800_000)
        .expect("observe a young item beside unmeasured work");
    let held = gate.admit(&scope(), "checkout", instant()).await;
    gate.observe_outbox_backlog(job_sample(None), 300_000, 1_800_000)
        .expect("observe a drained backlog");
    let released = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(never_paused);
    assert!(matches!(
        held,
        Err(CoreError::HostBacklogPressure {
            outbox: "job",
            oldest_pending_age_ms: 1_800_000,
            ..
        })
    ));
    assert!(released.is_ok());
}

#[tokio::test]
async fn backlog_pressure_pauses_new_starts_and_recovers_below_the_warning_age() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.observe_outbox_backlog(job_sample(Some(1_800_000)), 300_000, 1_800_000)
        .expect("observe critical backlog");

    // Act
    let rejected = gate.admit(&scope(), "checkout", instant()).await;
    gate.observe_outbox_backlog(job_sample(Some(900_000)), 300_000, 1_800_000)
        .expect("observe draining backlog");
    let still_rejected = gate.admit(&scope(), "checkout", instant()).await;
    gate.observe_outbox_backlog(job_sample(Some(299_000)), 300_000, 1_800_000)
        .expect("observe recovered backlog");
    let admitted = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(matches!(
        rejected,
        Err(CoreError::HostBacklogPressure {
            outbox: "job",
            oldest_pending_age_ms: 1_800_000,
            pause_admission_after_ms: 1_800_000,
        })
    ));
    assert!(matches!(
        still_rejected,
        Err(CoreError::HostBacklogPressure { .. })
    ));
    assert!(admitted.is_ok());
}

#[tokio::test]
async fn a_workflow_pause_does_not_block_another_workflow_in_its_scope() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        workflow("checkout"),
        "incident".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("pause accepted");

    // Act
    let paused = gate.admit(&scope(), "checkout", instant()).await;
    let other = gate.admit(&scope(), "inventory", instant()).await;

    // Assert
    assert!(matches!(paused, Err(CoreError::HostAdmissionPaused { .. })));
    assert!(other.is_ok());
}

#[tokio::test]
async fn a_tenant_pause_covers_workflows_in_that_scope() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        AdmissionSelector::Tenant(scope()),
        "tenant maintenance".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("pause accepted");

    // Act
    let result = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(matches!(result, Err(CoreError::HostAdmissionPaused { .. })));
}

#[tokio::test]
async fn an_organization_pause_covers_its_scopes_without_blocking_another_tenant() {
    // Arrange
    let gate = AdmissionGate::default();
    let first_scope = ProductScope::new("org-a", "orders", "production").expect("scope");
    let second_scope = ProductScope::new("org-a", "billing", "staging").expect("scope");
    let other_tenant_scope = ProductScope::new("org-b", "orders", "production").expect("scope");
    gate.pause(
        AdmissionSelector::Organization {
            organization_id: "org-a".into(),
        },
        "tenant maintenance".into(),
        None,
        Some(0),
        instant(),
    )
    .await
    .expect("tenant pause accepted");

    // Act
    let first = gate.admit(&first_scope, "checkout", instant()).await;
    let second = gate.admit(&second_scope, "invoice", instant()).await;
    let other_tenant = gate.admit(&other_tenant_scope, "checkout", instant()).await;

    // Assert
    assert!(matches!(first, Err(CoreError::HostAdmissionPaused { .. })));
    assert!(matches!(second, Err(CoreError::HostAdmissionPaused { .. })));
    assert!(other_tenant.is_ok());
}

#[tokio::test]
async fn resuming_a_workflow_preserves_a_tenant_pause() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        AdmissionSelector::Tenant(scope()),
        "tenant maintenance".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("tenant pause accepted");
    gate.pause(
        workflow("checkout"),
        "workflow incident".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("workflow pause accepted");

    // Act
    gate.resume(&workflow("checkout"), None, instant())
        .await
        .expect("workflow resumed");
    let result = gate.admit(&scope(), "checkout", instant()).await;

    // Assert
    assert!(matches!(result, Err(CoreError::HostAdmissionPaused { .. })));
}

#[tokio::test]
async fn a_stale_revision_is_rejected_without_changing_the_gate() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        workflow("checkout"),
        "incident".into(),
        None,
        Some(0),
        instant(),
    )
    .await
    .expect("pause accepted");

    // Act
    let result = gate.resume(&workflow("checkout"), Some(0), instant()).await;
    let current = gate
        .state(&workflow("checkout"), instant())
        .await
        .expect("state available");

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::AdminRevisionConflict {
            expected: 0,
            actual: 1
        })
    ));
    assert!(current.is_paused());
}

#[tokio::test]
async fn a_pause_with_the_same_selector_is_idempotent() {
    // Arrange
    let gate = AdmissionGate::default();
    let first = gate
        .pause(
            workflow("checkout"),
            "incident".into(),
            None,
            None,
            instant(),
        )
        .await
        .expect("first pause accepted");

    // Act
    let repeated = gate
        .pause(
            workflow("checkout"),
            "different request".into(),
            Some(Duration::from_secs(30)),
            None,
            instant() + ChronoDuration::seconds(5),
        )
        .await
        .expect("repeated pause accepted");

    // Assert
    assert_eq!(repeated, first);
}

#[tokio::test]
async fn paused_selector_reports_the_latest_global_revision() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        workflow("checkout"),
        "incident".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("first pause accepted");
    gate.pause(
        workflow("inventory"),
        "incident".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("second pause accepted");

    // Act
    let state = gate
        .state(&workflow("checkout"), instant())
        .await
        .expect("state available");

    // Assert
    assert_eq!(state.revision(), 2);
}

#[tokio::test]
async fn a_max_duration_reopens_the_selector_and_advances_its_revision() {
    // Arrange
    let gate = AdmissionGate::default();
    gate.pause(
        workflow("checkout"),
        "incident".into(),
        Some(Duration::from_secs(30)),
        None,
        instant(),
    )
    .await
    .expect("pause accepted");

    // Act
    let state = gate
        .state(
            &workflow("checkout"),
            instant() + ChronoDuration::seconds(30),
        )
        .await
        .expect("state available");
    let result = gate
        .admit(
            &scope(),
            "checkout",
            instant() + ChronoDuration::seconds(30),
        )
        .await;

    // Assert
    assert_eq!(state, AdmissionState::Open { revision: 2 });
    assert!(result.is_ok());
}

#[tokio::test]
async fn pausing_waits_for_starts_admitted_before_the_transition() {
    // Arrange
    let gate = AdmissionGate::default();
    let permit = gate
        .admit(&scope(), "checkout", instant())
        .await
        .expect("admitted");
    gate.pause(
        AdmissionSelector::Host,
        "maintenance".into(),
        None,
        None,
        instant(),
    )
    .await
    .expect("pause accepted");
    let waiting_gate = gate.clone();
    let wait = tokio::spawn(async move { waiting_gate.wait_for_admitted_starts().await });

    // Act
    TaskYieldNow().await;
    let waiting = !wait.is_finished();
    drop(permit);
    wait.await.expect("wait completed");

    // Assert
    assert!(waiting);
    assert_eq!(gate.inner.active_starts.load(Ordering::Acquire), 0);
}

#[test]
fn expiration_does_not_remove_pauses_when_revision_cannot_advance() {
    // Arrange
    let mut ledger = AdmissionLedger {
        revision: u64::MAX,
        host: Some(AdmissionPause {
            reason: "maintenance".into(),
            since: instant(),
            expires_at: Some(instant()),
            revision: u64::MAX,
        }),
        ..super::AdmissionLedger::default()
    };

    // Act
    let result = ledger.expire_all(instant());

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    assert!(ledger.host.is_some());
    assert_eq!(ledger.revision, u64::MAX);
}

#[test]
fn matching_expiration_checks_every_applicable_selector() {
    // Arrange
    let scope = scope();
    let mut ledger = AdmissionLedger {
        revision: 2,
        host: Some(AdmissionPause {
            reason: "maintenance".into(),
            since: instant(),
            expires_at: Some(instant()),
            revision: 1,
        }),
        ..super::AdmissionLedger::default()
    };
    ledger.insert(
        workflow("checkout"),
        AdmissionPause {
            reason: "incident".into(),
            since: instant(),
            expires_at: None,
            revision: 2,
        },
    );

    // Act
    let expired = ledger.has_expired_matching(&scope, "checkout", instant());

    // Assert
    assert!(expired);
}

#[tokio::test]
async fn paused_selector_storage_has_a_fixed_limit() {
    // Arrange
    let gate = AdmissionGate::default();
    for index in 0..MAX_ADMISSION_SELECTORS {
        gate.pause(
            workflow(&format!("workflow-{index}")),
            "incident".into(),
            None,
            None,
            instant(),
        )
        .await
        .expect("pause accepted within limit");
    }

    // Act
    let result = gate
        .pause(
            workflow("overflow"),
            "incident".into(),
            None,
            None,
            instant(),
        )
        .await;

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
}

#[tokio::test]
async fn a_durable_pause_is_restored_by_a_new_gate() {
    // Arrange
    let store = Arc::new(TestHostAdminStore::default());
    let first = AdmissionGate::with_store(Some(store.clone()));
    let paused = first
        .pause(
            AdmissionSelector::Host,
            "maintenance".into(),
            None,
            Some(0),
            instant(),
        )
        .await
        .expect("pause persisted");
    let restarted = AdmissionGate::with_store(Some(store));

    // Act
    let restored = restarted
        .state(&AdmissionSelector::Host, instant())
        .await
        .expect("persisted state restored");

    // Assert
    assert_eq!(restored, paused);
}

#[tokio::test]
async fn a_durable_organization_pause_restores_scope_isolation_after_restart() {
    // Arrange
    let store = Arc::new(TestHostAdminStore::default());
    let first = AdmissionGate::with_store(Some(store.clone()));
    let selector = AdmissionSelector::Organization {
        organization_id: "org-a".into(),
    };
    first
        .pause(
            selector.clone(),
            "tenant maintenance".into(),
            None,
            Some(0),
            instant(),
        )
        .await
        .expect("organization pause persisted");
    let restarted = AdmissionGate::with_store(Some(store));
    let first_scope = ProductScope::new("org-a", "orders", "production").expect("scope");
    let second_scope = ProductScope::new("org-a", "billing", "staging").expect("scope");
    let other_tenant_scope = ProductScope::new("org-b", "orders", "production").expect("scope");

    // Act
    let restored = restarted
        .state(&selector, instant())
        .await
        .expect("organization pause restored");
    let first_admission = restarted.admit(&first_scope, "checkout", instant()).await;
    let second_admission = restarted.admit(&second_scope, "invoice", instant()).await;
    let other_tenant_admission = restarted
        .admit(&other_tenant_scope, "checkout", instant())
        .await;

    // Assert
    assert!(matches!(restored, AdmissionState::Paused { .. }));
    assert_eq!(restored.revision(), 1);
    assert!(matches!(
        first_admission,
        Err(CoreError::HostAdmissionPaused { .. })
    ));
    assert!(matches!(
        second_admission,
        Err(CoreError::HostAdmissionPaused { .. })
    ));
    assert!(other_tenant_admission.is_ok());
}

#[tokio::test]
async fn an_admin_claim_requires_the_atomic_admission_store_path() {
    let gate = AdmissionGate::default();
    let claim = AdminCommandClaim {
        identity: AdminCommandIdentity {
            scope: AdminScope::Host,
            command_id: AdminCommandId::new("pause-admin").expect("command id"),
            fingerprint: RequestFingerprint::new(format!("sha256:{}", "a".repeat(64)))
                .expect("fingerprint"),
        },
        owner_id: "host-a".into(),
        fence: 1,
        expires_at: instant() + ChronoDuration::seconds(30),
        applied_revision: None,
    };

    let result = gate
        .pause_with_admin_command(
            AdmissionSelector::Host,
            "maintenance".into(),
            None,
            Some(0),
            instant(),
            Some(&claim),
        )
        .await;

    assert!(matches!(
        result,
        Err(CoreError::AdapterNotConfigured { .. })
    ));
    assert_eq!(
        gate.state(&AdmissionSelector::Host, instant())
            .await
            .expect("unchanged gate"),
        AdmissionState::Open { revision: 0 }
    );
}

#[derive(Default)]
struct TestHostAdminStore {
    admission: Mutex<Option<AdmissionSnapshot>>,
}

#[async_trait::async_trait]
impl HostAdminStorePort for TestHostAdminStore {
    async fn load_admission_snapshot(&self) -> Result<Option<AdmissionSnapshot>, CoreError> {
        Ok(self.admission.lock().await.clone())
    }

    async fn compare_and_set_admission_snapshot(
        &self,
        expected_revision: u64,
        snapshot: &AdmissionSnapshot,
    ) -> Result<(), CoreError> {
        let mut current = self.admission.lock().await;
        let actual_revision = current.as_ref().map_or(0, |state| state.revision);
        if expected_revision != actual_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: actual_revision,
            });
        }
        *current = Some(snapshot.clone());
        Ok(())
    }
}

proptest! {
    #[test]
    fn distinct_pause_commands_advance_the_global_revision(count in 1usize..32) {
        // Arrange
        let gate = AdmissionGate::default();
        let runtime = Builder::new_current_thread().build().expect("Tokio runtime");
        let mut revision = 0;

        // Act
        for index in 0..count {
            let state = runtime.block_on(gate.pause(
                    workflow(&format!("workflow-{index}")),
                    "maintenance".into(),
                    None,
                    Some(revision),
                    instant(),
                ))
                .expect("revision-matched pause accepted");
            revision = state.revision();
        }

        // Assert
        prop_assert_eq!(revision, u64::try_from(count).expect("count fits in u64"));
    }
}
