use std::sync::Arc;
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use serde_json::json;
use tokio::sync::{Mutex, Notify};
use tokio::time::timeout;

use crate::adapters::engine_membership::InMemoryEngineMembership;
use crate::contracts::configuration::ResolvedSecret;
use crate::contracts::ports::{
    EngineMembershipConfig, EngineMembershipState, HostAdminStoreConnectorKey, HostAdminStorePort,
    HostDrainDisposition, HostDrainOutcome, IdGenerator, JobConsumer, JobDelivery,
    ProfileResolution, RuntimeProfilePort,
};
use crate::core_runtime::execution::TestIdGen;
use crate::core_runtime::local::volatile::{
    VolatileClock, VolatileExecutionStore, VolatileJobQueue,
};
use crate::domain::context::{
    NodeContext, ProfileScope, ProfileSelector, RuntimeProfileBinding, RuntimeProfileRef,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::{AdmissionSelector, AdmissionSnapshot};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::WorkflowStatus;
use crate::engine_core::host::HostDiagnosticCode;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::product::{FlektorRuntime, WorkflowSource};
use crate::engine_core::internal::StartOptions;

use super::mapping_document;

fn durable_runtime(
    queue: &Arc<VolatileJobQueue>,
    store: &Arc<VolatileExecutionStore>,
    clock: &Arc<VolatileClock>,
    membership: &Arc<InMemoryEngineMembership>,
    id_generator: &Arc<TestIdGen>,
) -> FlektorRuntime {
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store.clone())
        .clock(clock.clone())
        .engine_membership_port(membership.clone())
        .id_generator(id_generator.clone())
        .builtins_all()
        .build()
        .expect("durable Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("register workflow");
    runtime
}

fn runtime_without_membership(
    queue: &Arc<VolatileJobQueue>,
    store: &Arc<VolatileExecutionStore>,
    clock: &Arc<VolatileClock>,
    id_generator: &Arc<TestIdGen>,
) -> FlektorRuntime {
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store.clone())
        .clock(clock.clone())
        .id_generator(id_generator.clone())
        .builtins_all()
        .build()
        .expect("Host without membership");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("register workflow");
    runtime
}

async fn wait_for_membership(runtime: &FlektorRuntime, expected: EngineMembershipState) {
    timeout(Duration::from_secs(2), async {
        loop {
            let status = runtime.read_handle().host_status().await;
            if status.is_ok_and(|status| status.membership.state == Some(expected.clone())) {
                return;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("Host reaches requested membership state");
}

struct BrokenConsumer;

#[async_trait]
impl JobConsumer for BrokenConsumer {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        _limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        Err(CoreError::Queue {
            reason: "consumer failed".into(),
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_host_whose_worker_failed_is_not_ready() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let membership = Arc::new(
        InMemoryEngineMembership::new(
            Arc::new(VolatileClock::default()),
            EngineMembershipConfig::default(),
        )
        .expect("membership authority"),
    );
    let host = HostBuilder::new()
        .queue(queue.clone(), Arc::new(BrokenConsumer))
        .store(VolatileExecutionStore::new(Some(queue)))
        .engine_membership_port(membership)
        .builtins_all()
        .build()
        .expect("Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");

    // Act
    runtime.serve().expect("serve Host");
    let readiness = timeout(Duration::from_secs(2), async {
        loop {
            let readiness = runtime.read_handle().readiness().await;
            let failed = readiness.diagnostics.iter().any(|diagnostic| {
                diagnostic.code == HostDiagnosticCode::UnhealthyResource
                    && diagnostic.selector == "worker"
            });
            if failed {
                return readiness;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("a Host that processes no jobs leaves readiness");

    // Assert
    assert!(!readiness.ready);
}

#[tokio::test(flavor = "current_thread")]
async fn cluster_membership_status_aggregates_authority_members_for_the_cluster() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let id_generator = Arc::new(TestIdGen::default());
    let mut first = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    let mut second = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    first.serve().expect("serve first Host");
    second.serve().expect("serve second Host");
    wait_for_membership(&first, EngineMembershipState::Active).await;
    wait_for_membership(&second, EngineMembershipState::Active).await;

    // Act
    let status = first.read_handle().cluster_membership_status().await;

    // Assert
    assert!(status.available);
    assert_eq!(status.active_hosts, 2);
    assert_eq!(status.starting_hosts, 0);
    assert_eq!(status.draining_hosts, 0);
    assert_eq!(status.terminated_hosts, 0);
    assert_eq!(status.stale_hosts, 0);
    assert!(
        status
            .self_owner_fingerprint
            .as_deref()
            .is_some_and(|fingerprint| fingerprint.starts_with("sha256:"))
    );
    assert_eq!(status.self_state.as_deref(), Some("active"));
    assert!(status.self_epoch.is_some());
    assert!(status.stale_claims_recent.is_some());
    assert!(!status.hosts_truncated);

    first
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown first Host");
    second
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown second Host");
}

#[tokio::test(flavor = "current_thread")]
async fn ready_replacement_recovers_work_before_the_old_host_terminates() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let id_generator = Arc::new(TestIdGen::default());
    let mut old = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    let mut replacement = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    old.serve().expect("serve old Host");
    wait_for_membership(&old, EngineMembershipState::Active).await;
    let mut unavailable = runtime_without_membership(&queue, &store, &clock, &id_generator);
    assert!(unavailable.serve().is_err());
    assert_eq!(
        unavailable.host().lifecycle_state(),
        HostLifecycleState::Built
    );
    wait_for_membership(&old, EngineMembershipState::Active).await;
    let started = old
        .start_durable("facade-test", json!({"event": true}), json!({}))
        .await
        .expect("old Host keeps admitting work");

    replacement.serve().expect("serve replacement Host");
    wait_for_membership(&replacement, EngineMembershipState::Active).await;
    let execution = started.execution.expect("execution reference");

    // Act
    old.drain(Duration::from_secs(2), "rolling replacement", None)
        .await
        .expect("drain old Host");
    let completed = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(view) = replacement
                .read_handle()
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status == WorkflowStatus::Succeeded
            {
                return view;
            }
            TaskYieldNow().await;
        }
    })
    .await
    .expect("replacement completes the durable execution");
    wait_for_membership(&old, EngineMembershipState::Terminated).await;

    // Assert
    assert_eq!(old.host().lifecycle_state(), HostLifecycleState::Shutdown);
    assert_eq!(completed.execution, execution);
    assert_eq!(store.active_claim_count(), 0);
    assert_eq!(
        replacement
            .read_handle()
            .list_executions(None, &[], 16)
            .await
            .expect("list durable executions")
            .len(),
        1
    );
    replacement
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown replacement Host");
    unavailable
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown unavailable Host");
}

#[tokio::test(flavor = "current_thread")]
async fn volatile_admission_pause_reopens_after_durable_runtime_recreation() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let id_generator = Arc::new(TestIdGen::default());
    let mut first = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    first.serve().expect("serve first Host");
    wait_for_membership(&first, EngineMembershipState::Active).await;
    let paused = first
        .pause_admission(AdmissionSelector::Host, "maintenance", None, Some(0))
        .await
        .expect("pause first Host");
    assert!(paused.is_paused());

    // Act
    first
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shutdown first Host");
    let mut replacement = durable_runtime(&queue, &store, &clock, &membership, &id_generator);
    replacement.serve().expect("serve replacement Host");
    wait_for_membership(&replacement, EngineMembershipState::Active).await;
    let admission = replacement
        .admission_state(&AdmissionSelector::Host)
        .await
        .expect("replacement admission state");

    // Assert
    assert!(!admission.is_paused());
    replacement
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shutdown replacement Host");
}

#[tokio::test(flavor = "current_thread")]
async fn durable_gate_stays_paused_after_runtime_recreation_with_admin_authority() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let id_generator = Arc::new(TestIdGen::default());
    let admin_store = Arc::new(TestHostAdminStore::default());
    let mut first = durable_runtime_with_admin_store(
        &queue,
        &store,
        &clock,
        &membership,
        id_generator.clone() as Arc<dyn IdGenerator>,
        admin_store.clone(),
    );
    first.serve().expect("serve first Host");
    wait_for_membership(&first, EngineMembershipState::Active).await;
    let paused = first
        .pause_admission(AdmissionSelector::Host, "maintenance", None, Some(0))
        .await
        .expect("pause first Host");

    // Act
    first
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shutdown first Host");
    let last_drain = admin_store
        .last_drain
        .lock()
        .await
        .clone()
        .expect("persisted graceful drain outcome");
    assert_eq!(last_drain.outcome, HostDrainDisposition::Completed);
    assert_eq!(last_drain.pending, 0);
    assert_eq!(last_drain.aborted, 0);
    let mut replacement = durable_runtime_with_admin_store(
        &queue,
        &store,
        &clock,
        &membership,
        id_generator.clone() as Arc<dyn IdGenerator>,
        admin_store.clone(),
    );
    replacement.serve().expect("serve replacement Host");
    wait_for_membership(&replacement, EngineMembershipState::Active).await;
    let admission = replacement
        .admission_state(&AdmissionSelector::Host)
        .await
        .expect("restored admission state");

    // Assert
    assert!(paused.is_paused());
    assert!(admission.is_paused());
    replacement
        .shutdown(Duration::from_secs(2))
        .await
        .expect("shutdown replacement Host");
}

#[tokio::test(flavor = "current_thread")]
async fn forced_drain_outcome_is_kept_by_the_admin_store_for_a_replacement_host() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let membership = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership authority"),
    );
    let id_generator = Arc::new(TestIdGen::default());
    let admin_store = Arc::new(TestHostAdminStore::default());
    let profile = Arc::new(BlockingRuntimeProfilePort::default());
    let profile_port: Arc<dyn RuntimeProfilePort> = profile.clone();
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store.clone())
        .clock(clock.clone())
        .engine_membership_port(membership.clone())
        .id_generator(id_generator.clone())
        .connector_port::<HostAdminStoreConnectorKey>(admin_store.clone())
        .profile("blocked-profile", None, None, Default::default())
        .port("runtime_profile", profile_port)
        .expect("runtime profile port")
        .builtins_all()
        .build()
        .expect("durable Host with blocked profile provider");
    let mut first = FlektorRuntime::from_host(host).expect("runtime");
    let mut workflow = mapping_document();
    workflow.workflow.runtime_profile = Some(ProfileSelector::new("blocked-profile"));
    first
        .register(WorkflowSource::Document(workflow))
        .expect("register blocked-profile workflow");
    first.serve().expect("serve first Host");
    wait_for_membership(&first, EngineMembershipState::Active).await;
    let start_handle = first.read_handle();
    let start_task = tokio::spawn(async move {
        start_handle
            .start_durable_versioned_with_options(
                "facade-test",
                "1.0.0",
                json!({}),
                json!({}),
                StartOptions::default(),
            )
            .await
    });
    TimeTimeout(Duration::from_secs(2), profile.entered.notified())
        .await
        .expect("workflow start reached the blocked profile provider");

    // Act
    let drain = TimeTimeout(
        Duration::from_secs(2),
        first.drain(Duration::ZERO, "forced test drain", None),
    )
    .await
    .expect("forced drain completes");
    assert!(drain.is_err());
    let last_drain = admin_store
        .last_drain
        .lock()
        .await
        .clone()
        .expect("persisted forced drain outcome");
    assert_eq!(last_drain.outcome, HostDrainDisposition::Forced);
    assert_eq!(last_drain.deadline_ms, 0);
    assert!(last_drain.finished_at.timestamp() > 0);
    profile.release.notify_one();
    let _ = TimeTimeout(Duration::from_secs(2), start_task)
        .await
        .expect("release admitted workflow start")
        .expect("workflow start task joins");
    let mut replacement = durable_runtime_with_admin_store(
        &queue,
        &store,
        &clock,
        &membership,
        id_generator.clone() as Arc<dyn IdGenerator>,
        admin_store.clone(),
    );
    replacement.serve().expect("serve replacement Host");
    wait_for_membership(&replacement, EngineMembershipState::Active).await;

    // Assert
    assert_eq!(
        admin_store
            .load_last_drain_outcome()
            .await
            .expect("load last drain")
            .expect("last drain after replacement")
            .outcome,
        HostDrainDisposition::Forced
    );
    replacement
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown replacement Host");
}

fn durable_runtime_with_admin_store(
    queue: &Arc<VolatileJobQueue>,
    store: &Arc<VolatileExecutionStore>,
    clock: &Arc<VolatileClock>,
    membership: &Arc<InMemoryEngineMembership>,
    id_generator: Arc<dyn IdGenerator>,
    admin_store: Arc<TestHostAdminStore>,
) -> FlektorRuntime {
    let host = HostBuilder::new()
        .queue(queue.clone(), queue.clone())
        .store(store.clone())
        .clock(clock.clone())
        .engine_membership_port(membership.clone())
        .id_generator(id_generator)
        .connector_port::<HostAdminStoreConnectorKey>(admin_store)
        .builtins_all()
        .build()
        .expect("durable Host with admin authority");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    runtime
        .register(WorkflowSource::Document(mapping_document()))
        .expect("register workflow");
    runtime
}

#[derive(Default)]
struct BlockingRuntimeProfilePort {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl RuntimeProfilePort for BlockingRuntimeProfilePort {
    async fn resolve(
        &self,
        _context: &NodeContext,
        request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError> {
        self.entered.notify_one();
        self.release.notified().await;
        let profile_id = request.selector.profile_id.clone();
        Ok(RuntimeProfileBinding {
            requested: request.selector,
            effective: RuntimeProfileRef {
                profile_id,
                version: 1,
                scope: ProfileScope::new(request.tenant, Some(request.namespace)),
                fingerprint: "sha256:blocked-profile".into(),
            },
            config_fingerprint: "sha256:blocked-config".into(),
            resolved_at: chrono::Utc::now(),
            ..RuntimeProfileBinding::default()
        })
    }

    async fn config(
        &self,
        _context: &NodeContext,
        _effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError> {
        Ok(Default::default())
    }

    async fn open_secrets(
        &self,
        _context: &NodeContext,
        _binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError> {
        Ok(Vec::new())
    }
}

#[derive(Default)]
struct TestHostAdminStore {
    admission: Mutex<Option<AdmissionSnapshot>>,
    last_drain: Mutex<Option<HostDrainOutcome>>,
}

#[async_trait]
impl HostAdminStorePort for TestHostAdminStore {
    async fn load_admission_snapshot(&self) -> Result<Option<AdmissionSnapshot>, CoreError> {
        Ok(self.admission.lock().await.clone())
    }

    async fn compare_and_set_admission_snapshot(
        &self,
        expected_revision: u64,
        snapshot: &AdmissionSnapshot,
    ) -> Result<(), CoreError> {
        let mut admission = self.admission.lock().await;
        let actual_revision = admission.as_ref().map_or(0, |state| state.revision);
        if actual_revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: expected_revision,
                actual: actual_revision,
            });
        }
        *admission = Some(snapshot.clone());
        Ok(())
    }

    async fn load_last_drain_outcome(&self) -> Result<Option<HostDrainOutcome>, CoreError> {
        Ok(self.last_drain.lock().await.clone())
    }

    async fn record_last_drain_outcome(&self, outcome: &HostDrainOutcome) -> Result<(), CoreError> {
        *self.last_drain.lock().await = Some(outcome.clone());
        Ok(())
    }
}
