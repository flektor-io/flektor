//! Deterministic fault barriers used by runtime tests and the optional SDK `testing` feature.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use crate::contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactRef, ArtifactStorePort, ArtifactStream,
    ArtifactWriteHandle, ArtifactWriteMetadata, BlobInput, BlobRef, BlobStorePort, Effects,
    ExecutionStore, FlowControlAdmission, FlowControlAdmissionRequest, FlowControlLease,
    FlowControlStorePort, PurgeReport, PurgeScope, TransitionCommit, TransitionDelta,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::error::Error as ErrorError;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, Thread};
use std::time::Duration as TimeDuration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
/// Runtime operation boundary at which a test fault can be injected.
pub enum FaultBarrier {
    /// Immediately before writing an artifact to external storage.
    BeforeOffload,
    /// Immediately after writing an artifact to external storage.
    AfterOffload,
    /// Immediately before committing a transition delta.
    BeforeCommitDelta,
    /// Immediately after committing a transition delta.
    AfterCommitDelta,
    /// Immediately before promoting staged artifacts.
    BeforePromote,
    /// Immediately after promoting staged artifacts.
    AfterPromote,
    /// Immediately before releasing flow-control capacity.
    BeforeReleaseFlowControl,
    /// Immediately after releasing flow-control capacity.
    AfterReleaseFlowControl,
    /// Immediately before purging execution data.
    BeforeExecutionPurge,
    /// Immediately after purging execution data.
    AfterExecutionPurge,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
/// Selects whether an armed test barrier returns an error or parks its current thread.
pub enum FaultAction {
    /// Return an error from the operation that reaches the barrier.
    #[default]
    Error,
    /// Parks the thread that hits the barrier until [`FaultInjector::release_parked`] or
    /// [`FaultInjector::clear`] runs. A bare `Thread::unpark` does not release it. Arming a `Park`
    /// barrier again closes the release, so arm the next `Park` only after every released thread
    /// has left its barrier; a released thread that has not yet observed the release parks again
    /// and needs another `release_parked` call.
    Park,
}

/// Receives an armed barrier immediately before its thread is parked.
pub trait FaultParkObserver: Send + Sync {
    /// Notifies the observer immediately before the current thread parks.
    fn reached(&self, barrier: FaultBarrier);
}

impl FaultBarrier {
    /// All barrier points in their canonical enumeration order.
    pub const ALL: [Self; 10] = [
        Self::BeforeOffload,
        Self::AfterOffload,
        Self::BeforeCommitDelta,
        Self::AfterCommitDelta,
        Self::BeforePromote,
        Self::AfterPromote,
        Self::BeforeReleaseFlowControl,
        Self::AfterReleaseFlowControl,
        Self::BeforeExecutionPurge,
        Self::AfterExecutionPurge,
    ];

    /// Returns the stable snake-case identifier for this barrier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeOffload => "before_offload",
            Self::AfterOffload => "after_offload",
            Self::BeforeCommitDelta => "before_commit_delta",
            Self::AfterCommitDelta => "after_commit_delta",
            Self::BeforePromote => "before_promote",
            Self::AfterPromote => "after_promote",
            Self::BeforeReleaseFlowControl => "before_release_flow_control",
            Self::AfterReleaseFlowControl => "after_release_flow_control",
            Self::BeforeExecutionPurge => "before_execution_purge",
            Self::AfterExecutionPurge => "after_execution_purge",
        }
    }

    /// Parses a stable barrier identifier.
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|barrier| barrier.as_str() == value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Error identifying the barrier that injected a failure.
pub struct FaultInjectionError {
    barrier: FaultBarrier,
}

impl FaultInjectionError {
    /// Returns the barrier that produced this error.
    pub const fn barrier(&self) -> FaultBarrier {
        self.barrier
    }
}

impl fmt::Display for FaultInjectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "fault injected at {}", self.barrier.as_str())
    }
}

impl ErrorError for FaultInjectionError {}

#[derive(Clone, Default)]
/// Arms deterministic fault barriers for runtime integration tests.
pub struct FaultInjector {
    armed: Arc<Mutex<BTreeMap<FaultBarrier, ArmedFault>>>,
    park_observer: Option<Arc<dyn FaultParkObserver>>,
    parked: Arc<Mutex<Vec<Thread>>>,
    released: Arc<AtomicBool>,
}

#[derive(Clone, Copy)]
struct ArmedFault {
    remaining: usize,
    action: FaultAction,
}

impl FaultInjector {
    /// Registers a callback used by process-level tests to detect a parked barrier.
    pub fn with_park_observer(mut self, observer: Arc<dyn FaultParkObserver>) -> Self {
        self.park_observer = Some(observer);
        self
    }

    /// Arms the barrier to fail the next time it is reached.
    pub fn arm_once(&self, barrier: FaultBarrier) {
        self.arm(barrier, 1);
    }

    /// Arms the barrier to fail the requested number of times.
    pub fn arm(&self, barrier: FaultBarrier, occurrences: usize) {
        self.arm_with_action(barrier, occurrences, FaultAction::Error);
    }

    /// Arms the barrier to apply an action once.
    pub fn arm_once_with_action(&self, barrier: FaultBarrier, action: FaultAction) {
        self.arm_with_action(barrier, 1, action);
    }

    /// Arms the barrier to apply an action a fixed number of times.
    pub fn arm_with_action(&self, barrier: FaultBarrier, occurrences: usize, action: FaultAction) {
        if occurrences == 0 {
            return;
        }
        if action == FaultAction::Park {
            self.released.store(false, Ordering::Release);
        }
        self.armed.lock().expect("fault injector lock").insert(
            barrier,
            ArmedFault {
                remaining: occurrences,
                action,
            },
        );
    }

    /// Arms each barrier in sequence to fail once when reached.
    pub fn arm_sequence(&self, barriers: impl IntoIterator<Item = FaultBarrier>) {
        for barrier in barriers {
            self.arm_once(barrier);
        }
    }

    /// Releases every thread held by any `Park` barrier and lets later `Park` hits pass until the
    /// next `Park` arming. Only this call and [`Self::clear`] release a parked thread; a spurious
    /// wakeup or a bare `Thread::unpark` does not.
    pub fn release_parked(&self) {
        self.released.store(true, Ordering::Release);
        for thread in self.parked.lock().expect("fault injector lock").drain(..) {
            thread.unpark();
        }
    }

    /// Disarms every barrier and releases every parked thread, so no thread stays parked after a
    /// test clears the injector.
    pub fn clear(&self) {
        self.armed.lock().expect("fault injector lock").clear();
        self.release_parked();
    }

    /// Triggers the selected barrier or returns immediately when it is not armed.
    pub fn hit(&self, barrier: FaultBarrier) -> Result<(), FaultInjectionError> {
        let mut armed = self.armed.lock().expect("fault injector lock");
        let Some(fault) = armed.get_mut(&barrier) else {
            return Ok(());
        };
        let action = fault.action;
        if fault.remaining == 1 {
            armed.remove(&barrier);
        } else {
            fault.remaining -= 1;
        }
        drop(armed);

        match action {
            FaultAction::Error => Err(FaultInjectionError { barrier }),
            FaultAction::Park => {
                if let Some(observer) = &self.park_observer {
                    observer.reached(barrier);
                }
                self.parked
                    .lock()
                    .expect("fault injector lock")
                    .push(thread::current());
                while !self.released.load(Ordering::Acquire) {
                    thread::park();
                }
                Ok(())
            }
        }
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Consume the typed injection error while converting it to the runtime store boundary"
)]
fn injected_error(error: FaultInjectionError) -> CoreError {
    CoreError::Store {
        reason: error.to_string(),
    }
}

/// Wraps a blob store with faults before and after artifact offload.
pub struct FaultyBlobStore {
    inner: Arc<dyn BlobStorePort>,
    injector: FaultInjector,
}

impl FaultyBlobStore {
    /// Creates a fault-injecting wrapper around a blob store.
    pub fn new(inner: Arc<dyn BlobStorePort>, injector: FaultInjector) -> Arc<Self> {
        Arc::new(Self { inner, injector })
    }
}

#[async_trait]
impl BlobStorePort for FaultyBlobStore {
    async fn put_if_absent(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        self.injector
            .hit(FaultBarrier::BeforeOffload)
            .map_err(injected_error)?;
        let result = self.inner.put_if_absent(context, blob).await?;
        self.injector
            .hit(FaultBarrier::AfterOffload)
            .map_err(injected_error)?;
        Ok(result)
    }

    async fn get(&self, context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        self.inner.get(context, reference).await
    }

    async fn delete(&self, context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError> {
        self.inner.delete(context, reference).await
    }

    async fn sweep_unreferenced(
        &self,
        context: &NodeContext,
        live_hashes: &CollectionsBTreeSet<String>,
        minimum_age: TimeDuration,
    ) -> Result<usize, CoreError> {
        self.inner
            .sweep_unreferenced(context, live_hashes, minimum_age)
            .await
    }
}

/// Wraps a flow-control store with release-boundary faults.
pub struct FaultyFlowControlStore {
    inner: Arc<dyn FlowControlStorePort>,
    injector: FaultInjector,
}

impl FaultyFlowControlStore {
    /// Creates a fault-injecting wrapper around a flow-control store.
    pub fn new(inner: Arc<dyn FlowControlStorePort>, injector: FaultInjector) -> Arc<Self> {
        Arc::new(Self { inner, injector })
    }
}

#[async_trait]
impl FlowControlStorePort for FaultyFlowControlStore {
    async fn admit(
        &self,
        context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError> {
        self.inner.admit(context, request).await
    }

    async fn release(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        self.inner.release(context, lease).await
    }

    async fn confirm(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        self.inner.confirm(context, lease).await
    }

    async fn release_execution(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
    ) -> Result<(), CoreError> {
        self.injector
            .hit(FaultBarrier::BeforeReleaseFlowControl)
            .map_err(injected_error)?;
        self.inner.release_execution(context, execution).await?;
        self.injector
            .hit(FaultBarrier::AfterReleaseFlowControl)
            .map_err(injected_error)?;
        Ok(())
    }

    async fn flush_debounce(
        &self,
        context: &NodeContext,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        self.inner.flush_debounce(context, token, now).await
    }
}

/// Wraps an artifact store with faults around offload and promotion.
pub struct FaultyArtifactStore {
    inner: Arc<dyn ArtifactStorePort>,
    injector: FaultInjector,
}

impl FaultyArtifactStore {
    /// Creates a fault-injecting wrapper around an artifact store.
    pub fn new(inner: Arc<dyn ArtifactStorePort>, injector: FaultInjector) -> Arc<Self> {
        Arc::new(Self { inner, injector })
    }
}

#[async_trait]
impl ArtifactStorePort for FaultyArtifactStore {
    async fn begin_write(
        &self,
        context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        self.inner.begin_write(context, metadata).await
    }

    async fn write_part(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        self.inner.write_part(context, handle, bytes).await
    }

    async fn finish_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        self.inner.finish_write(context, handle, manifest).await
    }

    async fn cancel_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        self.inner.cancel_write(context, handle).await
    }

    async fn open_read(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        self.inner.open_read(context, reference).await
    }

    async fn describe(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        self.inner.describe(context, reference).await
    }

    async fn pin(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        self.inner.pin(context, reference, owner).await
    }

    async fn release(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        self.inner.release(context, reference, owner).await
    }

    async fn promote_pin(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        write_owner: ArtifactOwner,
        execution_owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        self.injector
            .hit(FaultBarrier::BeforePromote)
            .map_err(injected_error)?;
        self.inner
            .promote_pin(context, reference, write_owner, execution_owner)
            .await?;
        self.injector
            .hit(FaultBarrier::AfterPromote)
            .map_err(injected_error)?;
        Ok(())
    }

    async fn collect_garbage(&self, context: &NodeContext, now: &str) -> Result<usize, CoreError> {
        self.inner.collect_garbage(context, now).await
    }
}

/// Injects commit-delta and execution-purge faults around an execution-store implementation.
/// Wraps an execution store with commit and purge boundary faults.
pub struct FaultyExecutionStore {
    inner: Arc<dyn ExecutionStore>,
    injector: FaultInjector,
}

impl FaultyExecutionStore {
    /// Creates a fault-injecting wrapper around an execution store.
    pub fn new(inner: Arc<dyn ExecutionStore>, injector: FaultInjector) -> Arc<Self> {
        Arc::new(Self { inner, injector })
    }

    /// Injects the matching barriers around the inner store's commit-delta operation.
    pub async fn commit_delta(
        &self,
        context: &NodeContext,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        self.injector
            .hit(FaultBarrier::BeforeCommitDelta)
            .map_err(injected_error)?;
        let commit = self.inner.commit_delta(context, delta, effects).await?;
        self.injector
            .hit(FaultBarrier::AfterCommitDelta)
            .map_err(injected_error)?;
        Ok(commit)
    }

    /// Injects the matching barriers around the inner store's execution-purge operation.
    pub async fn purge_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        scope: PurgeScope,
    ) -> Result<PurgeReport, CoreError> {
        self.injector
            .hit(FaultBarrier::BeforeExecutionPurge)
            .map_err(injected_error)?;
        let report = self
            .inner
            .purge_execution(context, execution, scope)
            .await?;
        self.injector
            .hit(FaultBarrier::AfterExecutionPurge)
            .map_err(injected_error)?;
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::FaultParkObserver;
    use crate::contracts::ports::{
        BlobInput, BlobStorePort, Effects, ExecutionJournalStore, ExecutionStore,
        FlowControlAdmission, FlowControlAdmissionRequest, FlowControlLease, FlowControlStorePort,
        PurgeScope, RemoteOperatorPort, RemoteOperatorRequest, TransitionDelta,
    };
    use crate::domain::context::{ExecutionRef, NodeContext};
    use crate::domain::error::CoreError;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use crate::domain::utils::JsonMap;
    use crate::local::fault_injection::{
        FaultAction, FaultBarrier, FaultInjector, FaultyBlobStore, FaultyExecutionStore,
        FaultyFlowControlStore,
    };
    use crate::local::volatile::{VolatileBlobStore, VolatileExecutionStore};
    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;
    use tokio::task::yield_now as TaskYieldNow;

    struct RecordingFaultParkObserver {
        sender: mpsc::Sender<FaultBarrier>,
    }

    #[derive(Default)]
    struct EffectLedgerProvider {
        attempts: AtomicUsize,
        effects: Mutex<BTreeMap<String, JsonMap>>,
    }

    impl EffectLedgerProvider {
        fn request() -> RemoteOperatorRequest {
            RemoteOperatorRequest {
                endpoint: "test://ledger".into(),
                kind: "ledger.write".into(),
                version: 1,
                token: None,
                execution_id: "fault-test".into(),
                run_id: "run-0".into(),
                invocation_id: "inv-effect".into(),
                node_id: "write-effect".into(),
                attempt: 1,
                idempotency_key: "effect:fault-test:write-effect".into(),
                input: JsonMap::default(),
                context: Value::Null,
            }
        }

        fn attempt_count(&self) -> usize {
            self.attempts.load(Ordering::Relaxed)
        }

        fn effect_count(&self) -> usize {
            self.effects.lock().expect("effect ledger").len()
        }
    }

    #[async_trait]
    impl RemoteOperatorPort for EffectLedgerProvider {
        async fn execute(
            &self,
            _context: &NodeContext,
            request: RemoteOperatorRequest,
        ) -> Result<JsonMap, CoreError> {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            let key = request.idempotency_key;
            let mut effects = self.effects.lock().expect("effect ledger");
            let result = effects.entry(key.clone()).or_insert_with(|| {
                let mut result = JsonMap::default();
                result.insert("effectId".into(), Value::String(key));
                result
            });
            Ok(result.clone())
        }
    }

    struct EffectCommitScenario {
        provider: Arc<EffectLedgerProvider>,
        inner: Arc<VolatileExecutionStore>,
        store: Arc<FaultyExecutionStore>,
        context: NodeContext,
        view: ExecutionView,
    }

    impl EffectCommitScenario {
        fn new(barrier: FaultBarrier) -> Self {
            let inner = VolatileExecutionStore::new(None);
            let view = view();
            inner
                .restore_view(view.clone())
                .expect("restore initial view");
            let injector = FaultInjector::default();
            injector.arm_once(barrier);
            let store =
                FaultyExecutionStore::new(Arc::clone(&inner) as Arc<dyn ExecutionStore>, injector);
            Self {
                provider: Arc::new(EffectLedgerProvider::default()),
                inner,
                store,
                context: NodeContext::new(),
                view,
            }
        }

        async fn execute_effect(&self) -> JsonMap {
            self.provider
                .execute(&self.context, EffectLedgerProvider::request())
                .await
                .expect("provider effect")
        }

        async fn commit(&self) -> Result<(), CoreError> {
            self.store
                .commit_delta(&self.context, delta(&self.view), Effects::default())
                .await
                .map(|_| ())
        }

        async fn persisted_revision(&self) -> i64 {
            self.inner
                .load(&self.context, &self.view.execution)
                .await
                .expect("load execution")
                .expect("persisted execution")
                .revision
        }
    }

    impl FaultParkObserver for RecordingFaultParkObserver {
        fn reached(&self, barrier: FaultBarrier) {
            self.sender.send(barrier).expect("send observed barrier");
        }
    }

    struct RecordingFlowControlStore {
        releases: Arc<AtomicU64>,
    }

    #[async_trait]
    impl FlowControlStorePort for RecordingFlowControlStore {
        async fn admit(
            &self,
            _context: &NodeContext,
            _request: FlowControlAdmissionRequest,
        ) -> Result<FlowControlAdmission, CoreError> {
            Err(CoreError::Message {
                message: "admission is not used by this test".into(),
            })
        }

        async fn release(
            &self,
            _context: &NodeContext,
            _lease: FlowControlLease,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn confirm(
            &self,
            _context: &NodeContext,
            _lease: FlowControlLease,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn release_execution(
            &self,
            _context: &NodeContext,
            _execution: ExecutionRef,
        ) -> Result<(), CoreError> {
            self.releases.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn flush_debounce(
            &self,
            _context: &NodeContext,
            _token: &str,
            _now: DateTime<Utc>,
        ) -> Result<Option<FlowControlAdmission>, CoreError> {
            Ok(None)
        }
    }

    #[test]
    fn every_commit_barrier_is_scriptable_and_one_shot() {
        // Arrange
        let injector = FaultInjector::default();
        injector.arm_sequence(FaultBarrier::ALL);

        // Act
        let results = FaultBarrier::ALL.map(|barrier| injector.hit(barrier));

        // Assert
        for (barrier, result) in FaultBarrier::ALL.into_iter().zip(results) {
            assert_eq!(result.unwrap_err().barrier(), barrier);
            assert!(injector.hit(barrier).is_ok());
        }
    }

    #[test]
    fn armed_error_action_preserves_the_barrier_identity() {
        // Arrange
        let injector = FaultInjector::default();
        injector.arm_once_with_action(FaultBarrier::AfterCommitDelta, FaultAction::Error);

        // Act
        let result = injector.hit(FaultBarrier::AfterCommitDelta);

        // Assert
        assert_eq!(
            result.expect_err("armed error action must fail").barrier(),
            FaultBarrier::AfterCommitDelta
        );
    }

    #[test]
    fn park_action_notifies_observer_before_parking() {
        // Arrange
        let (sender, receiver) = mpsc::channel();
        let observer = Arc::new(RecordingFaultParkObserver { sender });
        let injector = FaultInjector::default().with_park_observer(observer);
        injector.arm_once_with_action(FaultBarrier::AfterCommitDelta, FaultAction::Park);
        let held = injector.clone();
        let worker = thread::spawn(move || held.hit(FaultBarrier::AfterCommitDelta));

        // Act
        let reached = receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("observer receives the barrier");
        injector.release_parked();
        let result = worker.join().expect("fault worker");

        // Assert
        assert_eq!(reached, FaultBarrier::AfterCommitDelta);
        assert!(result.is_ok());
    }

    #[test]
    fn clear_releases_a_parked_thread_and_disarms_its_barrier() {
        // Arrange
        let (sender, receiver) = mpsc::channel();
        let observer = Arc::new(RecordingFaultParkObserver { sender });
        let injector = FaultInjector::default().with_park_observer(observer);
        injector.arm_with_action(FaultBarrier::AfterCommitDelta, 2, FaultAction::Park);
        let held = injector.clone();
        let (finished, outcome) = mpsc::channel();
        thread::spawn(move || {
            let _ = finished.send(held.hit(FaultBarrier::AfterCommitDelta));
        });
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("observer receives the barrier");

        // Act
        injector.clear();
        let result = outcome
            .recv_timeout(Duration::from_secs(2))
            .expect("clear releases the parked thread");
        let after_clear = injector.hit(FaultBarrier::AfterCommitDelta);

        // Assert
        assert!(result.is_ok());
        assert!(after_clear.is_ok());
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn blob_proxy_injects_before_and_after_offload() {
        // Arrange
        let inner = VolatileBlobStore::new();
        let injector = FaultInjector::default();
        let store = FaultyBlobStore::new(
            Arc::clone(&inner) as Arc<dyn BlobStorePort>,
            injector.clone(),
        );
        let context = NodeContext::new();
        injector.arm_once(FaultBarrier::BeforeOffload);

        // Act
        let before = store
            .put_if_absent(&context, BlobInput::json(vec![1]))
            .await;
        injector.arm_once(FaultBarrier::AfterOffload);
        let after = store
            .put_if_absent(&context, BlobInput::json(vec![2]))
            .await;

        // Assert
        assert!(before.is_err());
        assert!(after.is_err());
        assert_eq!(inner.len(), 1);
    }

    #[tokio::test]
    async fn flow_control_proxy_injects_before_and_after_release() {
        // Arrange
        let releases = Arc::new(AtomicU64::new(0));
        let inner = Arc::new(RecordingFlowControlStore {
            releases: Arc::clone(&releases),
        });
        let injector = FaultInjector::default();
        let store = FaultyFlowControlStore::new(
            Arc::clone(&inner) as Arc<dyn FlowControlStorePort>,
            injector.clone(),
        );
        let context = NodeContext::new();
        let execution = ExecutionRef::new("fault-flow-control", "run-0").expect("execution");
        injector.arm_once(FaultBarrier::BeforeReleaseFlowControl);

        // Act
        let before = store.release_execution(&context, execution.clone()).await;
        injector.arm_once(FaultBarrier::AfterReleaseFlowControl);
        let after = store.release_execution(&context, execution).await;

        // Assert
        assert!(before.is_err());
        assert!(after.is_err());
        assert_eq!(releases.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cas_stress_keeps_revisions_monotonic_under_concurrent_mutators() {
        // Arrange
        let revision = Arc::new(AtomicU64::new(0));
        let mut tasks = Vec::new();
        for _ in 0..16 {
            let revision = Arc::clone(&revision);
            tasks.push(tokio::spawn(async move {
                for _ in 0..64 {
                    loop {
                        let current = revision.load(Ordering::Acquire);
                        if revision
                            .compare_exchange(
                                current,
                                current + 1,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            break;
                        }
                        TaskYieldNow().await;
                    }
                }
            }));
        }

        // Act
        for task in tasks {
            task.await.unwrap();
        }

        // Assert
        assert_eq!(revision.load(Ordering::Acquire), 16 * 64);
    }

    #[tokio::test]
    async fn test_store_commit_barriers_cover_before_and_after_persistence() {
        // Arrange
        let first_store = VolatileExecutionStore::new(None);
        let second_store = VolatileExecutionStore::new(None);
        let first_view = view();
        let second_view = view();
        first_store.restore_view(first_view.clone()).unwrap();
        second_store.restore_view(second_view.clone()).unwrap();
        let first_injector = FaultInjector::default();
        let second_injector = FaultInjector::default();
        first_injector.arm_once(FaultBarrier::BeforeCommitDelta);
        second_injector.arm_once(FaultBarrier::AfterCommitDelta);
        first_store.set_fault_injector(first_injector);
        second_store.set_fault_injector(second_injector);

        // Act
        let first_result = first_store
            .commit_delta(&NodeContext::new(), delta(&first_view), Effects::default())
            .await;
        let second_result = second_store
            .commit_delta(&NodeContext::new(), delta(&second_view), Effects::default())
            .await;
        let persisted = second_store
            .load(&NodeContext::new(), &second_view.execution)
            .await;

        // Assert
        assert!(first_result.is_err());
        assert!(second_result.is_err());
        assert_eq!(persisted.unwrap().unwrap().revision, 2);
    }

    #[tokio::test]
    async fn execution_store_proxy_injects_before_and_after_delta_commit() {
        // Arrange
        let before_store = VolatileExecutionStore::new(None);
        let after_store = VolatileExecutionStore::new(None);
        let before_view = view();
        let after_view = view();
        before_store.restore_view(before_view.clone()).unwrap();
        after_store.restore_view(after_view.clone()).unwrap();
        let before_injector = FaultInjector::default();
        let after_injector = FaultInjector::default();
        before_injector.arm_once(FaultBarrier::BeforeCommitDelta);
        after_injector.arm_once(FaultBarrier::AfterCommitDelta);
        let before_proxy = FaultyExecutionStore::new(
            Arc::clone(&before_store) as Arc<dyn ExecutionStore>,
            before_injector,
        );
        let after_proxy = FaultyExecutionStore::new(
            Arc::clone(&after_store) as Arc<dyn ExecutionStore>,
            after_injector,
        );

        // Act
        let before_result = before_proxy
            .commit_delta(&NodeContext::new(), delta(&before_view), Effects::default())
            .await;
        let after_result = after_proxy
            .commit_delta(&NodeContext::new(), delta(&after_view), Effects::default())
            .await;
        let before_persisted = before_store
            .load(&NodeContext::new(), &before_view.execution)
            .await;
        let after_persisted = after_store
            .load(&NodeContext::new(), &after_view.execution)
            .await;

        // Assert
        assert!(before_result.is_err());
        assert!(after_result.is_err());
        assert_eq!(before_persisted.unwrap().unwrap().revision, 1);
        assert_eq!(after_persisted.unwrap().unwrap().revision, 2);
    }

    #[tokio::test]
    async fn external_effect_is_recorded_once_per_identity_after_crash_before_commit() {
        // Arrange
        let scenario = EffectCommitScenario::new(FaultBarrier::BeforeCommitDelta);

        // Act
        let first_effect = scenario.execute_effect().await;
        let first_commit = scenario.commit().await;
        let retry_effect = scenario.execute_effect().await;
        let retry_commit = scenario.commit().await;

        // Assert
        assert!(first_commit.is_err());
        assert!(retry_commit.is_ok());
        assert_eq!(first_effect, retry_effect);
        assert_eq!(scenario.provider.attempt_count(), 2);
        assert_eq!(scenario.provider.effect_count(), 1);
        assert_eq!(scenario.persisted_revision().await, 2);
    }

    #[tokio::test]
    async fn external_effect_is_recorded_once_per_identity_after_crash_after_commit() {
        // Arrange
        let scenario = EffectCommitScenario::new(FaultBarrier::AfterCommitDelta);

        // Act
        let first_effect = scenario.execute_effect().await;
        let first_commit = scenario.commit().await;
        let retry_effect = scenario.execute_effect().await;

        // Assert
        assert!(first_commit.is_err());
        assert_eq!(first_effect, retry_effect);
        assert_eq!(scenario.provider.attempt_count(), 2);
        assert_eq!(scenario.provider.effect_count(), 1);
        assert_eq!(scenario.persisted_revision().await, 2);
    }

    #[tokio::test]
    async fn execution_store_proxy_injects_before_and_after_execution_purge() {
        // Arrange
        let before_store = VolatileExecutionStore::new(None);
        let after_store = VolatileExecutionStore::new(None);
        let before_view = view();
        let after_view = view();
        before_store.restore_view(before_view.clone()).unwrap();
        after_store.restore_view(after_view.clone()).unwrap();
        let before_injector = FaultInjector::default();
        let after_injector = FaultInjector::default();
        before_injector.arm_once(FaultBarrier::BeforeExecutionPurge);
        after_injector.arm_once(FaultBarrier::AfterExecutionPurge);
        let before_proxy = FaultyExecutionStore::new(
            Arc::clone(&before_store) as Arc<dyn ExecutionStore>,
            before_injector,
        );
        let after_proxy = FaultyExecutionStore::new(
            Arc::clone(&after_store) as Arc<dyn ExecutionStore>,
            after_injector,
        );

        // Act
        let before_result = before_proxy
            .purge_execution(
                &NodeContext::new(),
                &before_view.execution,
                PurgeScope::Everything,
            )
            .await;
        let after_result = after_proxy
            .purge_execution(
                &NodeContext::new(),
                &after_view.execution,
                PurgeScope::Everything,
            )
            .await;
        let before_persisted = before_store
            .load(&NodeContext::new(), &before_view.execution)
            .await;
        let after_persisted = after_store
            .load(&NodeContext::new(), &after_view.execution)
            .await;

        // Assert
        assert!(before_result.is_err());
        assert!(after_result.is_err());
        assert!(before_persisted.unwrap().is_some());
        assert!(after_persisted.unwrap().is_none());
    }

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId":"fault-test","runId":"run-0"},
            "definition": {"api_version":"1.0.0","workflow":{"id":"fault-test","event_schema":{"type":"object"}},"nodes":[]},
            "event":{},"context":{},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).unwrap(),
            "state":{},"metadata":{"now":"2026-01-02T03:04:05Z","featureDecisionCatalogDigest":FEATURE_DECISION_CATALOG_DIGEST,"featureDecisionSnapshot":serde_json::to_value(FeatureDecisionSnapshot::empty()).unwrap()},"status":"running","revision":1,
            "pending_invocations":{},"timeline":[],"nodes":{}
        }))
        .unwrap()
    }

    fn delta(before: &ExecutionView) -> TransitionDelta {
        let mut after = before.clone();
        after.revision = before.revision + 1;
        TransitionDelta::from_transition(
            before,
            &after,
            "fault-transition",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .unwrap()
    }
}
