use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use flektor_sdk::adapters::activation::{
    ActivationCompletion, ActivationIntent, ActivationReceipt, DurableActivationCancelRequest,
    DurableActivationClaimRequest, DurableActivationError, DurableActivationLease,
    DurableActivationPort, DurableActivationReconcileRequest, DurableActivationRecord,
    DurableActivationReleaseRequest, DurableActivationRenewal, Duration as ChronoDuration,
    SemanticCommitRequest,
};
use flektor_sdk::host::ports::CoreError;
use flektor_sdk::adapters::queue::{Job, JobConsumer, JobDelivery, JobQueue, NodeContext};
use flektor_sdk::adapters::state::{
    HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup,
    StateMutation, StateOperation, StateScope, StateStorePort,
};
use flektor_sdk::testing::adapters::{
    ReferenceActivationAuthority, ReferenceJobQueue, ReferenceStateStore,
};

pub struct ExternalStateStore {
    inner: ReferenceStateStore,
}

impl ExternalStateStore {
    pub fn new() -> Self {
        Self {
            inner: ReferenceStateStore::new(),
        }
    }
}

#[async_trait]
impl StateStorePort for ExternalStateStore {
    async fn load_state(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        self.inner.load_state(context, scope, hydration).await
    }

    async fn fetch(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        self.inner.fetch(context, scope, key, revision).await
    }

    async fn get(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        self.inner.get(context, scope, key).await
    }

    async fn get_many(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        self.inner.get_many(context, scope, keys).await
    }

    async fn list_keys(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        self.inner.list_keys(context, scope, after, limit).await
    }

    async fn apply(
        &self,
        context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        self.inner.apply(context, mutation).await
    }
}

pub struct CloudflareKvCandidate {
    inner: ReferenceStateStore,
}

impl CloudflareKvCandidate {
    pub fn new() -> Self {
        Self {
            inner: ReferenceStateStore::new(),
        }
    }
}

#[async_trait]
impl StateStorePort for CloudflareKvCandidate {
    async fn load_state(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        self.inner.load_state(context, scope, hydration).await
    }

    async fn fetch(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        self.inner.fetch(context, scope, key, revision).await
    }

    async fn get(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        self.inner.get(context, scope, key).await
    }

    async fn get_many(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        self.inner.get_many(context, scope, keys).await
    }

    async fn list_keys(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        self.inner.list_keys(context, scope, after, limit).await
    }

    async fn apply(
        &self,
        context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        let operations = mutation
            .operations
            .into_iter()
            .map(|operation| match operation {
                StateOperation::Set { key, value, .. } => StateOperation::Set {
                    key,
                    value,
                    expected_revision: None,
                },
                StateOperation::Patch { key, patch, .. } => StateOperation::Patch {
                    key,
                    patch,
                    expected_revision: None,
                },
                StateOperation::Clear { key, .. } => StateOperation::Clear {
                    key,
                    expected_revision: None,
                },
                operation @ StateOperation::ClearAll { .. } => operation,
            })
            .collect();
        self.inner
            .apply(
                context,
                StateMutation {
                    operations,
                    ..mutation
                },
            )
            .await
    }
}

pub struct ExternalJobQueue {
    inner: ReferenceJobQueue,
}

impl ExternalJobQueue {
    pub fn new() -> Self {
        Self {
            inner: ReferenceJobQueue::new(),
        }
    }
}

#[async_trait]
impl JobQueue for ExternalJobQueue {
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.inner.enqueue(context, job).await
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.inner.enqueue_after(context, job, delay).await
    }
}

#[async_trait]
impl JobConsumer for ExternalJobQueue {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.inner.receive_batch(context, limit).await
    }
}

pub struct ExternalActivationAuthority {
    inner: ReferenceActivationAuthority,
    calls: AtomicUsize,
}

impl ExternalActivationAuthority {
    pub fn new() -> Self {
        Self {
            inner: ReferenceActivationAuthority::new(),
            calls: AtomicUsize::new(0),
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }

    fn record_call(&self) {
        self.calls.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl DurableActivationPort for ExternalActivationAuthority {
    fn capabilities(&self) -> Vec<String> {
        self.inner.capabilities()
    }

    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.enqueue(intent).await
    }

    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        self.record_call();
        self.inner.claim_batch(request).await
    }

    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        self.record_call();
        self.inner.reconcile(request).await
    }

    async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.accept(receipt).await
    }

    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        self.record_call();
        self.inner.renew(renewal).await
    }

    async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.complete(completion).await
    }

    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.cancel(request).await
    }

    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.release(request).await
    }

    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        self.record_call();
        self.inner.recover_expired(limit).await
    }

    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        self.record_call();
        self.inner.mark_semantic_committed(request).await
    }

    async fn purge_terminal(
        &self,
        retention: ChronoDuration,
        limit: usize,
    ) -> Result<u64, DurableActivationError> {
        self.record_call();
        self.inner.purge_terminal(retention, limit).await
    }
}
