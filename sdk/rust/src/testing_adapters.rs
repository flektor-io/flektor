//! Volatile adapter references for consumers validating their own port implementations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::adapters::queue::{CoreError, Job, JobConsumer, JobDelivery, JobQueue, NodeContext};
use crate::adapters::state::{
    HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage, StateLookup,
    StateMutation, StateScope, StateStorePort,
};
use crate::core_runtime::local::volatile::{VolatileJobQueue, VolatileStateStore};

mod activation;

pub use activation::ReferenceActivationAuthority;

/// An in-memory state adapter for tests and consumer conformance suites.
///
/// This adapter is volatile and is not suitable for production persistence.
#[non_exhaustive]
pub struct ReferenceStateStore {
    inner: Arc<VolatileStateStore>,
}

impl ReferenceStateStore {
    /// Creates an empty volatile state store.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: VolatileStateStore::new(),
        }
    }
}

impl Default for ReferenceStateStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl StateStorePort for ReferenceStateStore {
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

/// A bounded in-memory queue adapter for tests and consumer conformance suites.
///
/// Queue contents disappear with the process and provide no durable delivery guarantee.
#[non_exhaustive]
pub struct ReferenceJobQueue {
    inner: Arc<VolatileJobQueue>,
}

impl ReferenceJobQueue {
    /// Creates an empty queue with a fixed test capacity.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: VolatileJobQueue::new(256),
        }
    }
}

impl Default for ReferenceJobQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl JobQueue for ReferenceJobQueue {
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
impl JobConsumer for ReferenceJobQueue {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.inner.receive_batch(context, limit).await
    }
}
