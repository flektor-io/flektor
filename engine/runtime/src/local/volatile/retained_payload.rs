//! Logical byte accounting for payloads retained by the volatile Host stores.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::Serialize;

use crate::domain::error::CoreError;
use crate::domain::extension::WorkflowExtensionJournal;
use crate::domain::state::{ExecutionView, Job, NodeState, StateEntry, StateKey};
use crate::domain::utils::JsonMap;
use crate::telemetry::Metrics;

/// Tracks serialized payload bytes rather than allocator or process resident memory.
pub(super) struct RetainedPayloadBudget {
    current: AtomicUsize,
    limit: AtomicUsize,
}

impl RetainedPayloadBudget {
    pub(super) fn new(limit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            current: AtomicUsize::new(0),
            limit: AtomicUsize::new(limit.unwrap_or(0)),
        })
    }

    pub(super) fn current(&self) -> usize {
        self.current.load(Ordering::Acquire)
    }

    pub(super) fn limit(&self) -> Option<usize> {
        match self.limit.load(Ordering::Acquire) {
            0 => None,
            limit => Some(limit),
        }
    }

    pub(super) fn set_limit(&self, limit: Option<usize>) {
        self.limit.store(limit.unwrap_or(0), Ordering::Release);
        self.record_gauges();
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Result<BudgetReservation, CoreError> {
        let limit = self.limit.load(Ordering::Acquire);
        let mut current = self.current.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(bytes);
            if limit != 0 && next > limit {
                return Err(CoreError::HostMemoryPressure {
                    retained_payload_bytes: current,
                    limit,
                });
            }
            match self.current.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.record_gauges();
                    return Ok(BudgetReservation {
                        budget: Arc::clone(self),
                        bytes,
                        committed: false,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    // Keep fetch_update until the workspace MSRV includes its replacement, try_update.
    #[allow(
        deprecated,
        reason = "fetch_update is required for the declared Rust 1.95 MSRV"
    )]
    pub(super) fn add(&self, bytes: usize) {
        let _ = self
            .current
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(bytes))
            });
        self.record_gauges();
    }

    // Keep fetch_update until the workspace MSRV includes its replacement, try_update.
    #[allow(
        deprecated,
        reason = "fetch_update is required for the declared Rust 1.95 MSRV"
    )]
    pub(super) fn release(&self, bytes: usize) {
        let _ = self
            .current
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(bytes))
            });
        self.record_gauges();
    }

    pub(super) fn replace(&self, old_bytes: usize, new_bytes: usize) {
        if new_bytes >= old_bytes {
            self.add(new_bytes - old_bytes);
        } else {
            self.release(old_bytes - new_bytes);
        }
    }

    fn record_gauges(&self) {
        Metrics::host_retained_payload_bytes(self.current(), self.limit());
    }
}

pub(super) struct BudgetReservation {
    budget: Arc<RetainedPayloadBudget>,
    bytes: usize,
    committed: bool,
}

impl BudgetReservation {
    pub(super) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if !self.committed {
            self.budget.release(self.bytes);
        }
    }
}

pub(super) fn execution_payload_bytes(view: &ExecutionView) -> usize {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Payload<'a> {
        event: &'a JsonMap,
        context: &'a JsonMap,
        config: &'a JsonMap,
        variables: &'a JsonMap,
        state: &'a JsonMap,
        kv_state: &'a BTreeMap<StateKey, StateEntry>,
        extensions_state: &'a BTreeMap<String, JsonMap>,
        workflow_extension_state: &'a BTreeMap<String, WorkflowExtensionJournal>,
        nodes: &'a BTreeMap<String, NodeState>,
    }

    serialized_size(&Payload {
        event: &view.event,
        context: &view.context,
        config: &view.config,
        variables: &view.variables,
        state: &view.state,
        kv_state: &view.kv_state,
        extensions_state: &view.extensions_state,
        workflow_extension_state: &view.workflow_extension_state,
        nodes: &view.nodes,
    })
}

pub(super) fn job_payload_bytes(job: &Job) -> usize {
    serialized_size(job)
}

/// Retained-payload bytes charged for each job of one batch, in the batch's order.
#[derive(Default)]
pub(super) struct JobPayloadBytes {
    bytes: Vec<usize>,
}

impl JobPayloadBytes {
    pub(super) fn for_jobs(jobs: &[Job]) -> Self {
        Self {
            bytes: jobs.iter().map(job_payload_bytes).collect(),
        }
    }

    pub(super) fn total(&self) -> usize {
        self.bytes
            .iter()
            .fold(0usize, |total, bytes| total.saturating_add(*bytes))
    }

    pub(super) fn get(&self, index: usize) -> Option<usize> {
        self.bytes.get(index).copied()
    }
}

fn serialized_size(value: &impl Serialize) -> usize {
    #[derive(Default)]
    struct Counter(usize);

    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut counter = Counter::default();
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => counter.0,
        Err(_) => usize::MAX,
    }
}

#[cfg(test)]
mod tests {
    use super::RetainedPayloadBudget;

    #[test]
    fn admission_reservations_are_atomic_and_release_on_drop() {
        let budget = RetainedPayloadBudget::new(Some(10));
        let first = budget.reserve(6).expect("first reservation");

        assert_eq!(budget.current(), 6);
        assert!(budget.reserve(5).is_err());

        drop(first);
        assert_eq!(budget.current(), 0);
        budget
            .reserve(10)
            .expect("limit-sized reservation")
            .commit();
        assert_eq!(budget.current(), 10);
    }

    #[test]
    fn unbounded_budget_still_tracks_retained_bytes() {
        let budget = RetainedPayloadBudget::new(None);
        let reservation = budget.reserve(64).expect("unbounded reservation");

        assert_eq!(budget.current(), 64);
        reservation.commit();
        budget.replace(64, 32);
        assert_eq!(budget.current(), 32);
        budget.release(32);
        assert_eq!(budget.current(), 0);
    }
}
