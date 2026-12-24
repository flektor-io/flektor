//! Results that this Host owes to callers of the public workflow API.
//!
//! A start through that API leaves one entry here, so a later result request can tell apart a
//! running execution, a result that was already taken, one that nobody took in time, and an
//! execution that this Host never accepted. An entry holds no payload: the result stays in the
//! execution store until it is taken.
//!
//! Entries that can still deliver are bounded by the result-session limit, and the Host refuses a
//! start before it creates an execution whose result it could not track. Settled entries only
//! answer later requests. They have the same bound, and the oldest is forgotten first.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use crate::domain::error::ErrorCode;
use crate::protocol_impl::control::{ControlError, ControlErrorCode};
use crate::protocol_impl::embedded_host::ResultSessionKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Running,
    Finished { at: Instant, audit_failed: bool },
    Consumed,
    Expired,
}

impl Phase {
    fn is_settled(self) -> bool {
        matches!(self, Self::Consumed | Self::Expired)
    }
}

struct Entry {
    generation: u64,
    phase: Phase,
    claimed: bool,
    changed: Arc<Notify>,
}

#[derive(Default)]
struct Registry {
    entries: BTreeMap<ResultSessionKey, Entry>,
    settled: VecDeque<(ResultSessionKey, u64)>,
    /// Entries that can still deliver, plus the starts that hold an admission.
    open: usize,
    next_generation: u64,
    closed: bool,
}

pub(super) struct WorkflowResults {
    registry: Mutex<Registry>,
    retention: Duration,
    capacity: usize,
}

/// Why a result request cannot wait for an execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClaimRefusal {
    Unknown,
    Busy,
    Consumed,
    Expired,
}

impl WorkflowResults {
    pub(super) fn new(retention: Duration, capacity: usize) -> Self {
        Self {
            registry: Mutex::new(Registry::default()),
            retention,
            capacity,
        }
    }

    pub(super) fn retention(&self) -> Duration {
        self.retention
    }

    /// Reserves room for one result before its execution exists.
    ///
    /// # Errors
    ///
    /// Returns `ResourceExhausted` when the Host already owes as many results as it can track.
    pub(super) fn admit(self: &Arc<Self>) -> Result<ResultAdmission, ControlError> {
        let mut registry = self.registry();
        if registry.open >= self.capacity {
            registry.expire_untaken(self.retention, self.capacity);
        }
        if registry.open >= self.capacity {
            return Err(ControlError::new(
                ControlErrorCode::ResourceExhausted,
                "too many workflow results are waiting to be taken",
            ));
        }
        registry.open += 1;
        Ok(ResultAdmission {
            results: Arc::clone(self),
            used: false,
        })
    }

    /// Records that the execution is terminal and that its audit record was accepted or not.
    pub(super) fn finish(&self, key: &ResultSessionKey, audit_failed: bool) {
        self.leave_running(
            key,
            Phase::Finished {
                at: Instant::now(),
                audit_failed,
            },
        );
    }

    /// Records that this Host stopped following the execution, so no result can be delivered.
    pub(super) fn abandon(&self, key: &ResultSessionKey) {
        self.leave_running(key, Phase::Expired);
    }

    fn leave_running(&self, key: &ResultSessionKey, phase: Phase) {
        let mut registry = self.registry();
        let Some(entry) = registry
            .entries
            .get(key)
            .filter(|entry| entry.phase == Phase::Running)
        else {
            return;
        };
        let changed = Arc::clone(&entry.changed);
        registry.set_phase(key, phase, self.capacity);
        changed.notify_one();
    }

    /// Gives the caller the only right to take the result of `key`.
    pub(super) fn claim(
        self: &Arc<Self>,
        key: &ResultSessionKey,
    ) -> Result<ResultClaim, ClaimRefusal> {
        let mut registry = self.registry();
        let entry = registry.entries.get_mut(key).ok_or(ClaimRefusal::Unknown)?;
        match entry.phase {
            Phase::Consumed => return Err(ClaimRefusal::Consumed),
            Phase::Expired => return Err(ClaimRefusal::Expired),
            _ if entry.claimed => return Err(ClaimRefusal::Busy),
            Phase::Finished { at, .. } if at.elapsed() > self.retention => {
                registry.set_phase(key, Phase::Expired, self.capacity);
                return Err(ClaimRefusal::Expired);
            }
            Phase::Finished { .. } | Phase::Running => {}
        }
        entry.claimed = true;
        Ok(ResultClaim {
            results: Arc::clone(self),
            key: key.clone(),
            generation: entry.generation,
            changed: Arc::clone(&entry.changed),
        })
    }

    /// Ends every wait at shutdown.
    pub(super) fn close(&self) {
        let mut registry = self.registry();
        registry.closed = true;
        for entry in registry.entries.values() {
            entry.changed.notify_one();
        }
    }

    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Registry {
    fn set_phase(&mut self, key: &ResultSessionKey, phase: Phase, capacity: usize) {
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        let settles = phase.is_settled() && !entry.phase.is_settled();
        entry.phase = phase;
        if settles {
            let generation = entry.generation;
            self.open = self.open.saturating_sub(1);
            self.settled.push_back((key.clone(), generation));
            while self.settled.len() > capacity {
                self.forget_oldest_settled();
            }
        }
    }

    fn forget_oldest_settled(&mut self) {
        let Some((key, generation)) = self.settled.pop_front() else {
            return;
        };
        // A later start can reuse the key of a settled entry.
        if self
            .entries
            .get(&key)
            .is_some_and(|entry| entry.generation == generation)
        {
            self.entries.remove(&key);
        }
    }

    fn expire_untaken(&mut self, retention: Duration, capacity: usize) {
        let expired = self
            .entries
            .iter()
            .filter(|(_, entry)| {
                !entry.claimed
                    && matches!(entry.phase, Phase::Finished { at, .. } if at.elapsed() > retention)
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in expired {
            self.set_phase(&key, Phase::Expired, capacity);
        }
    }
}

/// Room for one result. Dropping it without a new execution returns the room.
pub(super) struct ResultAdmission {
    results: Arc<WorkflowResults>,
    used: bool,
}

impl ResultAdmission {
    /// Tracks the execution that this Host just created.
    pub(super) fn track(mut self, key: ResultSessionKey) {
        self.used = true;
        let mut registry = self.results.registry();
        let generation = registry.next_generation;
        registry.next_generation += 1;
        let replaced = registry.entries.insert(
            key,
            Entry {
                generation,
                phase: Phase::Running,
                claimed: false,
                changed: Arc::new(Notify::new()),
            },
        );
        if replaced.is_some_and(|entry| !entry.phase.is_settled()) {
            registry.open = registry.open.saturating_sub(1);
        }
    }
}

impl Drop for ResultAdmission {
    fn drop(&mut self) {
        if !self.used {
            let mut registry = self.results.registry();
            registry.open = registry.open.saturating_sub(1);
        }
    }
}

/// The only right to take one result. Dropping it leaves the result for a later request.
pub(super) struct ResultClaim {
    results: Arc<WorkflowResults>,
    key: ResultSessionKey,
    generation: u64,
    changed: Arc<Notify>,
}

impl ResultClaim {
    /// Waits until the execution is terminal and returns whether its audit record failed.
    ///
    /// # Errors
    ///
    /// Returns an expired result when the Host stopped following the execution, and `Unavailable`
    /// when the Host shuts down.
    pub(super) async fn finished(&self) -> Result<bool, ControlError> {
        loop {
            {
                let registry = self.results.registry();
                let phase = registry
                    .entries
                    .get(&self.key)
                    .filter(|entry| entry.generation == self.generation)
                    .map(|entry| entry.phase);
                match phase {
                    Some(Phase::Finished { audit_failed, .. }) => return Ok(audit_failed),
                    Some(Phase::Running) if registry.closed => {
                        return Err(ControlError::new(
                            ControlErrorCode::Unavailable,
                            "the Host is shutting down",
                        ));
                    }
                    Some(Phase::Running) => {}
                    _ => return Err(ClaimRefusal::Expired.into_error()),
                }
            }
            // `notify_one` keeps a permit, so a change between the check and this wait is not lost.
            self.changed.notified().await;
        }
    }

    /// Settles the entry after the result was read for delivery.
    pub(super) fn consume(self) {
        self.settle(Phase::Consumed);
    }

    /// Settles the entry when the store no longer has the execution.
    pub(super) fn expire(self) {
        self.settle(Phase::Expired);
    }

    fn settle(&self, phase: Phase) {
        let mut registry = self.results.registry();
        if registry
            .entries
            .get(&self.key)
            .is_some_and(|entry| entry.generation == self.generation)
        {
            registry.set_phase(&self.key, phase, self.results.capacity);
        }
    }
}

impl Drop for ResultClaim {
    fn drop(&mut self) {
        let mut registry = self.results.registry();
        if let Some(entry) = registry
            .entries
            .get_mut(&self.key)
            .filter(|entry| entry.generation == self.generation)
        {
            entry.claimed = false;
        }
    }
}

impl ClaimRefusal {
    pub(super) fn into_error(self) -> ControlError {
        let (code, error_code, message) = match self {
            Self::Unknown => (
                ControlErrorCode::Unavailable,
                ErrorCode::ExecutionResultNotOwned,
                "this Host did not accept the start of the execution",
            ),
            Self::Busy => (
                ControlErrorCode::Conflict,
                ErrorCode::ExecutionConflict,
                "another request is already waiting for this result",
            ),
            Self::Consumed => (
                ControlErrorCode::Conflict,
                ErrorCode::ExecutionResultConsumed,
                "the result of the execution was already taken",
            ),
            Self::Expired => (
                ControlErrorCode::NotFound,
                ErrorCode::ExecutionResultExpired,
                "the result of the execution is no longer available",
            ),
        };
        ControlError::with_stable_error_code(code, error_code, message)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::poll;
    use std::pin::pin;
    use tokio::time::advance;

    use super::{ClaimRefusal, WorkflowResults};
    use crate::protocol_impl::embedded_host::ResultSessionKey;

    const RETENTION: Duration = Duration::from_secs(5);

    fn result_key(execution: &str) -> ResultSessionKey {
        (
            "org".into(),
            "project".into(),
            "test".into(),
            execution.into(),
            "run-0".into(),
        )
    }

    fn started(results: &Arc<WorkflowResults>, execution: &str) -> ResultSessionKey {
        let key = result_key(execution);
        results.admit().expect("room").track(key.clone());
        key
    }

    fn refusal(results: &Arc<WorkflowResults>, key: &ResultSessionKey) -> Option<ClaimRefusal> {
        results.claim(key).err()
    }

    #[tokio::test(start_paused = true)]
    async fn a_result_is_delivered_once() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 4));
        let key = started(&results, "one");
        let claim = results.claim(&key).expect("first claim");
        assert_eq!(refusal(&results, &key), Some(ClaimRefusal::Busy));

        let mut waiting = Box::pin(claim.finished());
        assert!(poll!(&mut waiting).is_pending());
        results.finish(&key, true);
        assert!(waiting.await.expect("terminal"));
        claim.consume();

        assert_eq!(refusal(&results, &key), Some(ClaimRefusal::Consumed));
    }

    #[tokio::test(start_paused = true)]
    async fn an_abandoned_wait_leaves_the_result_for_the_next_request() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 4));
        let key = started(&results, "one");
        drop(results.claim(&key).expect("first claim"));
        results.finish(&key, false);
        advance(RETENTION).await;

        let claim = results.claim(&key).expect("second claim");

        assert!(!claim.finished().await.expect("terminal"));
    }

    #[tokio::test(start_paused = true)]
    async fn an_untaken_result_expires_and_a_foreign_execution_is_unknown() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 4));
        let key = started(&results, "one");
        results.finish(&key, false);
        advance(RETENTION + Duration::from_millis(1)).await;

        assert_eq!(refusal(&results, &key), Some(ClaimRefusal::Expired));
        assert_eq!(
            refusal(&results, &result_key("other")),
            Some(ClaimRefusal::Unknown)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_counts_open_results_and_forgets_the_oldest_settled_ones() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 1));
        let first = started(&results, "first");
        assert!(results.admit().is_err());

        results.finish(&first, false);
        results.claim(&first).expect("claim").consume();
        let second = started(&results, "second");
        assert_eq!(refusal(&results, &first), Some(ClaimRefusal::Consumed));

        results.abandon(&second);
        assert_eq!(refusal(&results, &second), Some(ClaimRefusal::Expired));
        assert_eq!(refusal(&results, &first), Some(ClaimRefusal::Unknown));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unused_admission_returns_its_room_and_expired_results_make_room() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 1));
        drop(results.admit().expect("room"));
        let key = started(&results, "one");
        results.finish(&key, false);
        assert!(results.admit().is_err());

        advance(RETENTION + Duration::from_millis(1)).await;

        assert!(results.admit().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_that_reuses_a_settled_key_is_tracked_again() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 1));
        let key = started(&results, "one");
        results.finish(&key, false);
        results.claim(&key).expect("claim").consume();
        started(&results, "one");

        let claim = results.claim(&key).expect("new run");
        assert!(poll!(pin!(claim.finished())).is_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_ends_a_wait() {
        let results = Arc::new(WorkflowResults::new(RETENTION, 1));
        let key = started(&results, "one");
        let claim = results.claim(&key).expect("claim");

        results.close();

        assert!(claim.finished().await.is_err());
    }
}
