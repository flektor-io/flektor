use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::domain::error::{Severity as IssueSeverity, ValidationIssue, ValidationReport};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Error,
    Warning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionMode {
    Fixed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionConfig {
    pub mode: AdmissionMode,
    pub min_concurrency: usize,
    pub initial_concurrency: usize,
    pub hard_max_concurrency: usize,
    #[serde(with = "duration_millis")]
    pub acquire_timeout: Duration,
}

impl AdmissionConfig {
    pub fn fixed(concurrency: usize) -> Self {
        let concurrency = concurrency.max(1);
        Self::resizable(concurrency, concurrency)
    }

    pub fn resizable(initial_concurrency: usize, hard_max_concurrency: usize) -> Self {
        Self {
            mode: AdmissionMode::Fixed,
            min_concurrency: 1,
            initial_concurrency,
            hard_max_concurrency,
            acquire_timeout: Duration::ZERO,
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.hard_max_concurrency == 0
            || self.min_concurrency == 0
            || self.min_concurrency > self.initial_concurrency
            || self.initial_concurrency > self.hard_max_concurrency
        {
            return Err("admission requires 0 < min <= initial <= hard_max");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceRequest {
    pub database: usize,
    pub downstream: usize,
    pub fanout: usize,
}

struct AdmissionState {
    waiting: VecDeque<u64>,
    resuming: usize,
    active: usize,
    limit: usize,
}

/// Admits work in FIFO order, with resumed activations queued ahead of new acquisitions.
///
/// A freed permit wakes one waiter with `notify_one` when only normal acquisitions wait. That
/// wake-up is correct only while a single task calls [`AdmissionController::acquire`] at a time,
/// as the worker loop does: with several concurrent normal acquirers the notified task may not be
/// the front ticket, and the front waiter can stay parked until another permit is released.
/// Resumed activations are woken with `notify_waiters`, so any number of them may wait at once.
pub struct AdmissionController {
    limit: AtomicUsize,
    hard_max: usize,
    next_ticket: AtomicU64,
    state: Mutex<AdmissionState>,
    notify: Notify,
    brake: AtomicBool,
}

impl AdmissionController {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Published constructor signature is deferred to CQ-1 WP5"
    )]
    pub fn new(config: AdmissionConfig) -> Result<Arc<Self>, &'static str> {
        config.validate()?;
        Ok(Arc::new(Self {
            limit: AtomicUsize::new(config.initial_concurrency),
            hard_max: config.hard_max_concurrency,
            next_ticket: AtomicU64::new(0),
            state: Mutex::new(AdmissionState {
                waiting: VecDeque::new(),
                resuming: 0,
                active: 0,
                limit: config.initial_concurrency,
            }),
            notify: Notify::new(),
            brake: AtomicBool::new(false),
        }))
    }

    pub fn emergency_brake(&self) {
        self.brake.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn release_emergency_brake(&self) {
        self.brake.store(false, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn permits_in_use(&self) -> usize {
        self.state
            .lock()
            .map_or_else(|_| self.limit(), |state| state.active)
    }

    pub fn limit(&self) -> usize {
        self.state
            .lock()
            .map_or_else(|_| self.limit.load(Ordering::Acquire), |state| state.limit)
    }

    pub fn set_limit(&self, requested: usize) -> usize {
        let limit = requested.clamp(1, self.hard_max);
        let Ok(mut state) = self.state.lock() else {
            return self.limit.load(Ordering::Acquire);
        };
        let previous = state.limit;
        state.limit = limit;
        self.limit.store(limit, Ordering::Release);
        drop(state);
        if limit > previous {
            self.notify.notify_waiters();
        }
        limit
    }

    pub async fn acquire(
        self: &Arc<Self>,
        cancellation: &CancellationToken,
        _resources: ResourceRequest,
    ) -> Option<AdmissionPermit> {
        if cancellation.is_cancelled() || self.brake.load(Ordering::Acquire) {
            return None;
        }
        let ticket = self.next_ticket.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut state) = self.state.lock() {
            state.waiting.push_back(ticket);
        } else {
            return None;
        }
        loop {
            if cancellation.is_cancelled() || self.brake.load(Ordering::Acquire) {
                self.remove_ticket(ticket);
                return None;
            }
            if self.try_admit(ticket) {
                return Some(self.permit());
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if cancellation.is_cancelled() || self.brake.load(Ordering::Acquire) {
                self.remove_ticket(ticket);
                return None;
            }
            if self.try_admit(ticket) {
                return Some(self.permit());
            }
            tokio::select! {
                () = cancellation.cancelled() => {
                    self.remove_ticket(ticket);
                    return None;
                }
                () = notified => {}
            }
        }
    }

    /// Reserves an immediately available worker slot without joining or bypassing the FIFO queue.
    ///
    /// Best-effort work is rejected whenever ordinary or resumed work is waiting, the emergency
    /// brake is active, or the configured concurrency is already in use.
    pub fn try_acquire_best_effort(self: &Arc<Self>) -> Option<AdmissionPermit> {
        if self.brake.load(Ordering::Acquire) {
            return None;
        }
        let admitted = self.state.lock().ok().is_some_and(|mut state| {
            if self.brake.load(Ordering::Acquire)
                || state.active >= state.limit
                || !state.waiting.is_empty()
                || state.resuming > 0
            {
                return false;
            }
            state.active += 1;
            true
        });
        admitted.then(|| self.permit())
    }

    pub async fn acquire_resume(self: &Arc<Self>) -> AdmissionPermit {
        let ticket = self.next_ticket.fetch_add(1, Ordering::Relaxed);
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let position = state.resuming;
            state.waiting.insert(position, ticket);
            state.resuming += 1;
        }
        let mut queued = QueuedResume {
            controller: self,
            ticket,
            queued: true,
        };
        loop {
            if self.try_admit_resume(ticket) {
                queued.queued = false;
                return self.permit();
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.try_admit_resume(ticket) {
                queued.queued = false;
                return self.permit();
            }
            notified.await;
        }
    }

    fn try_admit(&self, ticket: u64) -> bool {
        let cascade = self.state.lock().ok().and_then(|mut state| {
            if state.waiting.front() == Some(&ticket) && state.active < state.limit {
                state.waiting.pop_front();
                state.active += 1;
                Some(Self::cascade_target(&state))
            } else {
                None
            }
        });
        cascade.is_some_and(|resuming| {
            if let Some(resuming) = resuming {
                self.wake_next(resuming);
            }
            true
        })
    }

    fn try_admit_resume(&self, ticket: u64) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.waiting.front() == Some(&ticket) && state.active < state.limit {
            state.waiting.pop_front();
            state.resuming -= 1;
            state.active += 1;
            let cascade = Self::cascade_target(&state);
            drop(state);
            if let Some(resuming) = cascade {
                self.wake_next(resuming);
            }
            true
        } else {
            false
        }
    }

    fn cascade_target(state: &AdmissionState) -> Option<bool> {
        (state.active < state.limit && !state.waiting.is_empty()).then_some(state.resuming > 0)
    }

    fn remove_resume_ticket(&self, ticket: u64) {
        let wake_next = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let position = state.waiting.iter().position(|queued| *queued == ticket);
            position.and_then(|position| {
                state.waiting.remove(position);
                state.resuming -= 1;
                (position == 0)
                    .then(|| Self::cascade_target(&state))
                    .flatten()
            })
        };
        if let Some(resuming) = wake_next {
            self.wake_next(resuming);
        }
    }

    fn wake_next(&self, resuming: bool) {
        if resuming {
            self.notify.notify_waiters();
        } else {
            self.notify.notify_one();
        }
    }

    fn permit(self: &Arc<Self>) -> AdmissionPermit {
        AdmissionPermit {
            controller: Arc::clone(self),
            released: AtomicBool::new(false),
        }
    }

    fn remove_ticket(&self, ticket: u64) {
        let wake_next = self.state.lock().ok().and_then(|mut state| {
            let was_front = state.waiting.front() == Some(&ticket);
            state.waiting.retain(|queued| *queued != ticket);
            (was_front && state.active < state.limit && !state.waiting.is_empty())
                .then_some(state.resuming > 0)
        });
        if let Some(resuming) = wake_next {
            self.wake_next(resuming);
        }
    }

    fn release(&self) {
        let wake_next = self.state.lock().ok().and_then(|mut state| {
            state.active = state.active.saturating_sub(1);
            (state.active < state.limit && !state.waiting.is_empty()).then_some(state.resuming > 0)
        });
        if let Some(resuming) = wake_next {
            self.wake_next(resuming);
        }
    }
}

struct QueuedResume<'a> {
    controller: &'a AdmissionController,
    ticket: u64,
    queued: bool,
}

impl Drop for QueuedResume<'_> {
    fn drop(&mut self) {
        if self.queued {
            self.controller.remove_resume_ticket(self.ticket);
        }
    }
}

pub struct AdmissionPermit {
    controller: Arc<AdmissionController>,
    released: AtomicBool,
}

pub type FixedAdmissionController = AdmissionController;

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            self.controller.release();
        }
    }
}

mod duration_millis {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(value.as_millis().min(u128::from(u64::MAX)) as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

#[cfg(test)]
mod admission_tests {
    use crate::local::settle::Settle;
    use crate::policy::admission::{
        AdmissionConfig, AdmissionController, AdmissionMode, CancellationToken, Duration,
        ResourceRequest,
    };
    use std::sync::Arc;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::timeout as TimeTimeout;

    #[test]
    fn fixed_config_rejects_zero_and_inverted_limits() {
        assert!(
            AdmissionConfig {
                mode: AdmissionMode::Fixed,
                min_concurrency: 2,
                initial_concurrency: 1,
                hard_max_concurrency: 1,
                acquire_timeout: Duration::ZERO,
            }
            .validate()
            .is_err()
        );
    }

    #[tokio::test]
    async fn best_effort_admission_never_jumps_a_waiting_normal_activation() {
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let active = controller
            .try_acquire_best_effort()
            .expect("idle capacity is admitted");
        let cancellation = CancellationToken::new();
        let waiting_controller = Arc::clone(&controller);
        let waiting_cancellation = cancellation.clone();
        let waiting = tokio::spawn(async move {
            waiting_controller
                .acquire(&waiting_cancellation, ResourceRequest::default())
                .await
        });
        TaskYieldNow().await;

        assert!(controller.try_acquire_best_effort().is_none());

        drop(active);
        let normal = waiting.await.expect("normal admission task");
        assert!(normal.is_some());
        assert!(controller.try_acquire_best_effort().is_none());
        drop(normal);
        assert!(controller.try_acquire_best_effort().is_some());
    }

    #[tokio::test]
    async fn permits_are_fifo_cancelable_and_release_once() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let cancellation = CancellationToken::new();
        let first = controller
            .acquire(&cancellation, ResourceRequest::default())
            .await
            .unwrap();
        let second_cancel = CancellationToken::new();
        let second = controller.clone();
        let second_task = tokio::spawn(async move {
            second
                .acquire(&second_cancel, ResourceRequest::default())
                .await
        });

        // Act
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        drop(first);
        let second_permit = second_task.await.unwrap().unwrap();

        // Assert
        assert_eq!(controller.permits_in_use(), 1);
        drop(second_permit);
        assert_eq!(controller.permits_in_use(), 0);
    }

    #[tokio::test]
    async fn resume_acquire_takes_priority_over_waiting_tickets() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let held = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let normal_controller = controller.clone();
        let normal = tokio::spawn(async move {
            normal_controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        let resume_controller = controller.clone();
        let resume = tokio::spawn(async move { resume_controller.acquire_resume().await });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 2)
        })
        .await;

        // Act
        drop(held);
        let resumed = resume.await.unwrap();
        TaskYieldNow().await;

        // Assert
        assert_eq!(controller.permits_in_use(), 1);
        assert!(!normal.is_finished());
        drop(resumed);
        assert!(normal.await.unwrap().is_some());
    }

    #[tokio::test]
    async fn resume_acquire_ignores_emergency_brake() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        controller.emergency_brake();

        // Act
        let permit = controller.acquire_resume().await;

        // Assert
        assert_eq!(controller.permits_in_use(), 1);
        drop(permit);
    }

    #[tokio::test]
    async fn resumes_are_admitted_in_arrival_order_before_normal_waiters() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let held = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let normal_controller = controller.clone();
        let normal = tokio::spawn(async move {
            normal_controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        let first_controller = controller.clone();
        let first = tokio::spawn(async move { first_controller.acquire_resume().await });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 2)
        })
        .await;
        let second_controller = controller.clone();
        let second = tokio::spawn(async move { second_controller.acquire_resume().await });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 3)
        })
        .await;

        // Act
        drop(held);
        let first_permit = first.await.unwrap();
        TaskYieldNow().await;
        let second_pending = !second.is_finished();
        drop(first_permit);
        let second_permit = second.await.unwrap();
        TaskYieldNow().await;
        let normal_pending = !normal.is_finished();
        drop(second_permit);

        // Assert
        assert!(second_pending);
        assert!(normal_pending);
        assert!(normal.await.unwrap().is_some());
    }

    #[tokio::test]
    async fn releasing_two_permits_back_to_back_admits_the_normal_waiter_behind_a_resume() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(2)).unwrap();
        let first = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let second = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let normal_controller = controller.clone();
        let normal = tokio::spawn(async move {
            normal_controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        let resume_controller = controller.clone();
        let resume = tokio::spawn(async move { resume_controller.acquire_resume().await });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 2)
        })
        .await;

        // Act
        drop(first);
        drop(second);
        let resumed = TimeTimeout(Duration::from_secs(5), resume)
            .await
            .unwrap()
            .unwrap();
        let admitted = TimeTimeout(Duration::from_secs(5), normal)
            .await
            .unwrap()
            .unwrap();

        // Assert
        assert!(admitted.is_some());
        assert_eq!(controller.permits_in_use(), 2);
        drop((resumed, admitted));
    }

    #[tokio::test]
    async fn dropping_a_pending_resume_releases_its_queue_position() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let held = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let resume_controller = controller.clone();
        let resume = tokio::spawn(async move { resume_controller.acquire_resume().await });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;

        // Act
        resume.abort();
        let _ = resume.await;
        drop(held);
        let admitted = TimeTimeout(
            Duration::from_secs(5),
            controller.acquire(&CancellationToken::new(), ResourceRequest::default()),
        )
        .await
        .unwrap();

        // Assert
        assert!(admitted.is_some());
        assert_eq!(controller.permits_in_use(), 1);
    }

    #[tokio::test]
    async fn emergency_brake_rejects_new_admissions() {
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        controller.emergency_brake();
        assert!(
            controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
                .is_none()
        );
        controller.release_emergency_brake();
        let permit = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await;
        assert!(permit.is_some());
    }

    #[tokio::test]
    async fn raising_the_limit_admits_waiting_acquirers() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::resizable(1, 4)).unwrap();
        let first = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let waiting_controller = controller.clone();
        let waiting = tokio::spawn(async move {
            waiting_controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;

        // Act
        let effective_limit = controller.set_limit(2);
        let second = waiting.await.unwrap().unwrap();

        // Assert
        assert_eq!(effective_limit, 2);
        assert_eq!(controller.permits_in_use(), 2);
        drop((first, second));
    }

    #[tokio::test]
    async fn lowering_the_limit_does_not_revoke_active_permits() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::resizable(3, 4)).unwrap();
        let mut active = Vec::with_capacity(3);
        for _ in 0..3 {
            active.push(
                controller
                    .acquire(&CancellationToken::new(), ResourceRequest::default())
                    .await
                    .unwrap(),
            );
        }
        let waiting_controller = controller.clone();
        let waiting = tokio::spawn(async move {
            waiting_controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;

        // Act
        let effective_limit = controller.set_limit(2);
        drop(active.pop());
        TaskYieldNow().await;
        let still_waiting = !waiting.is_finished();
        drop(active.pop());
        let admitted = waiting.await.unwrap().unwrap();

        // Assert
        assert_eq!(effective_limit, 2);
        assert_eq!(controller.permits_in_use(), 2);
        assert!(still_waiting);
        drop((active, admitted));
    }

    #[tokio::test]
    async fn cancellation_and_emergency_brake_keep_their_semantics_after_resizing() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::resizable(1, 4)).unwrap();
        let active = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let cancellation = CancellationToken::new();
        let waiting_controller = controller.clone();
        let waiting_cancellation = cancellation.clone();
        let waiting = tokio::spawn(async move {
            waiting_controller
                .acquire(&waiting_cancellation, ResourceRequest::default())
                .await
        });
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        controller.set_limit(3);

        // Act
        cancellation.cancel();
        let cancelled = waiting.await.unwrap().is_none();
        controller.emergency_brake();
        let braked = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .is_none();
        controller.release_emergency_brake();
        let resumed = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .is_some();

        // Assert
        assert!(cancelled);
        assert!(braked);
        assert!(resumed);
        drop(active);
    }

    #[test]
    fn resized_limits_stay_within_the_configured_hard_maximum() {
        // Arrange
        let controller = AdmissionController::new(AdmissionConfig::resizable(2, 4)).unwrap();

        // Act
        let minimum = controller.set_limit(0);
        let maximum = controller.set_limit(5);

        // Assert
        assert_eq!(minimum, 1);
        assert_eq!(maximum, 4);
    }

    #[tokio::test]
    async fn cancelled_waiters_are_removed_and_invalid_configs_are_rejected() {
        // Arrange
        let invalid = AdmissionConfig {
            mode: AdmissionMode::Fixed,
            min_concurrency: 1,
            initial_concurrency: 2,
            hard_max_concurrency: 1,
            acquire_timeout: Duration::ZERO,
        };
        assert!(AdmissionController::new(invalid).is_err());
        let controller = AdmissionController::new(AdmissionConfig::fixed(1)).unwrap();
        let first = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .unwrap();
        let cancellation = CancellationToken::new();
        let waiting = {
            let controller = controller.clone();
            let cancellation = cancellation.clone();
            tokio::spawn(async move {
                controller
                    .acquire(
                        &cancellation,
                        ResourceRequest {
                            database: 1,
                            downstream: 2,
                            fanout: 3,
                        },
                    )
                    .await
            })
        };

        // Act
        Settle::until_true(|| async {
            controller
                .state
                .lock()
                .is_ok_and(|state| state.waiting.len() == 1)
        })
        .await;
        cancellation.cancel();
        assert!(waiting.await.unwrap().is_none());
        drop(first);

        // Assert
        assert_eq!(controller.permits_in_use(), 0);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvironmentRules {
    pub orphan_node: Severity,
    pub unreachable_node: Severity,
    pub cycle_detected: Severity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionPolicy {
    Strict,
    Lenient,
}

pub fn rules_for_policy(policy: AdmissionPolicy) -> EnvironmentRules {
    match policy {
        AdmissionPolicy::Strict => EnvironmentRules {
            orphan_node: Severity::Error,
            unreachable_node: Severity::Error,
            cycle_detected: Severity::Error,
        },
        AdmissionPolicy::Lenient => EnvironmentRules {
            orphan_node: Severity::Warning,
            unreachable_node: Severity::Warning,
            cycle_detected: Severity::Error,
        },
    }
}

impl EnvironmentRules {
    pub fn severity_for_code(&self, code: &str) -> Option<Severity> {
        match code {
            "orphan_node" => Some(self.orphan_node),
            "unreachable_node" => Some(self.unreachable_node),
            "cycle_detected" => Some(self.cycle_detected),
            _ => None,
        }
    }
}

impl From<Severity> for IssueSeverity {
    fn from(severity: Severity) -> Self {
        match severity {
            Severity::Error => IssueSeverity::Error,
            Severity::Warning => IssueSeverity::Warning,
        }
    }
}

pub fn apply(issues: &[ValidationIssue], rules: EnvironmentRules) -> Vec<ValidationIssue> {
    issues
        .iter()
        .map(|issue| match rules.severity_for_code(&issue.code) {
            Some(severity) => ValidationIssue {
                severity: severity.into(),
                ..issue.clone()
            },
            None => issue.clone(),
        })
        .collect()
}

pub fn apply_to_report(report: &ValidationReport, rules: EnvironmentRules) -> ValidationReport {
    ValidationReport::new(apply(&report.issues, rules))
}

#[cfg(test)]
mod tests {
    use crate::domain::error::Severity as IssueSeverity;
    use crate::policy::admission::{
        AdmissionPolicy, Severity, ValidationIssue, ValidationReport, apply, apply_to_report,
        rules_for_policy,
    };

    #[test]
    fn strict_policy_treats_structural_findings_as_errors() {
        let rules = rules_for_policy(AdmissionPolicy::Strict);
        assert_eq!(rules.orphan_node, Severity::Error);
        assert_eq!(rules.unreachable_node, Severity::Error);
        assert_eq!(rules.cycle_detected, Severity::Error);
    }

    #[test]
    fn lenient_policy_downgrades_structural_findings_except_cycles() {
        let rules = rules_for_policy(AdmissionPolicy::Lenient);
        assert_eq!(rules.orphan_node, Severity::Warning);
        assert_eq!(rules.unreachable_node, Severity::Warning);
        assert_eq!(rules.cycle_detected, Severity::Error);
    }

    #[test]
    fn unknown_codes_are_not_governed() {
        let rules = rules_for_policy(AdmissionPolicy::Strict);
        assert_eq!(
            rules.severity_for_code("orphan_node"),
            Some(Severity::Error)
        );
        assert_eq!(rules.severity_for_code("something_else"), None);
    }

    fn structural_report() -> ValidationReport {
        ValidationReport::new(vec![
            ValidationIssue::error("nodes[\"Loose\"]", "unreachable_node", "unreachable"),
            ValidationIssue::warning("nodes[\"Loose\"]", "orphan_node", "no incoming edges"),
            ValidationIssue::error("nodes[\"A\"]", "cycle_detected", "cycle"),
            ValidationIssue::error("nodes[0].name", "required", "name is required"),
        ])
    }

    #[test]
    fn apply_only_touches_the_codes_it_governs() {
        let report = structural_report();
        let adjusted = apply(&report.issues, rules_for_policy(AdmissionPolicy::Lenient));

        let severity = |code: &str| {
            adjusted
                .iter()
                .find(|issue| issue.code == code)
                .map(|issue| issue.severity)
        };
        assert_eq!(severity("unreachable_node"), Some(IssueSeverity::Warning));
        assert_eq!(severity("orphan_node"), Some(IssueSeverity::Warning));
        assert_eq!(severity("cycle_detected"), Some(IssueSeverity::Error));
        assert_eq!(severity("required"), Some(IssueSeverity::Error));
        assert_eq!(adjusted.len(), report.issues.len());
        for (before, after) in report.issues.iter().zip(&adjusted) {
            assert_eq!(before.path, after.path);
            assert_eq!(before.code, after.code);
            assert_eq!(before.message, after.message);
        }
    }

    #[test]
    fn strict_policy_promotes_structural_findings_back_to_errors() {
        let report = ValidationReport::new(vec![ValidationIssue::warning(
            "nodes[\"Loose\"]",
            "orphan_node",
            "no incoming edges",
        )]);
        assert!(report.valid);

        let adjusted = apply_to_report(&report, rules_for_policy(AdmissionPolicy::Strict));
        assert!(!adjusted.valid);
        assert_eq!(adjusted.issues[0].severity, IssueSeverity::Error);
    }

    #[test]
    fn a_report_with_only_downgraded_findings_becomes_valid() {
        let report = ValidationReport::new(vec![ValidationIssue::error(
            "nodes[\"Loose\"]",
            "unreachable_node",
            "unreachable",
        )]);
        assert!(!report.valid);

        let adjusted = apply_to_report(&report, rules_for_policy(AdmissionPolicy::Lenient));
        assert!(adjusted.valid);
    }
}
