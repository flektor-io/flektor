//! Terminal-result reservations of the embedded Control host.
//!
//! A `TakeExecutionResult` call registers one reservation per execution key. A reservation made
//! before the execution starts is *reserved*: it expires with `NotFound` once the configured
//! [`ResultReservationWindow`] elapses without a start. A successful start *activates* it, and an
//! active reservation waits until the terminal outcome is delivered or the subscriber disconnects.
//! No tombstone survives delivery: once a reservation completes, expires, or is abandoned, the key
//! holds no entry, so a later query may observe `NotFound` without distinguishing a purged result
//! from an execution that never existed.
//!
//! Each reservation carries a session token. Dropping a [`ResultSubscription`] removes only the
//! entry with its own token, so an abandoned waiter never removes a newer one registered under the
//! same key. The map uses a synchronous mutex because every critical section is short and contains
//! no `.await`, which also lets `Drop` release the entry without spawning an unowned task.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::time::sleep_until as TimeSleepUntil;
use tokio::time::timeout as TimeTimeout;

use tokio::sync::oneshot::error::RecvError;
use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::error::CoreError;
use crate::protocol_impl::control::{ControlError, ControlErrorCode};
use crate::protocol_impl::embedded_host::ResultSessionKey;
use crate::protocol_impl::flektor_control_v1 as pb;

/// Validated `HostOptions.resultReservationMs`: how long a result reservation waits for a start.
///
/// The window is bounded to 1 000–60 000 ms and defaults to 5 000 ms. A reservation can neither
/// disable expiry nor wait indefinitely for an execution that has not started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResultReservationWindow(Duration);

impl ResultReservationWindow {
    pub const MIN_MILLIS: u64 = 1_000;
    pub const MAX_MILLIS: u64 = 60_000;
    pub const DEFAULT_MILLIS: u64 = 5_000;
    pub const DEFAULT: Self = Self(Duration::from_millis(Self::DEFAULT_MILLIS));

    /// Resolves an optional configured value, using the default window when it is absent.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::InvalidCommand`] when the value is outside the supported range.
    pub fn from_optional_millis(value: Option<u64>) -> Result<Self, CoreError> {
        value.map_or(Ok(Self::DEFAULT), Self::try_from)
    }

    #[must_use]
    pub const fn duration(self) -> Duration {
        self.0
    }

    #[must_use]
    pub fn as_millis(self) -> u64 {
        u64::try_from(self.0.as_millis()).unwrap_or(u64::MAX)
    }
}

impl Default for ResultReservationWindow {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<u64> for ResultReservationWindow {
    type Error = CoreError;

    fn try_from(millis: u64) -> Result<Self, Self::Error> {
        if (Self::MIN_MILLIS..=Self::MAX_MILLIS).contains(&millis) {
            Ok(Self(Duration::from_millis(millis)))
        } else {
            Err(CoreError::InvalidCommand {
                reason: format!(
                    "resultReservationMs must be between {} and {}",
                    Self::MIN_MILLIS,
                    Self::MAX_MILLIS
                ),
            })
        }
    }
}

pub(super) type TerminalResult = Result<pb::TakeExecutionResultResponse, ControlError>;

/// Whether the execution behind a new reservation is already running.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReservationStart {
    AwaitingStart,
    Running,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReservationPhase {
    Reserved { expires_at: Instant },
    Active,
}

struct Reservation {
    token: u64,
    phase: ReservationPhase,
    sender: oneshot::Sender<TerminalResult>,
}

/// Bounded registry of terminal-result reservations keyed by scope and execution.
pub(super) struct ResultReservations {
    entries: Mutex<BTreeMap<ResultSessionKey, Reservation>>,
    next_token: AtomicU64,
    window: ResultReservationWindow,
    capacity: usize,
    registered: Notify,
}

impl ResultReservations {
    pub(super) fn window_millis(&self) -> u64 {
        self.window.as_millis()
    }

    pub(super) fn new(window: ResultReservationWindow, capacity: usize) -> Self {
        Self {
            entries: Mutex::new(BTreeMap::new()),
            next_token: AtomicU64::new(1),
            window,
            capacity,
            registered: Notify::new(),
        }
    }

    /// Registers a reservation and returns the subscription that owns it.
    ///
    /// # Errors
    ///
    /// Returns `Conflict` when the key already has a reservation and `ResourceExhausted` when the
    /// registry is full.
    pub(super) fn reserve(
        self: &Arc<Self>,
        key: ResultSessionKey,
        start: ReservationStart,
    ) -> Result<ResultSubscription, ControlError> {
        let (sender, receiver) = oneshot::channel();
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        {
            let mut entries = self.entries();
            if entries.contains_key(&key) {
                return Err(ControlError::new(
                    ControlErrorCode::Conflict,
                    "a terminal-result subscription already exists for this execution",
                ));
            }
            if entries.len() >= self.capacity {
                return Err(ControlError::new(
                    ControlErrorCode::ResourceExhausted,
                    "too many terminal-result subscriptions are active",
                ));
            }
            let phase = match start {
                ReservationStart::AwaitingStart => self.reserved_phase(),
                ReservationStart::Running => ReservationPhase::Active,
            };
            entries.insert(
                key.clone(),
                Reservation {
                    token,
                    phase,
                    sender,
                },
            );
        }
        Metrics::result_reservations(1);
        self.registered.notify_waiters();
        Ok(ResultSubscription {
            reservations: Arc::clone(self),
            key,
            token,
            receiver,
        })
    }

    /// Records the reservation→active transition after a successful start.
    ///
    /// When the runtime returned a different execution than the one reserved (for example an
    /// idempotent start that deduplicated to an earlier run), the reservation moves to the key of
    /// the execution that will actually produce the outcome.
    pub(super) fn activate(&self, reserved: &ResultSessionKey, actual: &ResultSessionKey) -> bool {
        let mut entries = self.entries();
        let Some(mut reservation) = entries.remove(reserved) else {
            return false;
        };
        if reserved != actual && entries.contains_key(actual) {
            entries.insert(reserved.clone(), reservation);
            return false;
        }
        reservation.phase = ReservationPhase::Active;
        entries.insert(actual.clone(), reservation);
        tracing::debug!(
            event = "result_reservation_activated",
            rekeyed = reserved != actual,
            "terminal-result reservation became active"
        );
        true
    }

    /// Delivers the terminal outcome and removes the reservation.
    pub(super) fn complete(
        &self,
        key: &ResultSessionKey,
        response: pb::TakeExecutionResultResponse,
    ) -> bool {
        self.send(key, Ok(response))
    }

    /// Fails the waiter with `error` and removes the reservation.
    pub(super) fn fail(&self, key: &ResultSessionKey, error: ControlError) -> bool {
        self.send(key, Err(error))
    }

    /// Removes the reservation without an outcome; its waiter observes `Unavailable`.
    pub(super) fn discard(&self, key: &ResultSessionKey) -> bool {
        let removed = self.entries().remove(key).is_some();
        if removed {
            Metrics::result_reservations(-1);
        }
        removed
    }

    pub(super) fn clear(&self) {
        let count = {
            let mut entries = self.entries();
            let count = entries.len();
            entries.clear();
            count
        };
        if count > 0 {
            let delta = i64::try_from(count).unwrap_or(i64::MAX);
            Metrics::result_reservations(-delta);
        }
    }

    #[must_use]
    pub(super) fn contains(&self, key: &ResultSessionKey) -> bool {
        self.entries().contains_key(key)
    }

    #[cfg(any(test, feature = "memory-diagnostics"))]
    #[must_use]
    pub(super) fn len(&self) -> usize {
        self.entries().len()
    }

    /// Waits until a reservation exists for `key`, bounded by `timeout`.
    ///
    /// # Errors
    ///
    /// Returns `Unavailable` when no subscriber registers before the timeout.
    pub(super) async fn wait_registered(
        &self,
        key: &ResultSessionKey,
        timeout: Duration,
    ) -> Result<(), ControlError> {
        let registered = async {
            loop {
                let notified = self.registered.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.contains(key) {
                    return;
                }
                notified.await;
            }
        };
        TimeTimeout(timeout, registered).await.map_err(|_| {
            ControlError::new(
                ControlErrorCode::Unavailable,
                "collect_result requires an active TakeExecutionResult subscription",
            )
        })
    }

    fn reserved_phase(&self) -> ReservationPhase {
        ReservationPhase::Reserved {
            expires_at: Instant::now() + self.window.duration(),
        }
    }

    fn send(&self, key: &ResultSessionKey, result: TerminalResult) -> bool {
        let Some(reservation) = self.entries().remove(key) else {
            return false;
        };
        Metrics::result_reservations(-1);
        reservation.sender.send(result).is_ok()
    }

    fn deadline(&self, key: &ResultSessionKey, token: u64) -> Option<Instant> {
        self.entries()
            .get(key)
            .filter(|reservation| reservation.token == token)
            .and_then(|reservation| match reservation.phase {
                ReservationPhase::Reserved { expires_at } => Some(expires_at),
                ReservationPhase::Active => None,
            })
    }

    fn restart_window(&self, key: &ResultSessionKey, token: u64) {
        let phase = self.reserved_phase();
        if let Some(reservation) = self
            .entries()
            .get_mut(key)
            .filter(|reservation| reservation.token == token)
        {
            reservation.phase = phase;
        }
    }

    fn expire(&self, key: &ResultSessionKey, token: u64, now: Instant) -> bool {
        let mut entries = self.entries();
        let expired = entries.get(key).is_some_and(|reservation| {
            reservation.token == token
                && matches!(
                    reservation.phase,
                    ReservationPhase::Reserved { expires_at } if expires_at <= now
                )
        });
        if expired {
            entries.remove(key);
        }
        drop(entries);
        if expired {
            Metrics::result_reservations(-1);
        }
        expired
    }

    fn release(&self, key: &ResultSessionKey, token: u64) -> bool {
        let mut entries = self.entries();
        let owned = entries
            .get(key)
            .is_some_and(|reservation| reservation.token == token);
        if owned {
            entries.remove(key);
        }
        drop(entries);
        if owned {
            Metrics::result_reservations(-1);
        }
        owned
    }

    fn entries(&self) -> MutexGuard<'_, BTreeMap<ResultSessionKey, Reservation>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// RAII owner of one reservation; dropping it removes only the entry with its own token.
pub(super) struct ResultSubscription {
    reservations: Arc<ResultReservations>,
    key: ResultSessionKey,
    token: u64,
    receiver: oneshot::Receiver<TerminalResult>,
}

impl ResultSubscription {
    /// Bounds an active reservation by the reservation window again.
    ///
    /// Used when the execution observed as running finished before the reservation existed, so
    /// no monitor will deliver to it.
    pub(super) fn restart_window(&self) {
        self.reservations.restart_window(&self.key, self.token);
    }

    /// Waits for the terminal outcome, or for the reservation window to expire before a start.
    pub(super) async fn wait(mut self) -> TerminalResult {
        loop {
            let Some(expires_at) = self.reservations.deadline(&self.key, self.token) else {
                return Self::received((&mut self.receiver).await);
            };
            tokio::select! {
                received = &mut self.receiver => return Self::received(received),
                () = TimeSleepUntil(expires_at) => {
                    if self.reservations.expire(&self.key, self.token, Instant::now()) {
                        return Err(ControlError::new(
                            ControlErrorCode::NotFound,
                            "no execution started before the terminal-result reservation expired",
                        ));
                    }
                }
            }
        }
    }

    fn received(received: Result<TerminalResult, RecvError>) -> TerminalResult {
        received.unwrap_or_else(|_| {
            Err(ControlError::new(
                ControlErrorCode::Unavailable,
                "the terminal result was discarded before it could be delivered",
            ))
        })
    }
}

impl Drop for ResultSubscription {
    fn drop(&mut self) {
        self.reservations.release(&self.key, self.token);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::Instant as TimeInstant;
    use tokio::time::advance as TimeAdvance;

    use crate::domain::error::CoreError;
    use crate::protocol_impl::control::{ControlError, ControlErrorCode};
    use crate::protocol_impl::embedded_host::ResultSessionKey;
    use crate::protocol_impl::embedded_host::result_reservations::{
        ReservationStart, ResultReservationWindow, ResultReservations,
    };
    use crate::protocol_impl::flektor_control_v1 as pb;

    fn key(execution_id: &str) -> ResultSessionKey {
        (
            "test-org".into(),
            "test".into(),
            "local".into(),
            execution_id.into(),
            "run-0".into(),
        )
    }

    fn reservations(capacity: usize) -> Arc<ResultReservations> {
        Arc::new(ResultReservations::new(
            ResultReservationWindow::try_from(ResultReservationWindow::MIN_MILLIS)
                .expect("minimum window"),
            capacity,
        ))
    }

    fn response(status: &str) -> pb::TakeExecutionResultResponse {
        pb::TakeExecutionResultResponse {
            status: status.into(),
            ..Default::default()
        }
    }

    #[test]
    fn result_reservation_window_rejects_out_of_range_values_with_invalid_command() {
        // Act
        let below = ResultReservationWindow::try_from(999);
        let above = ResultReservationWindow::try_from(60_001);

        // Assert
        assert!(matches!(below, Err(CoreError::InvalidCommand { .. })));
        assert!(matches!(above, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn result_reservation_window_accepts_its_bounds_and_defaults_to_five_seconds() {
        // Act
        let minimum = ResultReservationWindow::try_from(1_000).expect("minimum");
        let maximum = ResultReservationWindow::try_from(60_000).expect("maximum");
        let absent = ResultReservationWindow::from_optional_millis(None).expect("default");

        // Assert
        assert_eq!(minimum.as_millis(), 1_000);
        assert_eq!(maximum.as_millis(), 60_000);
        assert_eq!(absent.duration(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn an_orphan_reservation_expires_with_not_found_after_the_window() {
        // Arrange
        let reservations = reservations(4);
        let subscription = reservations
            .reserve(key("orphan"), ReservationStart::AwaitingStart)
            .expect("reserve");

        // Act
        let started_at = TimeInstant::now();
        let error = subscription
            .wait()
            .await
            .expect_err("orphan reservation expires");

        // Assert
        assert_eq!(error.code, ControlErrorCode::NotFound);
        assert_eq!(started_at.elapsed(), Duration::from_millis(1_000));
        assert_eq!(reservations.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_active_reservation_outlives_the_window_until_completion() {
        // Arrange
        let reservations = reservations(4);
        let subscription = reservations
            .reserve(key("active"), ReservationStart::AwaitingStart)
            .expect("reserve");
        assert!(reservations.activate(&key("active"), &key("active")));
        let waiter = tokio::spawn(subscription.wait());
        TaskYieldNow().await;
        TimeAdvance(Duration::from_secs(120)).await;

        // Act
        let delivered = reservations.complete(&key("active"), response("succeeded"));
        let outcome = waiter
            .await
            .expect("waiter task")
            .expect("terminal outcome");

        // Assert
        assert!(delivered);
        assert_eq!(outcome.status, "succeeded");
        assert_eq!(reservations.len(), 0);
    }

    #[test]
    fn an_abandoned_subscription_removes_only_its_own_registration() {
        // Arrange
        let reservations = reservations(4);
        let stale = reservations
            .reserve(key("shared"), ReservationStart::Running)
            .expect("first reservation");
        assert!(reservations.discard(&key("shared")));
        let current = reservations
            .reserve(key("shared"), ReservationStart::Running)
            .expect("second reservation");

        // Act
        drop(stale);

        // Assert
        assert!(reservations.contains(&key("shared")));
        drop(current);
        assert!(!reservations.contains(&key("shared")));
    }

    #[test]
    fn a_second_reservation_for_the_same_execution_conflicts() {
        // Arrange
        let reservations = reservations(4);
        let _first = reservations
            .reserve(key("duplicate"), ReservationStart::Running)
            .expect("first reservation");

        // Act
        let second = reservations.reserve(key("duplicate"), ReservationStart::Running);

        // Assert
        assert_eq!(
            second.err().map(|error| error.code),
            Some(ControlErrorCode::Conflict)
        );
    }

    #[test]
    fn the_registry_rejects_reservations_beyond_its_capacity() {
        // Arrange
        let reservations = reservations(1);
        let _first = reservations
            .reserve(key("first"), ReservationStart::Running)
            .expect("first reservation");

        // Act
        let second = reservations.reserve(key("second"), ReservationStart::Running);

        // Assert
        assert_eq!(
            second.err().map(|error| error.code),
            Some(ControlErrorCode::ResourceExhausted)
        );
    }

    #[tokio::test]
    async fn a_failed_start_fails_the_waiter_and_removes_the_reservation() {
        // Arrange
        let reservations = reservations(4);
        let subscription = reservations
            .reserve(key("failed-start"), ReservationStart::AwaitingStart)
            .expect("reserve");

        // Act
        let failed = reservations.fail(
            &key("failed-start"),
            ControlError::new(ControlErrorCode::NotFound, "start failed"),
        );
        let error = subscription.wait().await.expect_err("waiter is failed");

        // Assert
        assert!(failed);
        assert_eq!(error.code, ControlErrorCode::NotFound);
        assert!(!reservations.contains(&key("failed-start")));
    }

    #[test]
    fn activation_moves_the_reservation_to_the_started_execution() {
        // Arrange
        let reservations = reservations(4);
        let _subscription = reservations
            .reserve(key("requested"), ReservationStart::AwaitingStart)
            .expect("reserve");

        // Act
        let activated = reservations.activate(&key("requested"), &key("deduplicated"));

        // Assert
        assert!(activated);
        assert!(!reservations.contains(&key("requested")));
        assert!(reservations.contains(&key("deduplicated")));
    }

    #[tokio::test]
    async fn waiting_for_a_registration_returns_once_a_subscriber_reserves() {
        // Arrange
        let reservations = reservations(4);
        let waiting = Arc::clone(&reservations);
        let registration = tokio::spawn(async move {
            waiting
                .wait_registered(&key("registered"), Duration::from_secs(5))
                .await
        });
        TaskYieldNow().await;

        // Act
        let _subscription = reservations
            .reserve(key("registered"), ReservationStart::AwaitingStart)
            .expect("reserve");
        let registered = registration.await.expect("registration task");

        // Assert
        assert!(registered.is_ok());
    }
}
