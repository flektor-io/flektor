use crate::contracts::telemetry::Metrics;
use crate::domain::context::ExecutorSlot;
use crate::policy::admission::{AdmissionController, AdmissionPermit};
use crate::sync::{Arc, Mutex};
use std::future::Future;
use std::pin::Pin;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::Notify;

static SUSPENDED_SLOTS: AtomicUsize = AtomicUsize::new(0);

struct SlotState {
    suspensions: usize,
    permit: Option<AdmissionPermit>,
    #[cfg(any(test, feature = "campaign-metrics"))]
    held_since: Option<Instant>,
    #[cfg(any(test, feature = "campaign-metrics"))]
    released_since: Option<Instant>,
    reacquiring: bool,
    finished: bool,
}

pub(crate) struct DeliverySlot {
    controller: Arc<AdmissionController>,
    state: Mutex<SlotState>,
    reacquired: Notify,
}

struct ReacquireGuard<'a> {
    slot: &'a DeliverySlot,
}

impl Drop for ReacquireGuard<'_> {
    fn drop(&mut self) {
        self.slot
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reacquiring = false;
        self.slot.reacquired.notify_waiters();
    }
}

impl DeliverySlot {
    #[cfg(any(test, feature = "campaign-metrics"))]
    fn record_held_since(started: Option<Instant>) {
        if let Some(started) = started {
            Metrics::executor_slot_held_observed(started.elapsed());
        }
    }

    #[cfg(any(test, feature = "campaign-metrics"))]
    fn record_released_since(started: Option<Instant>) {
        if let Some(started) = started {
            Metrics::executor_slot_released_observed(started.elapsed());
        }
    }

    #[cfg(any(test, feature = "campaign-metrics"))]
    fn record_reacquired(state: &mut SlotState) {
        state.held_since = Some(Instant::now());
        Self::record_released_since(state.released_since.take());
    }

    #[cfg(any(test, feature = "campaign-metrics"))]
    fn record_finished(state: &mut SlotState) {
        Self::record_held_since(state.held_since.take());
        Self::record_released_since(state.released_since.take());
    }

    pub(crate) fn new(controller: Arc<AdmissionController>, permit: AdmissionPermit) -> Arc<Self> {
        Arc::new(Self {
            controller,
            state: Mutex::new(SlotState {
                suspensions: 0,
                permit: Some(permit),
                #[cfg(any(test, feature = "campaign-metrics"))]
                held_since: Some(Instant::now()),
                #[cfg(any(test, feature = "campaign-metrics"))]
                released_since: None,
                reacquiring: false,
                finished: false,
            }),
            reacquired: Notify::new(),
        })
    }

    async fn claim_reacquisition(&self) -> Option<ReacquireGuard<'_>> {
        loop {
            let notified = self.reacquired.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.finished || state.suspensions > 0 || state.permit.is_some() {
                    return None;
                }
                if !state.reacquiring {
                    state.reacquiring = true;
                    return Some(ReacquireGuard { slot: self });
                }
            }
            notified.await;
        }
    }

    async fn reacquire(&self) {
        let Some(_guard) = self.claim_reacquisition().await else {
            return;
        };
        let started = Instant::now();
        let permit = self.controller.acquire_resume().await;
        Metrics::worker_resume_wait(started.elapsed().as_secs_f64());
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.finished && state.suspensions == 0 && state.permit.is_none() {
            state.permit = Some(permit);
            #[cfg(any(test, feature = "campaign-metrics"))]
            Self::record_reacquired(&mut state);
        } else {
            drop(permit);
        }
    }

    /// Releases the held permit when the delivery ends, even while clones of its context remain
    /// alive in detached tasks, and turns every later slot operation into a no-op.
    pub(crate) fn finish(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.finished = true;
        if state.suspensions > 0 {
            state.suspensions = 0;
            Self::mark_resumed();
        }
        #[cfg(any(test, feature = "campaign-metrics"))]
        Self::record_finished(&mut state);
        drop(state.permit.take());
        drop(state);
        self.reacquired.notify_waiters();
    }

    fn mark_suspended() {
        let suspended = SUSPENDED_SLOTS.fetch_add(1, Ordering::AcqRel) + 1;
        Metrics::worker_suspended(suspended);
    }

    fn mark_resumed() {
        let suspended = SUSPENDED_SLOTS.fetch_sub(1, Ordering::AcqRel) - 1;
        Metrics::worker_suspended(suspended);
    }
}

impl Drop for DeliverySlot {
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        if state.suspensions > 0 {
            Self::mark_resumed();
        }
        #[cfg(any(test, feature = "campaign-metrics"))]
        Self::record_finished(state);
    }
}

impl ExecutorSlot for DeliverySlot {
    fn suspend(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.finished {
            return;
        }
        state.suspensions += 1;
        if state.suspensions == 1 {
            Self::mark_suspended();
            #[cfg(any(test, feature = "campaign-metrics"))]
            {
                state.released_since = Some(Instant::now());
                let held_since = state.held_since.take();
                drop(state.permit.take());
                drop(state);
                Self::record_held_since(held_since);
            }
            #[cfg(not(any(test, feature = "campaign-metrics")))]
            drop(state.permit.take());
        }
    }

    fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.finished || state.suspensions == 0 {
                    return;
                }
                state.suspensions -= 1;
                if state.suspensions > 0 {
                    return;
                }
                Self::mark_resumed();
            }
            self.reacquire().await;
        })
    }

    fn ensure_held(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.finished {
                    return;
                }
                if state.suspensions > 0 {
                    state.suspensions = 0;
                    Self::mark_resumed();
                }
                if state.permit.is_some() {
                    return;
                }
            }
            self.reacquire().await;
        })
    }
}

#[cfg(test)]
mod parallel_body_tests;

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutorSlot;
    use crate::policy::admission::{
        AdmissionConfig, AdmissionController, AdmissionPermit, ResourceRequest,
    };
    use crate::worker::slot::{DeliverySlot, SUSPENDED_SLOTS};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::sync::Mutex;
    use tokio::task::{JoinHandle, yield_now};
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    static SERIAL: Mutex<()> = Mutex::const_new(());

    async fn held_slot() -> (Arc<AdmissionController>, Arc<DeliverySlot>) {
        let controller =
            AdmissionController::new(AdmissionConfig::fixed(1)).expect("admission controller");
        let permit = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .expect("initial permit");
        let slot = DeliverySlot::new(Arc::clone(&controller), permit);
        (controller, slot)
    }

    #[tokio::test]
    async fn suspend_releases_and_resume_reacquires_the_permit() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;
        let before = controller.permits_in_use();

        // Act
        slot.suspend();
        let suspended = controller.permits_in_use();
        {
            let suspended_timing = slot.state.lock().unwrap();
            assert!(suspended_timing.held_since.is_none());
            assert!(suspended_timing.released_since.is_some());
        }
        slot.resume().await;
        let resumed = controller.permits_in_use();
        let resumed_timing = slot.state.lock().unwrap();
        assert!(resumed_timing.held_since.is_some());
        assert!(resumed_timing.released_since.is_none());

        // Assert
        assert_eq!((before, suspended, resumed), (1, 0, 1));
    }

    #[tokio::test]
    async fn nested_suspensions_release_once_and_reacquire_once() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;

        // Act
        slot.suspend();
        slot.suspend();
        slot.resume().await;
        let after_first_resume = controller.permits_in_use();
        slot.resume().await;
        let after_second_resume = controller.permits_in_use();

        // Assert
        assert_eq!((after_first_resume, after_second_resume), (0, 1));
    }

    #[tokio::test]
    async fn ensure_held_reacquires_after_a_dropped_resume() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;
        slot.suspend();

        // Act
        slot.ensure_held().await;

        // Assert
        assert_eq!(controller.permits_in_use(), 1);
    }

    #[tokio::test]
    async fn resume_without_a_suspension_keeps_the_single_permit() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;

        // Act
        slot.resume().await;
        slot.ensure_held().await;

        // Assert
        assert_eq!(controller.permits_in_use(), 1);
    }

    async fn blocked_resume() -> (
        Arc<AdmissionController>,
        Arc<DeliverySlot>,
        AdmissionPermit,
        JoinHandle<()>,
    ) {
        let (controller, slot) = held_slot().await;
        slot.suspend();
        let blocker = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .expect("blocking permit");
        let pending = Arc::clone(&slot);
        let first = tokio::spawn(async move { pending.resume().await });
        yield_now().await;
        (controller, slot, blocker, first)
    }

    #[tokio::test]
    async fn a_second_resume_waits_for_the_in_flight_reacquisition() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot, blocker, first) = blocked_resume().await;
        slot.suspend();
        let overlapping = Arc::clone(&slot);
        let second = tokio::spawn(async move { overlapping.resume().await });
        yield_now().await;

        // Act
        drop(blocker);
        let finished = timeout(Duration::from_secs(2), async {
            let _ = tokio::join!(first, second);
        })
        .await;

        // Assert
        assert!(finished.is_ok());
        assert_eq!(controller.permits_in_use(), 1);
    }

    #[tokio::test]
    async fn ensure_held_waits_for_an_in_flight_resume() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot, blocker, first) = blocked_resume().await;
        let overlapping = Arc::clone(&slot);
        let ensure = tokio::spawn(async move { overlapping.ensure_held().await });
        yield_now().await;

        // Act
        drop(blocker);
        let finished = timeout(Duration::from_secs(2), async {
            let _ = tokio::join!(first, ensure);
        })
        .await;

        // Assert
        assert!(finished.is_ok());
        assert_eq!(controller.permits_in_use(), 1);
    }

    #[tokio::test]
    async fn concurrent_suspend_resume_pairs_at_saturation_complete() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;
        let first = Arc::clone(&slot);
        let second = Arc::clone(&slot);

        // Act
        let finished = timeout(Duration::from_secs(5), async {
            let first = tokio::spawn(async move {
                first.suspend();
                first.resume().await;
            });
            let second = tokio::spawn(async move {
                second.suspend();
                second.resume().await;
            });
            let _ = tokio::join!(first, second);
        })
        .await;
        slot.ensure_held().await;

        // Assert
        assert!(finished.is_ok());
        assert_eq!(controller.permits_in_use(), 1);
    }

    #[tokio::test]
    async fn dropping_a_suspended_slot_restores_the_suspended_count() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (_controller, slot) = held_slot().await;
        let before = SUSPENDED_SLOTS.load(Ordering::Acquire);
        slot.suspend();

        // Act
        drop(slot);

        // Assert
        assert_eq!(SUSPENDED_SLOTS.load(Ordering::Acquire), before);
    }

    #[tokio::test]
    async fn finish_releases_the_permit_while_a_clone_is_alive() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;
        let retained = Arc::clone(&slot);

        // Act
        slot.finish();
        drop(slot);
        let after_finish = controller.permits_in_use();
        retained.ensure_held().await;
        let after_ensure_held = controller.permits_in_use();

        // Assert
        assert_eq!((after_finish, after_ensure_held), (0, 0));
    }

    #[tokio::test]
    async fn finish_restores_the_suspended_count_and_ignores_later_suspensions() {
        let _serial = SERIAL.lock().await;
        // Arrange
        let (controller, slot) = held_slot().await;
        let before = SUSPENDED_SLOTS.load(Ordering::Acquire);
        slot.suspend();

        // Act
        slot.finish();
        let after_finish = SUSPENDED_SLOTS.load(Ordering::Acquire);
        slot.suspend();
        slot.resume().await;
        let after_late_calls = SUSPENDED_SLOTS.load(Ordering::Acquire);

        // Assert
        assert_eq!((after_finish, after_late_calls), (before, before));
        assert_eq!(controller.permits_in_use(), 0);
    }
}
