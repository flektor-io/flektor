use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use tokio::sync::oneshot;

use crate::contracts::ports::{JobQueue, ScheduleRequest, SchedulerAdapter};
use crate::domain::context::{
    DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload};
use crate::domain::utils::Component;

/// Schedules volatile wake jobs while the owning process remains alive.
///
/// This adapter intentionally keeps no restart state. A new Host starts with an empty scheduler,
/// which matches the in-memory execution profile.
pub struct InMemoryScheduler {
    queue: Arc<dyn JobQueue>,
    pending: Arc<Mutex<Timers>>,
}

#[derive(Default)]
struct Timers {
    by_id: HashMap<String, PendingTimer>,
    by_execution: HashMap<ExecutionRef, HashSet<String>>,
}

impl Timers {
    fn insert(&mut self, schedule_id: String, timer: PendingTimer) {
        self.by_execution
            .entry(timer.execution.clone())
            .or_default()
            .insert(schedule_id.clone());
        self.by_id.insert(schedule_id, timer);
    }

    fn remove(&mut self, schedule_id: &str) -> Option<PendingTimer> {
        let timer = self.by_id.remove(schedule_id)?;
        if let Some(ids) = self.by_execution.get_mut(&timer.execution) {
            ids.remove(schedule_id);
            if ids.is_empty() {
                self.by_execution.remove(&timer.execution);
            }
        }
        Some(timer)
    }
}

/// A scheduled wake that has not fired yet, owned by one execution.
struct PendingTimer {
    execution: ExecutionRef,
    cancel: oneshot::Sender<()>,
}

impl PendingTimer {
    fn cancel(self) {
        let _ = self.cancel.send(());
    }
}

impl InMemoryScheduler {
    pub fn new(queue: Arc<dyn JobQueue>) -> Arc<Self> {
        Arc::new(Self {
            queue,
            pending: Arc::new(Mutex::new(Timers::default())),
        })
    }

    fn schedule_id(request: &ScheduleRequest) -> Result<String, CoreError> {
        let fingerprint = Component::fingerprint(&(
            &request.execution,
            &request.invocation_id,
            &request.node_id,
            &request.wake_at,
            &request.payload,
        ))?;
        Ok(format!("schedule-{fingerprint}"))
    }

    /// Cancels every pending wake owned by `execution` and returns how many were released.
    pub(crate) fn cancel_execution(&self, execution: &ExecutionRef) -> Result<usize, CoreError> {
        let cancelled = {
            let mut timers = self.pending.lock().map_err(|_| Self::poisoned())?;
            let Some(ids) = timers.by_execution.remove(execution) else {
                return Ok(0);
            };
            ids.into_iter()
                .filter_map(|schedule_id| timers.by_id.remove(&schedule_id))
                .collect::<Vec<_>>()
        };
        let released = cancelled.len();
        cancelled.into_iter().for_each(PendingTimer::cancel);
        Ok(released)
    }

    pub(crate) fn pending_for(&self, execution: &ExecutionRef) -> Result<usize, CoreError> {
        Ok(self
            .pending
            .lock()
            .map_err(|_| Self::poisoned())?
            .by_execution
            .get(execution)
            .map_or(0, HashSet::len))
    }

    fn poisoned() -> CoreError {
        CoreError::Message {
            message: "in-memory scheduler lock poisoned".into(),
        }
    }
}

impl Drop for InMemoryScheduler {
    fn drop(&mut self) {
        if let Ok(mut timers) = self.pending.lock() {
            timers.by_execution.clear();
            timers.by_id.drain().for_each(|(_, timer)| timer.cancel());
        }
    }
}

#[async_trait]
impl SchedulerAdapter for InMemoryScheduler {
    async fn schedule(
        &self,
        context: &NodeContext,
        _resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        request.execution.validate()?;
        Component::validate(&request.invocation_id, "schedule invocation id")?;
        Component::validate(&request.node_id, "schedule node id")?;

        let schedule_id = Self::schedule_id(&request)?;
        let (cancel, cancelled) = oneshot::channel();
        {
            let mut timers = self.pending.lock().map_err(|_| Self::poisoned())?;
            if timers.by_id.contains_key(&schedule_id) {
                return Ok(schedule_id);
            }
            timers.insert(
                schedule_id.clone(),
                PendingTimer {
                    execution: request.execution.clone(),
                    cancel,
                },
            );
        }

        let queue = Arc::clone(&self.queue);
        let pending = Arc::clone(&self.pending);
        let task_schedule_id = schedule_id.clone();
        let schedule_context = context.clone();
        let delay = (request.wake_at - context.now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: request.execution,
            invocation_id: InvocationId::new(request.invocation_id)?,
            namespace: context.execution.namespace.clone(),
            environment: context.execution.environment.clone(),
            enqueued_at: Some(context.now()),
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(schedule_id.clone())?,
            node: JobNodeRef::try_from(request.node)?,
            kind: JobKind::Wake {
                reason: WakeReason::Timer,
                payload: WakePayload::from_event(request.payload),
            },
        };

        tokio::spawn(async move {
            tokio::select! {
                () = TimeSleep(delay) => {
                    if let Ok(mut timers) = pending.lock() {
                        timers.remove(&task_schedule_id);
                    }
                    let _ = queue.enqueue(&schedule_context, job).await;
                }
                _ = cancelled => {
                    if let Ok(mut timers) = pending.lock() {
                        timers.remove(&task_schedule_id);
                    }
                }
            }
        });
        Ok(schedule_id)
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        schedule_id: &str,
    ) -> Result<(), CoreError> {
        let timer = self
            .pending
            .lock()
            .map_err(|_| Self::poisoned())?
            .remove(schedule_id);
        if let Some(timer) = timer {
            timer.cancel();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration as ChronoDuration, Utc};
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::advance as TimeAdvance;
    use tokio::time::timeout as TimeTimeout;

    use super::{InMemoryScheduler, PendingTimer};
    use crate::contracts::ports::{ScheduleRequest, SchedulerAdapter};
    use crate::domain::context::{ExecutionRef, NodeContext};
    use crate::domain::node::NodeDefinition;
    use crate::domain::utils::JsonMap;
    use crate::local::volatile::VolatileJobQueue;
    use std::time::Duration;
    use tokio::sync::oneshot;

    fn request(execution: &ExecutionRef, node_id: &str) -> ScheduleRequest {
        ScheduleRequest {
            execution: execution.clone(),
            invocation_id: "invocation".into(),
            node_id: node_id.into(),
            node: NodeDefinition {
                id: node_id.into(),
                ..NodeDefinition::default()
            },
            wake_at: Utc::now() + ChronoDuration::hours(1),
            payload: JsonMap::new(),
        }
    }

    #[tokio::test]
    async fn cancelling_an_execution_releases_only_its_pending_timers() {
        // Arrange
        let scheduler = InMemoryScheduler::new(VolatileJobQueue::new(8));
        let owner = ExecutionRef::new("timer-owner", "run-0").expect("owner execution");
        let other = ExecutionRef::new("timer-other", "run-0").expect("other execution");
        let context = NodeContext::new();
        for request in [
            request(&owner, "first"),
            request(&owner, "second"),
            request(&other, "first"),
        ] {
            scheduler
                .schedule(&context, None, request)
                .await
                .expect("schedule timer");
        }

        // Act
        let released = scheduler
            .cancel_execution(&owner)
            .expect("cancel owner timers");

        // Assert
        assert_eq!(released, 2);
        assert_eq!(scheduler.pending_for(&owner).expect("owner timers"), 0);
        assert_eq!(scheduler.pending_for(&other).expect("other timers"), 1);
    }

    #[tokio::test]
    async fn cancelling_an_execution_twice_releases_nothing_the_second_time() {
        // Arrange
        let scheduler = InMemoryScheduler::new(VolatileJobQueue::new(8));
        let owner = ExecutionRef::new("timer-idempotent", "run-0").expect("owner execution");
        scheduler
            .schedule(&NodeContext::new(), None, request(&owner, "only"))
            .await
            .expect("schedule timer");
        let first = scheduler.cancel_execution(&owner).expect("first cancel");

        // Act
        let second = scheduler.cancel_execution(&owner).expect("second cancel");

        // Assert
        assert_eq!(first, 1);
        assert_eq!(second, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fired_timer_removes_both_scheduler_indexes() {
        let scheduler = InMemoryScheduler::new(VolatileJobQueue::new(8));
        let owner = ExecutionRef::new("timer-fired", "run-0").expect("owner execution");
        let context = NodeContext::new();
        let mut request = request(&owner, "soon");
        request.wake_at = context.now() + ChronoDuration::milliseconds(20);
        scheduler
            .schedule(&context, None, request)
            .await
            .expect("schedule timer");

        TaskYieldNow().await;
        TimeAdvance(Duration::from_millis(20)).await;
        TimeTimeout(Duration::from_secs(2), async {
            loop {
                if scheduler.pending_for(&owner).expect("owner timers") == 0 {
                    break;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("timer fires before timeout");
        let timers = scheduler.pending.lock().expect("timer lock");
        assert!(timers.by_id.is_empty());
        assert!(timers.by_execution.is_empty());
    }

    #[tokio::test]
    async fn cancelling_one_schedule_updates_only_its_indexes() {
        let scheduler = InMemoryScheduler::new(VolatileJobQueue::new(8));
        let owner = ExecutionRef::new("timer-one-cancel", "run-0").expect("owner execution");
        let context = NodeContext::new();
        let first = scheduler
            .schedule(&context, None, request(&owner, "first"))
            .await
            .expect("schedule first timer");
        scheduler
            .schedule(&context, None, request(&owner, "second"))
            .await
            .expect("schedule second timer");

        scheduler
            .cancel(&context, None, &first)
            .await
            .expect("cancel one schedule");

        assert_eq!(scheduler.pending_for(&owner).expect("owner timers"), 1);
        let timers = scheduler.pending.lock().expect("timer lock");
        assert_eq!(timers.by_id.len(), 1);
        assert_eq!(
            timers.by_execution.get(&owner).map(|ids| ids.len()),
            Some(1)
        );
    }

    #[test]
    fn cancelling_one_execution_clears_its_bucket_among_ten_thousand_timers() {
        let scheduler = InMemoryScheduler::new(VolatileJobQueue::new(8));
        let owner = ExecutionRef::new("timer-large-owner", "run-0").expect("owner execution");
        let other = ExecutionRef::new("timer-large-other", "run-0").expect("other execution");
        {
            let mut timers = scheduler.pending.lock().expect("timer lock");
            for index in 0..10_000 {
                let execution = if index % 2 == 0 {
                    owner.clone()
                } else {
                    other.clone()
                };
                let (cancel, cancelled) = oneshot::channel();
                timers.insert(format!("timer-{index}"), PendingTimer { execution, cancel });
                drop(cancelled);
            }
        }

        assert_eq!(
            scheduler.pending_for(&owner).expect("owner timer count"),
            5_000
        );
        assert_eq!(
            scheduler.pending_for(&other).expect("other timer count"),
            5_000
        );
        assert_eq!(
            scheduler
                .cancel_execution(&owner)
                .expect("cancel owner timers"),
            5_000
        );
        assert_eq!(scheduler.pending_for(&owner).expect("owner timer count"), 0);
        assert_eq!(
            scheduler.pending_for(&other).expect("other timer count"),
            5_000
        );
        let timers = scheduler.pending.lock().expect("timer lock");
        assert_eq!(timers.by_id.len(), 5_000);
        assert_eq!(timers.by_execution.len(), 1);
        assert_eq!(
            timers.by_execution.get(&other).map(|ids| ids.len()),
            Some(5_000)
        );
    }
}
