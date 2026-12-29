use super::retained_payload::{JobPayloadBytes, RetainedPayloadBudget, job_payload_bytes};
use super::*;
use crate::contracts::telemetry::Metrics;
use std::collections::BinaryHeap as CollectionsBinaryHeap;
use std::ops::Bound::{Excluded, Unbounded};
#[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
use std::time::Instant as StdInstant;
use tokio::time::Instant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;

const START_QUEUE_WAIT: Duration = Duration::from_millis(250);

pub struct VolatileJobQueue {
    pub(super) jobs: Arc<Mutex<QueueState>>,
    capacity: Arc<AtomicUsize>,
    max_job_wait_ms: Arc<AtomicU64>,
    reserved: Arc<Mutex<usize>>,
    available: Arc<Notify>,
    space_available: Arc<Notify>,
    retained_payloads: Arc<RetainedPayloadBudget>,
    #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
    receive_diagnostics: Arc<ReceiveDiagnostics>,
}

type ExecutionQueueKey = (DateTime<Utc>, ExecutionRef);
type AgeQueueKey = (DateTime<Utc>, ExecutionRef, TransitionId, u64);

struct QueuedJob {
    job: Job,
    ready_at: DateTime<Utc>,
    due_at: Option<DateTime<Utc>>,
    sequence: u64,
    payload_bytes: usize,
}

impl QueuedJob {
    fn age_key(&self) -> AgeQueueKey {
        (
            self.ready_at,
            self.job.execution.clone(),
            self.job.transition_id.clone(),
            self.sequence,
        )
    }

    fn is_due(&self, now: DateTime<Utc>) -> bool {
        self.due_at.is_none_or(|due_at| due_at <= now)
    }
}

/// What the queue-level indexes need to know about one execution queue.
#[derive(Clone, Copy, PartialEq, Eq)]
struct ExecutionShape {
    immediate: bool,
    earliest_due: Option<DateTime<Utc>>,
}

/// The jobs of one execution in arrival order, split into jobs that are deliverable at once and
/// jobs that wait for a due time, so selection never visits a delayed job that is not due.
#[derive(Default)]
struct ExecutionJobs {
    jobs: BTreeMap<u64, QueuedJob>,
    immediate: BTreeSet<u64>,
    scheduled: BTreeSet<(DateTime<Utc>, u64)>,
}

impl ExecutionJobs {
    fn shape(&self) -> ExecutionShape {
        ExecutionShape {
            immediate: !self.immediate.is_empty(),
            earliest_due: self.scheduled.first().map(|(due_at, _)| *due_at),
        }
    }

    fn insert(&mut self, queued: QueuedJob) {
        match queued.due_at {
            Some(due_at) => self.scheduled.insert((due_at, queued.sequence)),
            None => self.immediate.insert(queued.sequence),
        };
        self.jobs.insert(queued.sequence, queued);
    }

    fn remove(&mut self, sequence: u64) -> Option<QueuedJob> {
        let queued = self.jobs.remove(&sequence)?;
        match queued.due_at {
            Some(due_at) => self.scheduled.remove(&(due_at, sequence)),
            None => self.immediate.remove(&sequence),
        };
        Some(queued)
    }

    /// Returns up to `limit` sequences of deliverable jobs in arrival order.
    fn due_sequences(&self, now: DateTime<Utc>, limit: usize) -> (Vec<u64>, usize) {
        let SmallestCandidates {
            selected: due_scheduled,
            examined: scheduled_examined,
        } = SmallestCandidates::select(
            self.scheduled
                .iter()
                .take_while(|(due_at, _)| *due_at <= now)
                .map(|(_, sequence)| *sequence),
            limit,
        );
        if due_scheduled.is_empty() {
            let immediate = self
                .immediate
                .iter()
                .take(limit)
                .copied()
                .collect::<Vec<_>>();
            let examined = immediate.len();
            return (immediate, examined);
        }
        let immediate = self
            .immediate
            .iter()
            .take(limit)
            .copied()
            .collect::<Vec<_>>();
        let mut merged = Vec::with_capacity(limit.min(self.jobs.len()));
        let mut immediate_index = 0;
        let mut scheduled_index = 0;
        while merged.len() < limit {
            let next = match (
                immediate.get(immediate_index),
                due_scheduled.get(scheduled_index),
            ) {
                (Some(ready), Some(timer)) if ready < timer => {
                    immediate_index += 1;
                    Some(*ready)
                }
                (Some(_), None) => {
                    let ready = immediate[immediate_index];
                    immediate_index += 1;
                    Some(ready)
                }
                (_, Some(timer)) => {
                    scheduled_index += 1;
                    Some(*timer)
                }
                (None, None) => None,
            };
            let Some(sequence) = next else {
                break;
            };
            merged.push(sequence);
        }
        (merged, scheduled_examined.saturating_add(immediate.len()))
    }
}

/// From this batch size a full sort is about as fast as the bounded heap.
const FULL_SORT_LIMIT: usize = 512;

/// The smallest candidates in ascending order and the number of candidates read to find them.
struct SmallestCandidates<T> {
    selected: Vec<T>,
    examined: usize,
}

impl<T: Ord> SmallestCandidates<T> {
    fn select(candidates: impl Iterator<Item = T>, limit: usize) -> Self {
        if limit == 0 {
            return Self {
                selected: Vec::new(),
                examined: 0,
            };
        }
        if limit >= FULL_SORT_LIMIT {
            let mut selected = candidates.collect::<Vec<_>>();
            let examined = selected.len();
            selected.sort_unstable();
            selected.truncate(limit);
            return Self { selected, examined };
        }
        if limit == 1 {
            let mut examined = 0usize;
            let smallest = candidates
                .inspect(|_| examined = examined.saturating_add(1))
                .min();
            return Self {
                selected: smallest.into_iter().collect(),
                examined,
            };
        }
        let mut largest_first = CollectionsBinaryHeap::with_capacity(limit);
        let mut examined = 0usize;
        for candidate in candidates {
            examined = examined.saturating_add(1);
            if largest_first.len() < limit {
                largest_first.push(candidate);
            } else if let Some(mut largest) = largest_first.peek_mut()
                && candidate < *largest
            {
                *largest = candidate;
            }
        }
        Self {
            selected: largest_first.into_sorted_vec(),
            examined,
        }
    }
}

#[derive(Default)]
pub(super) struct QueueState {
    executions: BTreeMap<ExecutionQueueKey, ExecutionJobs>,
    execution_keys: HashMap<ExecutionRef, ExecutionQueueKey>,
    age_order: BTreeSet<AgeQueueKey>,
    immediate_executions: BTreeSet<ExecutionQueueKey>,
    scheduled_executions: BTreeSet<(DateTime<Utc>, ExecutionQueueKey)>,
    scheduled_len: usize,
    next_sequence: u64,
    len: usize,
}

impl QueueState {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Job> {
        self.executions
            .values()
            .flat_map(|queue| queue.jobs.values().map(|queued| &queued.job))
    }

    /// Returns the earliest due time among the delayed jobs still queued.
    fn earliest_due_at(&self) -> Option<DateTime<Utc>> {
        self.scheduled_executions.first().map(|(due_at, _)| *due_at)
    }

    #[cfg(any(test, feature = "testing"))]
    fn scheduled_len(&self) -> usize {
        self.scheduled_len
    }

    fn push(
        &mut self,
        job: Job,
        payload_bytes: usize,
        queued_at: DateTime<Utc>,
        due_at: Option<DateTime<Utc>>,
    ) {
        let execution = job.execution.clone();
        let queue_key = self
            .execution_keys
            .get(&execution)
            .cloned()
            .unwrap_or_else(|| {
                let key = (queued_at, execution.clone());
                self.execution_keys.insert(execution.clone(), key.clone());
                key
            });
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        let queued = QueuedJob {
            job,
            ready_at: due_at.unwrap_or(queued_at),
            due_at,
            sequence,
            payload_bytes,
        };
        self.age_order.insert(queued.age_key());
        self.executions.entry(queue_key.clone()).or_default();
        self.with_execution(&queue_key, |queue| queue.insert(queued));
        if due_at.is_some() {
            self.scheduled_len = self.scheduled_len.saturating_add(1);
        }
        self.len = self.len.saturating_add(1);
    }

    /// Changes one execution queue and keeps the queue-level indexes and the empty-queue cleanup
    /// consistent with the result.
    fn with_execution<R>(
        &mut self,
        queue_key: &ExecutionQueueKey,
        change: impl FnOnce(&mut ExecutionJobs) -> R,
    ) -> Option<R> {
        let queue = self.executions.get_mut(queue_key)?;
        let before = queue.shape();
        let result = change(queue);
        let after = queue.shape();
        let empty = queue.jobs.is_empty();
        if before.immediate != after.immediate {
            if after.immediate {
                self.immediate_executions.insert(queue_key.clone());
            } else {
                self.immediate_executions.remove(queue_key);
            }
        }
        if before.earliest_due != after.earliest_due {
            if let Some(due_at) = before.earliest_due {
                self.scheduled_executions
                    .remove(&(due_at, queue_key.clone()));
            }
            if let Some(due_at) = after.earliest_due {
                self.scheduled_executions
                    .insert((due_at, queue_key.clone()));
            }
        }
        if empty {
            self.executions.remove(queue_key);
            self.execution_keys.remove(&queue_key.1);
        }
        Some(result)
    }

    fn remove_execution(&mut self, execution: &ExecutionRef) -> usize {
        let Some(queue_key) = self.execution_keys.get(execution).cloned() else {
            return 0;
        };
        let Some(queue) = self.executions.get(&queue_key) else {
            self.execution_keys.remove(execution);
            return 0;
        };
        let sequences: Vec<u64> = queue
            .jobs
            .values()
            .filter(|queued| !matches!(queued.job.kind, JobKind::PublishEvent))
            .map(|queued| queued.sequence)
            .collect();
        let mut removed_payload_bytes = 0usize;
        for sequence in sequences {
            if let Some(queued) = self.take_at(&queue_key, sequence) {
                removed_payload_bytes = removed_payload_bytes.saturating_add(queued.payload_bytes);
            }
        }
        removed_payload_bytes
    }

    fn take_at(&mut self, queue_key: &ExecutionQueueKey, sequence: u64) -> Option<QueuedJob> {
        let queued = self
            .with_execution(queue_key, |queue| queue.remove(sequence))
            .flatten()?;
        self.age_order.remove(&queued.age_key());
        if queued.due_at.is_some() {
            self.scheduled_len = self.scheduled_len.saturating_sub(1);
        }
        self.len = self.len.saturating_sub(1);
        Some(queued)
    }

    fn oldest_aged_ready(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        entries_examined: &mut usize,
    ) -> Option<(ExecutionQueueKey, u64)> {
        for (ready_at, execution, _, sequence) in &self.age_order {
            if *ready_at > cutoff {
                break;
            }
            let queue_key = self.execution_keys.get(execution)?;
            let queue = self.executions.get(queue_key)?;
            let Some(queued) = queue.jobs.get(sequence) else {
                continue;
            };
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            {
                *entries_examined = entries_examined.saturating_add(1);
            }
            if queued.is_due(now) {
                return Some((queue_key.clone(), *sequence));
            }
        }
        None
    }

    /// Returns the first execution queue after `after`, in admission order, that holds a
    /// deliverable job: a queue with an immediate job or one whose earliest timer is due.
    fn next_due_execution(
        &self,
        after: Option<&ExecutionQueueKey>,
        due_timers: &[ExecutionQueueKey],
    ) -> Option<ExecutionQueueKey> {
        let from_immediate = match after {
            Some(key) => self
                .immediate_executions
                .range((Excluded(key), Unbounded))
                .next(),
            None => self.immediate_executions.iter().next(),
        };
        let from_timers = match after {
            Some(key) => due_timers.get(due_timers.partition_point(|candidate| candidate <= key)),
            None => due_timers.first(),
        };
        match (from_immediate, from_timers) {
            (Some(ready), Some(timer)) => Some(ready.min(timer).clone()),
            (Some(key), None) | (None, Some(key)) => Some(key.clone()),
            (None, None) => None,
        }
    }

    fn select_due(
        &mut self,
        limit: usize,
        now: DateTime<Utc>,
        max_job_wait: Duration,
    ) -> QueueSelection<QueuedJob> {
        let queued_count = self.len;
        let mut selected = Vec::with_capacity(limit.min(queued_count));
        let wait = ChronoDuration::from_std(max_job_wait).unwrap_or(ChronoDuration::MAX);
        let cutoff = now
            .checked_sub_signed(wait)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        let mut entries_examined = 0usize;

        while selected.len() < limit {
            let oldest_aged_ready = self.oldest_aged_ready(
                cutoff,
                now,
                #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
                &mut entries_examined,
            );
            let Some((queue_key, sequence)) = oldest_aged_ready else {
                break;
            };
            if let Some(queued) = self.take_at(&queue_key, sequence) {
                selected.push(queued);
            }
        }

        if selected.len() < limit {
            let remaining = limit.saturating_sub(selected.len());
            let SmallestCandidates {
                selected: due_timers,
                examined: _due_keys_examined,
            } = SmallestCandidates::select(
                self.scheduled_executions
                    .iter()
                    .take_while(|(due_at, _)| *due_at <= now)
                    .map(|(_, queue_key)| queue_key),
                remaining,
            );
            // Taking jobs changes the index, so only the selected keys leave it as copies.
            let due_timers = due_timers.into_iter().cloned().collect::<Vec<_>>();
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            {
                entries_examined = entries_examined.saturating_add(_due_keys_examined);
            }
            let mut after_key = None;
            while selected.len() < limit {
                let Some(queue_key) = self.next_due_execution(after_key.as_ref(), &due_timers)
                else {
                    break;
                };
                after_key = Some(queue_key.clone());
                let remaining = limit.saturating_sub(selected.len());
                let Some((sequences, _candidates_examined)) = self
                    .executions
                    .get(&queue_key)
                    .map(|queue| queue.due_sequences(now, remaining))
                else {
                    continue;
                };
                #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
                {
                    entries_examined = entries_examined.saturating_add(_candidates_examined);
                }
                for sequence in sequences {
                    if let Some(queued) = self.take_at(&queue_key, sequence) {
                        selected.push(queued);
                    }
                }
            }
        }

        QueueSelection {
            selected,
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            entries_examined,
        }
    }
}

#[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
#[derive(Default)]
struct ReceiveDiagnostics {
    calls: AtomicUsize,
    queue_depth: AtomicUsize,
    entries_examined: AtomicUsize,
    entries_delivered: AtomicUsize,
    lock_hold_nanos: AtomicUsize,
}

#[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
impl ReceiveDiagnostics {
    fn record(&self, depth: usize, examined: usize, delivered: usize, lock_hold: Duration) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.queue_depth.fetch_add(depth, Ordering::Relaxed);
        self.entries_examined.fetch_add(examined, Ordering::Relaxed);
        self.entries_delivered
            .fetch_add(delivered, Ordering::Relaxed);
        self.lock_hold_nanos.fetch_add(
            usize::try_from(lock_hold.as_nanos()).unwrap_or(usize::MAX),
            Ordering::Relaxed,
        );
    }

    #[cfg(feature = "memory-diagnostics")]
    fn counts(&self) -> BTreeMap<&'static str, usize> {
        BTreeMap::from([
            ("queueReceiveCalls", self.calls.load(Ordering::Relaxed)),
            (
                "queueDepthAtReceiveTotal",
                self.queue_depth.load(Ordering::Relaxed),
            ),
            (
                "queueEntriesExamined",
                self.entries_examined.load(Ordering::Relaxed),
            ),
            (
                "queueEntriesDelivered",
                self.entries_delivered.load(Ordering::Relaxed),
            ),
            (
                "queueLockHoldNanos",
                self.lock_hold_nanos.load(Ordering::Relaxed),
            ),
        ])
    }
}

struct QueueSelection<T> {
    selected: Vec<T>,
    #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
    entries_examined: usize,
}

impl VolatileJobQueue {
    pub fn new(capacity: usize) -> Arc<Self> {
        Self::with_capacity(capacity)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn new_with_manual_time(capacity: usize) -> Arc<Self> {
        Self::with_capacity(capacity)
    }

    fn with_capacity(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            jobs: Arc::new(Mutex::new(QueueState::default())),
            capacity: Arc::new(AtomicUsize::new(capacity.max(1))),
            max_job_wait_ms: Arc::new(AtomicU64::new(1_000)),
            reserved: Arc::new(Mutex::new(0)),
            available: Arc::new(Notify::new()),
            space_available: Arc::new(Notify::new()),
            retained_payloads: RetainedPayloadBudget::new(None),
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            receive_diagnostics: Arc::new(ReceiveDiagnostics::default()),
        })
    }

    fn shared_handle(&self) -> Arc<Self> {
        Arc::new(Self {
            jobs: Arc::clone(&self.jobs),
            capacity: Arc::clone(&self.capacity),
            max_job_wait_ms: Arc::clone(&self.max_job_wait_ms),
            reserved: Arc::clone(&self.reserved),
            available: Arc::clone(&self.available),
            space_available: Arc::clone(&self.space_available),
            retained_payloads: Arc::clone(&self.retained_payloads),
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            receive_diagnostics: Arc::clone(&self.receive_diagnostics),
        })
    }

    #[cfg(feature = "memory-diagnostics")]
    pub(super) fn memory_diagnostic_counts(&self) -> BTreeMap<&'static str, usize> {
        self.receive_diagnostics.counts()
    }

    pub(super) fn retained_payload_budget(&self) -> Arc<RetainedPayloadBudget> {
        Arc::clone(&self.retained_payloads)
    }

    pub(super) fn set_retained_payload_limit(&self, limit: Option<usize>) {
        self.retained_payloads.set_limit(limit);
    }

    pub(super) fn remove_execution_jobs(&self, execution: &ExecutionRef) {
        let mut jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        let removed_payload_bytes = jobs.remove_execution(execution);
        drop(jobs);
        self.retained_payloads.release(removed_payload_bytes);
        self.space_available.notify_waiters();
    }

    pub fn len(&self) -> usize {
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn pending(&self) -> usize {
        self.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn set_capacity(&self, capacity: usize) {
        let _jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        self.capacity.store(capacity.max(1), Ordering::Release);
        self.space_available.notify_waiters();
    }

    pub(super) fn set_max_job_wait_ms(&self, max_job_wait_ms: u64) {
        self.max_job_wait_ms
            .store(max_job_wait_ms, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn push(&self, job: Job) -> Result<(), CoreError> {
        self.push_at(job, None, 0)
    }

    #[cfg(test)]
    fn push_at(
        &self,
        mut job: Job,
        due_at: Option<DateTime<Utc>>,
        waited_ms: u64,
    ) -> Result<(), CoreError> {
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(due_at.unwrap_or_else(Utc::now));
        }
        let payload_bytes = job_payload_bytes(&job);
        let mut job = Some(job);
        let queued_at = due_at.unwrap_or_else(Utc::now);
        self.try_push_at(&mut job, due_at, queued_at, waited_ms, payload_bytes, false)
    }

    fn try_push_at(
        &self,
        job: &mut Option<Job>,
        due_at: Option<DateTime<Utc>>,
        queued_at: DateTime<Utc>,
        waited_ms: u64,
        payload_bytes: usize,
        already_accounted: bool,
    ) -> Result<(), CoreError> {
        let mut jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        let reserved = self.reserved.lock().unwrap_or_else(PoisonError::into_inner);
        let capacity = self.capacity.load(Ordering::Acquire);
        if jobs.len().saturating_add(*reserved) >= capacity {
            return Err(CoreError::HostQueueFull {
                queue_depth: jobs.len(),
                capacity,
                waited_ms,
            });
        }
        let Some(job) = job.take() else {
            return Err(CoreError::Queue {
                reason: "queue job is missing".into(),
            });
        };
        debug_assert!(job.enqueued_at.is_some());
        jobs.push(job, payload_bytes, queued_at, due_at);
        Metrics::queue_enqueued();
        if !already_accounted {
            self.retained_payloads.add(payload_bytes);
        }
        drop(reserved);
        drop(jobs);
        self.available.notify_waiters();
        Ok(())
    }

    async fn enqueue_at_wait(
        &self,
        job: Job,
        due_at: Option<DateTime<Utc>>,
        payload_bytes: usize,
        already_accounted: bool,
        queued_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let started = Instant::now();
        debug_assert!(job.enqueued_at.is_some());
        let mut pending_job = Some(job);
        loop {
            let space_available = self.space_available.notified();
            tokio::pin!(space_available);
            space_available.as_mut().enable();

            let waited_ms = elapsed_ms(started);
            match self.try_push_at(
                &mut pending_job,
                due_at,
                queued_at,
                waited_ms,
                payload_bytes,
                already_accounted,
            ) {
                Ok(()) => return Ok(()),
                Err(CoreError::HostQueueFull { .. }) => {}
                Err(error) => return Err(error),
            }
            space_available.await;
        }
    }

    pub(super) async fn reserve_start_jobs(
        self: &Arc<Self>,
        context: &NodeContext,
        count: usize,
    ) -> Result<VolatileStartQueueReservation, CoreError> {
        let started = Instant::now();
        let deadline = started + START_QUEUE_WAIT;
        loop {
            if context.cancellation.is_cancelled() {
                return Err(CoreError::Cancelled);
            }

            let space_available = self.space_available.notified();
            tokio::pin!(space_available);
            space_available.as_mut().enable();

            let (queue_depth, capacity) = {
                let jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
                let mut reserved = self.reserved.lock().unwrap_or_else(PoisonError::into_inner);
                let capacity = self.capacity.load(Ordering::Acquire);
                let fits = jobs.len().saturating_add(*reserved).saturating_add(count) <= capacity;
                if fits {
                    *reserved = reserved.saturating_add(count);
                    return Ok(VolatileStartQueueReservation {
                        queue: Arc::clone(self),
                        count,
                    });
                }
                (jobs.len(), capacity)
            };

            tokio::select! {
                () = context.cancellation.cancelled() => return Err(CoreError::Cancelled),
                () = TimeSleepUntil(deadline) => {
                    return Err(CoreError::HostQueueFull {
                        queue_depth,
                        capacity,
                        waited_ms: elapsed_ms(started),
                    });
                }
                () = space_available => {}
            }
        }
    }

    pub(super) async fn enqueue_scheduled(
        &self,
        mut job: Job,
        due_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(due_at);
        }
        let payload_bytes = job_payload_bytes(&job);
        self.enqueue_at_wait(job, Some(due_at), payload_bytes, false, due_at)
            .await
    }

    fn earliest_due_at(&self) -> Option<DateTime<Utc>> {
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .earliest_due_at()
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn next_due_at(&self) -> Option<DateTime<Utc>> {
        self.earliest_due_at()
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn scheduled_count(&self) -> usize {
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .scheduled_len()
    }
}

pub(super) struct VolatileStartQueueReservation {
    queue: Arc<VolatileJobQueue>,
    count: usize,
}

impl VolatileStartQueueReservation {
    /// Queues start jobs whose retained-payload bytes the caller already charged, keeping each
    /// job's charged size so its release returns exactly that amount.
    pub(super) fn commit_accounted(
        mut self,
        context: &NodeContext,
        jobs: Vec<Job>,
        payload_bytes: &JobPayloadBytes,
    ) {
        self.commit_with_budget(context, jobs, payload_bytes);
    }

    fn commit_with_budget(
        &mut self,
        context: &NodeContext,
        jobs: Vec<Job>,
        payload_bytes: &JobPayloadBytes,
    ) {
        debug_assert!(jobs.len() <= self.count);
        let mut queued = self
            .queue
            .jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut reserved = self
            .queue
            .reserved
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *reserved = reserved.saturating_sub(self.count);
        for (index, mut job) in jobs.into_iter().enumerate() {
            if job.enqueued_at.is_none() {
                job.enqueued_at = Some(context.now());
            }
            let bytes = payload_bytes
                .get(index)
                .unwrap_or_else(|| job_payload_bytes(&job));
            queued.push(job, bytes, context.authority_now(), None);
            Metrics::queue_enqueued();
        }
        self.count = 0;
        drop(reserved);
        drop(queued);
        self.queue.available.notify_waiters();
    }
}

impl Drop for VolatileStartQueueReservation {
    fn drop(&mut self) {
        if self.count == 0 {
            return;
        }
        let mut reserved = self
            .queue
            .reserved
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *reserved = reserved.saturating_sub(self.count);
        drop(reserved);
        self.queue.space_available.notify_waiters();
    }
}

struct VolatileDeliveryControl {
    queue: Arc<VolatileJobQueue>,
    job: Mutex<Option<Job>>,
    payload_bytes: usize,
}

#[async_trait]
impl JobControl for VolatileDeliveryControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        self.job
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .map(|_| self.queue.retained_payloads.release(self.payload_bytes))
            .ok_or_else(|| CoreError::Queue {
                reason: "job delivery is no longer active".into(),
            })
    }

    async fn retry(
        &self,
        context: &NodeContext,
        _error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        let due_at = delay_deadline(context, delay)?;
        let mut job = self
            .job
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| CoreError::Queue {
                reason: "job delivery is no longer active".into(),
            })?;
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(context.now());
        }
        let queued_at = context.authority_now();
        self.queue
            .enqueue_at_wait(job, Some(due_at), self.payload_bytes, true, queued_at)
            .await
    }
}

impl Drop for VolatileDeliveryControl {
    fn drop(&mut self) {
        let job = self
            .job
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if job.is_some() {
            self.queue.retained_payloads.release(self.payload_bytes);
        }
    }
}

#[async_trait]
impl JobQueue for VolatileJobQueue {
    fn set_capacity(&self, capacity: usize) {
        VolatileJobQueue::set_capacity(self, capacity);
    }

    fn set_retained_payload_limit(&self, limit: Option<usize>) {
        VolatileJobQueue::set_retained_payload_limit(self, limit);
    }

    fn set_max_job_wait(&self, max_wait: Duration) {
        VolatileJobQueue::set_max_job_wait_ms(
            self,
            u64::try_from(max_wait.as_millis()).unwrap_or(u64::MAX),
        );
    }

    async fn enqueue(&self, context: &NodeContext, mut job: Job) -> Result<(), CoreError> {
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(context.now());
        }
        let payload_bytes = job_payload_bytes(&job);
        let queued_at = context.authority_now();
        self.enqueue_at_wait(job, None, payload_bytes, false, queued_at)
            .await
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        mut job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        if job.enqueued_at.is_none() {
            job.enqueued_at = Some(context.now());
        }
        let due_at = delay_deadline(context, delay)?;
        let payload_bytes = job_payload_bytes(&job);
        let queued_at = context.authority_now();
        self.enqueue_at_wait(job, Some(due_at), payload_bytes, false, queued_at)
            .await
    }
}

#[async_trait]
impl JobConsumer for VolatileJobQueue {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let mut jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        let now = context.authority_now();
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        let queued_count = jobs.len();
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        let lock_started = StdInstant::now();
        let max_job_wait = Duration::from_millis(self.max_job_wait_ms.load(Ordering::Acquire));
        let selection = jobs.select_due(limit, now, max_job_wait);
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        self.receive_diagnostics.record(
            queued_count,
            selection.entries_examined,
            selection.selected.len(),
            lock_started.elapsed(),
        );
        drop(jobs);
        if !selection.selected.is_empty() {
            self.space_available.notify_waiters();
            Metrics::queue_dequeued(selection.selected.len());
            for queued in &selection.selected {
                let job = &queued.job;
                if let Some(waited) = job
                    .enqueued_at
                    .and_then(|enqueued_at| (now - enqueued_at).to_std().ok())
                {
                    Metrics::queue_wait_observed(waited);
                }
            }
        }
        Ok(selection
            .selected
            .into_iter()
            .map(|queued| {
                let QueuedJob {
                    job, payload_bytes, ..
                } = queued;
                JobDelivery {
                    control: Arc::new(VolatileDeliveryControl {
                        queue: self.shared_handle(),
                        job: Mutex::new(Some(job.clone())),
                        payload_bytes,
                    }),
                    job,
                }
            })
            .collect())
    }

    async fn receive_batch_wait(
        &self,
        context: &NodeContext,
        limit: usize,
        wait: Duration,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let deadline = Instant::now() + wait;
        loop {
            let available = self.available.notified();
            tokio::pin!(available);
            available.as_mut().enable();

            let deliveries = self.receive_batch(context, limit).await?;
            if !deliveries.is_empty() {
                return Ok(deliveries);
            }
            if context.cancellation.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(Vec::new());
            }
            let due_wait = self.earliest_due_at().map_or(remaining, |due_at| {
                due_at
                    .signed_duration_since(context.authority_now())
                    .to_std()
                    .unwrap_or(Duration::ZERO)
                    .min(remaining)
            });
            let wake_after = due_wait.min(remaining);
            tokio::select! {
                () = context.cancellation.cancelled() => return Err(CoreError::Cancelled),
                () = available => {}
                () = TimeSleep(wake_after) => {}
            }
        }
    }
}

fn delay_deadline(context: &NodeContext, delay: Duration) -> Result<DateTime<Utc>, CoreError> {
    let delay = ChronoDuration::from_std(delay).map_err(|_| CoreError::Queue {
        reason: "queue delay is out of range".into(),
    })?;
    context
        .authority_now()
        .checked_add_signed(delay)
        .ok_or_else(|| CoreError::Queue {
            reason: "queue delay deadline overflow".into(),
        })
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod legacy_reference;

#[cfg(test)]
mod differential_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::error::{ErrorCode, ErrorPhase, FlektorError};
    use crate::local::volatile::VolatileClock;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::timeout as TimeTimeout;

    fn test_job(name: &str) -> Job {
        Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("queue-tests", "run-0").expect("execution"),
            invocation_id: InvocationId::new(format!("inv-{name}")).expect("test invocation id"),
            namespace: "tenant".into(),
            environment: "test".into(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(format!("transition-{name}"))
                .expect("test transition id"),
            node: JobNodeRef::named(name).expect("test node id"),
            kind: JobKind::Run,
        }
    }

    fn test_job_for_execution(name: &str, execution: ExecutionRef) -> Job {
        let mut job = test_job(name);
        job.execution = execution;
        job
    }

    #[tokio::test]
    async fn full_queue_returns_retryable_stable_error_details() {
        // Arrange
        let queue = VolatileJobQueue::new(1);
        queue.push(test_job("first")).expect("first job fits");

        // Act
        let error = queue.push(test_job("second")).expect_err("queue is full");
        let envelope = FlektorError::from_core(&error, ErrorPhase::Dispatch);

        // Assert
        assert_eq!(ErrorCode::from(&error), ErrorCode::HostQueueFull);
        assert!(envelope.retryable);
        assert_eq!(envelope.details["queueDepth"], 1);
        assert_eq!(envelope.details["capacity"], 1);
        assert_eq!(envelope.details["waitedMs"], 0);
    }

    #[tokio::test]
    async fn scheduled_job_is_not_delivered_before_its_deadline() {
        // Arrange
        let context = NodeContext::new();
        let queue = VolatileJobQueue::new(2);
        queue
            .enqueue_after(&context, test_job("scheduled"), Duration::from_millis(40))
            .await
            .expect("delayed job enqueued");

        // Act
        let immediate = queue
            .receive_batch(&context, 1)
            .await
            .expect("immediate poll");
        let started = Instant::now();
        let deliveries = TimeTimeout(
            Duration::from_secs(1),
            queue.receive_batch_wait(&context, 1, Duration::from_secs(1)),
        )
        .await
        .expect("scheduled receive completes")
        .expect("scheduled receive succeeds");

        // Assert
        assert!(immediate.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].job.node.id, "scheduled");
    }

    #[tokio::test]
    async fn queue_notification_wakes_waiting_consumer() {
        // Arrange
        let context = NodeContext::new();
        let queue = VolatileJobQueue::new(2);
        let waiting_queue = Arc::clone(&queue);
        let waiting_context = context.clone();
        let receiver = tokio::spawn(async move {
            waiting_queue
                .receive_batch_wait(&waiting_context, 1, Duration::from_secs(10))
                .await
        });
        TaskYieldNow().await;

        // Act
        queue
            .enqueue(&context, test_job("notified"))
            .await
            .expect("job enqueued");
        let deliveries = TimeTimeout(Duration::from_secs(1), receiver)
            .await
            .expect("notification wakes receiver")
            .expect("receiver task succeeds")
            .expect("batch succeeds");

        // Assert
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].job.node.id, "notified");
    }

    #[tokio::test]
    async fn cancelled_consumer_wait_returns_promptly() {
        // Arrange
        let context = NodeContext::new();
        let cancellation = context.cancellation.clone();
        let queue = VolatileJobQueue::new(2);
        let waiting_queue = Arc::clone(&queue);
        let receiver = tokio::spawn(async move {
            waiting_queue
                .receive_batch_wait(&context, 1, Duration::from_secs(10))
                .await
        });
        TaskYieldNow().await;

        // Act
        cancellation.cancel();
        let result = TimeTimeout(Duration::from_secs(1), receiver)
            .await
            .expect("cancelled wait returns promptly")
            .expect("receiver task succeeds");

        // Assert
        assert!(matches!(result, Err(CoreError::Cancelled)));
    }

    #[tokio::test]
    async fn receive_selection_probe_covers_ready_and_delayed_queue_shapes() {
        let base = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("fixed probe time");
        let delayed_until = base + ChronoDuration::hours(1);

        for size in [64, 512, 4_096] {
            for limit in [1, 16] {
                for delayed in [false, true] {
                    let queue = VolatileJobQueue::new_with_manual_time(size);
                    let mut context = NodeContext::new();
                    context.clock = Arc::new(VolatileClock::at(base));
                    let delayed_count = if delayed { size * 9 / 10 } else { 0 };

                    for index in 0..size {
                        let due_at = (index < delayed_count).then_some(delayed_until);
                        queue
                            .push_at(test_job(&format!("probe-{size}-{index}")), due_at, 0)
                            .expect("probe job fits");
                    }

                    let deliveries = queue
                        .receive_batch(&context, limit)
                        .await
                        .expect("probe receive succeeds");
                    let delivered = limit.min(size - delayed_count);
                    let expected_examined = delivered;

                    assert_eq!(deliveries.len(), delivered);
                    assert_eq!(
                        queue.receive_diagnostics.calls.load(Ordering::Relaxed),
                        1,
                        "size={size}, limit={limit}, delayed={delayed}"
                    );
                    assert_eq!(
                        queue
                            .receive_diagnostics
                            .queue_depth
                            .load(Ordering::Relaxed),
                        size,
                        "size={size}, limit={limit}, delayed={delayed}"
                    );
                    assert_eq!(
                        queue
                            .receive_diagnostics
                            .entries_examined
                            .load(Ordering::Relaxed),
                        expected_examined,
                        "size={size}, limit={limit}, delayed={delayed}"
                    );
                    assert_eq!(
                        queue
                            .receive_diagnostics
                            .entries_delivered
                            .load(Ordering::Relaxed),
                        delivered,
                        "size={size}, limit={limit}, delayed={delayed}"
                    );
                    assert!(
                        queue
                            .receive_diagnostics
                            .lock_hold_nanos
                            .load(Ordering::Relaxed)
                            > 0,
                        "size={size}, limit={limit}, delayed={delayed}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn small_due_batches_scan_all_due_keys_with_bounded_selection_state() {
        let base = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("fixed probe time");
        let now = base + ChronoDuration::seconds(10);
        let due_at = now - ChronoDuration::milliseconds(500);
        let queue = VolatileJobQueue::new_with_manual_time(128);
        let mut context = NodeContext::new();
        context.clock = Arc::new(VolatileClock::at(now));

        for index in 0..128 {
            queue
                .push_at(test_job(&format!("due-small-{index}")), Some(due_at), 0)
                .expect("due job fits");
        }

        let deliveries = queue
            .receive_batch(&context, 1)
            .await
            .expect("receive due job");

        assert_eq!(deliveries.len(), 1);
        assert_eq!(
            queue
                .receive_diagnostics
                .entries_examined
                .load(Ordering::Relaxed),
            129,
            "the due key scan and selected queue scan are both counted"
        );
    }

    #[tokio::test]
    async fn ready_jobs_are_scheduled_by_execution_admission_order() {
        let base = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("fixed test time");
        let clock = Arc::new(VolatileClock::at(base));
        let mut context = NodeContext::new();
        context.clock = clock.clone();
        let queue = VolatileJobQueue::new_with_manual_time(8);
        let oldest = ExecutionRef::new("execution-a", "run-0").expect("execution");
        let newer = ExecutionRef::new("execution-b", "run-0").expect("execution");

        queue
            .enqueue(&context, test_job_for_execution("a-first", oldest.clone()))
            .await
            .expect("first execution job enqueued");
        clock.advance_by(ChronoDuration::milliseconds(1));
        queue
            .enqueue(&context, test_job_for_execution("b-first", newer.clone()))
            .await
            .expect("second execution job enqueued");
        clock.advance_by(ChronoDuration::milliseconds(1));
        queue
            .enqueue(&context, test_job_for_execution("a-second", oldest))
            .await
            .expect("first execution follow-up enqueued");
        clock.advance_by(ChronoDuration::milliseconds(1));
        queue
            .enqueue(&context, test_job_for_execution("b-second", newer))
            .await
            .expect("second execution follow-up enqueued");

        let deliveries = queue
            .receive_batch(&context, 4)
            .await
            .expect("fair batch succeeds");

        assert_eq!(
            deliveries
                .iter()
                .map(|delivery| delivery.job.node.id.as_str())
                .collect::<Vec<_>>(),
            ["a-first", "a-second", "b-first", "b-second"]
        );
    }

    #[tokio::test]
    async fn aged_ready_job_preempts_an_older_execution_with_fresh_work() {
        let base = Utc
            .timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("fixed test time");
        let clock = Arc::new(VolatileClock::at(base));
        let mut context = NodeContext::new();
        context.clock = clock.clone();
        let queue = VolatileJobQueue::new_with_manual_time(8);
        let oldest = ExecutionRef::new("execution-a", "run-0").expect("execution");
        let newer = ExecutionRef::new("execution-b", "run-0").expect("execution");

        queue
            .enqueue_after(
                &context,
                test_job_for_execution("a-delayed", oldest.clone()),
                Duration::from_secs(2),
            )
            .await
            .expect("delayed older job enqueued");
        clock.advance_by(ChronoDuration::milliseconds(100));
        queue
            .enqueue(&context, test_job_for_execution("b-aged", newer))
            .await
            .expect("newer execution job enqueued");
        clock.advance_by(ChronoDuration::milliseconds(800));
        queue
            .enqueue(&context, test_job_for_execution("a-fresh", oldest))
            .await
            .expect("fresh older execution work enqueued");
        clock.advance_by(ChronoDuration::milliseconds(300));

        let deliveries = queue
            .receive_batch(&context, 1)
            .await
            .expect("aged receive succeeds");

        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].job.node.id, "b-aged");
    }
}
