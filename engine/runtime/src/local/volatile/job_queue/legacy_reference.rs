//! Frozen copy of the pre-index queue selection, kept as the reference model for the differential
//! tests of the due-time index. It is the algorithm that PERF-23 WP5 replaced, unchanged except for
//! its type names.

use super::*;
use std::collections::VecDeque;

type LegacyExecutionKey = (DateTime<Utc>, ExecutionRef);
type LegacyAgeKey = (DateTime<Utc>, ExecutionRef, String);

pub(super) struct LegacyQueuedJob {
    pub(super) job: Job,
    ready_at: DateTime<Utc>,
    payload_bytes: usize,
}

#[derive(Default)]
pub(super) struct LegacyQueueState {
    executions: BTreeMap<LegacyExecutionKey, VecDeque<LegacyQueuedJob>>,
    execution_keys: HashMap<ExecutionRef, LegacyExecutionKey>,
    age_order: BTreeSet<LegacyAgeKey>,
    len: usize,
}

impl LegacyQueueState {
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Job> {
        self.executions
            .values()
            .flat_map(|jobs| jobs.iter().map(|queued| &queued.job))
    }

    pub(super) fn push(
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
        let ready_at = due_at.unwrap_or(queued_at);
        self.age_order
            .insert((ready_at, execution, job.transition_id.to_string()));
        self.executions
            .entry(queue_key)
            .or_default()
            .push_back(LegacyQueuedJob {
                job,
                ready_at,
                payload_bytes,
            });
        self.len = self.len.saturating_add(1);
    }

    pub(super) fn remove_execution(&mut self, execution: &ExecutionRef) -> (Vec<String>, usize) {
        let Some(queue_key) = self.execution_keys.get(execution).cloned() else {
            return (Vec::new(), 0);
        };
        let Some(mut queue) = self.executions.remove(&queue_key) else {
            self.execution_keys.remove(execution);
            return (Vec::new(), 0);
        };
        let mut kept = VecDeque::with_capacity(queue.len());
        let mut removed_ids = Vec::new();
        let mut removed_count = 0usize;
        let mut removed_payload_bytes = 0usize;
        while let Some(queued) = queue.pop_front() {
            if matches!(queued.job.kind, JobKind::PublishEvent) {
                kept.push_back(queued);
            } else {
                self.age_order.remove(&(
                    queued.ready_at,
                    queued.job.execution.clone(),
                    queued.job.transition_id.to_string(),
                ));
                removed_payload_bytes = removed_payload_bytes.saturating_add(queued.payload_bytes);
                removed_ids.push(queued.job.transition_id.to_string());
                removed_count = removed_count.saturating_add(1);
            }
        }
        self.len = self.len.saturating_sub(removed_count);
        if kept.is_empty() {
            self.execution_keys.remove(execution);
        } else {
            self.executions.insert(queue_key, kept);
        }
        (removed_ids, removed_payload_bytes)
    }

    fn take_at(
        &mut self,
        queue_key: &LegacyExecutionKey,
        position: usize,
    ) -> Option<LegacyQueuedJob> {
        let queued = self.executions.get_mut(queue_key)?.remove(position)?;
        self.age_order.remove(&(
            queued.ready_at,
            queued.job.execution.clone(),
            queued.job.transition_id.to_string(),
        ));
        self.len = self.len.saturating_sub(1);
        let empty = self
            .executions
            .get(queue_key)
            .is_some_and(VecDeque::is_empty);
        if empty {
            self.executions.remove(queue_key);
            self.execution_keys.remove(&queue_key.1);
        }
        Some(queued)
    }

    fn oldest_aged_ready(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
        due_at: &BTreeMap<String, DateTime<Utc>>,
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        entries_examined: &mut usize,
    ) -> Option<(LegacyExecutionKey, usize)> {
        for (ready_at, execution, transition_id) in &self.age_order {
            if *ready_at > cutoff {
                break;
            }
            let queue_key = self.execution_keys.get(execution)?;
            let queue = self.executions.get(queue_key)?;
            let Some(position) = queue
                .iter()
                .position(|queued| queued.job.transition_id.as_ref() == transition_id.as_str())
            else {
                continue;
            };
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            {
                *entries_examined = entries_examined.saturating_add(position + 1);
            }
            if due_at
                .get(transition_id)
                .is_none_or(|scheduled| *scheduled <= now)
            {
                return Some((queue_key.clone(), position));
            }
        }
        None
    }

    pub(super) fn select_due(
        &mut self,
        limit: usize,
        now: DateTime<Utc>,
        max_job_wait: Duration,
        due_at: &BTreeMap<String, DateTime<Utc>>,
    ) -> LegacySelection<LegacyQueuedJob> {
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
                due_at,
                #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
                &mut entries_examined,
            );
            let Some((queue_key, position)) = oldest_aged_ready else {
                break;
            };
            if let Some(queued) = self.take_at(&queue_key, position) {
                selected.push(queued);
            }
        }

        let mut after_key = None;
        while selected.len() < limit {
            let next_key = match after_key.as_ref() {
                Some(key) => self
                    .executions
                    .range((Excluded(key), Unbounded))
                    .next()
                    .map(|(key, _)| key.clone()),
                None => self.executions.keys().next().cloned(),
            };
            let Some(queue_key) = next_key else {
                break;
            };
            after_key = Some(queue_key.clone());
            let remaining = limit.saturating_sub(selected.len());
            let Some(queue) = self.executions.get_mut(&queue_key) else {
                continue;
            };
            let selection = select_due_jobs(queue, remaining, |queued| {
                due_at
                    .get(queued.job.transition_id.as_ref())
                    .is_none_or(|scheduled| *scheduled <= now)
            });
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            {
                entries_examined = entries_examined.saturating_add(selection.entries_examined);
            }
            let selected_count = selection.selected.len();
            for queued in selection.selected {
                self.age_order.remove(&(
                    queued.ready_at,
                    queued.job.execution.clone(),
                    queued.job.transition_id.to_string(),
                ));
                selected.push(queued);
            }
            self.len = self.len.saturating_sub(selected_count);
            let empty = self
                .executions
                .get(&queue_key)
                .is_some_and(VecDeque::is_empty);
            if empty {
                self.executions.remove(&queue_key);
                self.execution_keys.remove(&queue_key.1);
            }
        }

        LegacySelection {
            selected,
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            entries_examined,
        }
    }
}

pub(super) struct LegacySelection<T> {
    pub(super) selected: Vec<T>,
    #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
    entries_examined: usize,
}

/// Removes ready jobs in a prefix without visiting the untouched tail. If the prefix contains a
/// delayed job, a stable pass over the remainder preserves the legacy selection and queue order.
fn select_due_jobs<T>(
    jobs: &mut VecDeque<T>,
    limit: usize,
    mut is_due: impl FnMut(&T) -> bool,
) -> LegacySelection<T> {
    let queued_count = jobs.len();
    let mut selected = Vec::with_capacity(limit.min(queued_count));
    #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
    let mut entries_examined = 0usize;
    let mut delayed_prefix = false;

    while selected.len() < limit && selected.len() < queued_count {
        let Some(front) = jobs.front() else {
            break;
        };
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        {
            entries_examined += 1;
        }
        if !is_due(front) {
            delayed_prefix = true;
            break;
        }
        if let Some(job) = jobs.pop_front() {
            selected.push(job);
        }
    }

    if delayed_prefix {
        let remaining = jobs.len();
        for index in 0..remaining {
            let Some(job) = jobs.pop_front() else {
                break;
            };
            if index == 0 {
                // The first item was already checked when the fast path found the delayed prefix.
                jobs.push_back(job);
                continue;
            }
            #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
            {
                entries_examined += 1;
            }
            if selected.len() < limit && is_due(&job) {
                selected.push(job);
            } else {
                jobs.push_back(job);
            }
        }
    }

    LegacySelection {
        selected,
        #[cfg(any(test, feature = "testing", feature = "memory-diagnostics"))]
        entries_examined,
    }
}
