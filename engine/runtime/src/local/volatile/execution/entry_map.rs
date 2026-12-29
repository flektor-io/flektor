use std::array::from_fn as ArrayFromFn;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::mem;
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(test)]
use chrono::{DateTime, Utc};

use super::super::retained_payload::RetainedViewSizes;
use crate::domain::context::ExecutionRef;
use crate::domain::state::ExecutionView;
use crate::domain::state::NodeClaim;

const EXECUTION_SHARD_COUNT: usize = 64;

type ExecutionShard = Mutex<BTreeMap<ExecutionRef, Arc<Mutex<ExecutionEntry>>>>;

struct ExecutionEntry {
    view: Option<ExecutionView>,
    accounted_payload_bytes: usize,
    accounted_sizes: Option<RetainedViewSizes>,
    removed: bool,
}

/// Retained-payload bytes charged to the Host budget for the view stored in one entry.
///
/// The value is the size last charged by a start, commit, or restore, so releasing it returns the
/// budget to exactly what was charged even when the view changed in place after the charge.
pub(super) struct AccountedPayload<'a> {
    bytes: &'a mut usize,
    sizes: &'a mut Option<RetainedViewSizes>,
}

impl AccountedPayload<'_> {
    pub(super) fn bytes(&self) -> usize {
        *self.bytes
    }

    pub(super) fn sizes(&self) -> Option<RetainedViewSizes> {
        *self.sizes
    }

    /// Charges a view whose field sizes are unknown; its next commit measures every field.
    pub(super) fn set(&mut self, bytes: usize) {
        self.set_with_sizes(bytes, None);
    }

    pub(super) fn set_with_sizes(&mut self, bytes: usize, sizes: Option<RetainedViewSizes>) {
        *self.bytes = bytes;
        *self.sizes = sizes;
    }
}

/// Separates execution lookup from execution mutation so unrelated executions do not share a
/// commit lock. Shard locks are held only while acquiring an entry handle.
pub(super) struct ShardedExecutionViews {
    shards: [ExecutionShard; EXECUTION_SHARD_COUNT],
}

impl ShardedExecutionViews {
    pub(super) fn new() -> Self {
        Self {
            shards: ArrayFromFn(|_| Mutex::new(BTreeMap::new())),
        }
    }

    fn shard_index(execution: &ExecutionRef) -> usize {
        let mut hasher = DefaultHasher::new();
        execution.hash(&mut hasher);
        (hasher.finish() as usize) % EXECUTION_SHARD_COUNT
    }

    fn entry(&self, execution: &ExecutionRef, create: bool) -> Option<Arc<Mutex<ExecutionEntry>>> {
        let mut shard = self.shards[Self::shard_index(execution)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if create {
            Some(Arc::clone(shard.entry(execution.clone()).or_insert_with(
                || {
                    Arc::new(Mutex::new(ExecutionEntry {
                        view: None,
                        accounted_payload_bytes: 0,
                        accounted_sizes: None,
                        removed: false,
                    }))
                },
            )))
        } else {
            shard.get(execution).cloned()
        }
    }

    pub(super) fn with_entry<T>(
        &self,
        execution: &ExecutionRef,
        create: bool,
        operation: impl FnOnce(&mut Option<ExecutionView>) -> T,
    ) -> Option<T> {
        self.with_accounted_entry(execution, create, |view, _| operation(view))
    }

    /// Runs `operation` with the stored view and the retained-payload bytes charged for it.
    pub(super) fn with_accounted_entry<T>(
        &self,
        execution: &ExecutionRef,
        create: bool,
        operation: impl FnOnce(&mut Option<ExecutionView>, AccountedPayload<'_>) -> T,
    ) -> Option<T> {
        let mut operation = Some(operation);
        loop {
            let entry = self.entry(execution, create)?;
            let mut entry = entry.lock().unwrap_or_else(PoisonError::into_inner);
            if entry.removed {
                if create {
                    continue;
                }
                return None;
            }
            let ExecutionEntry {
                view,
                accounted_payload_bytes,
                accounted_sizes,
                ..
            } = &mut *entry;
            return Some(operation.take().expect("entry operation")(
                view,
                AccountedPayload {
                    bytes: accounted_payload_bytes,
                    sizes: accounted_sizes,
                },
            ));
        }
    }

    pub(super) fn get(&self, execution: &ExecutionRef) -> Option<ExecutionView> {
        self.with_entry(execution, false, |view| view.clone())
            .flatten()
    }

    /// Stores `view` charged at `payload_bytes` and returns the bytes charged for the view it
    /// replaced, or zero when the entry was empty.
    pub(super) fn insert(&self, view: ExecutionView, payload_bytes: usize) -> usize {
        let execution = view.execution.clone();
        self.with_accounted_entry(&execution, true, |stored, mut accounted| {
            let previous = if stored.replace(view).is_some() {
                accounted.bytes()
            } else {
                0
            };
            accounted.set(payload_bytes);
            previous
        })
        .unwrap_or(0)
    }

    /// Removes the stored view and returns it with the retained-payload bytes charged for it.
    pub(super) fn remove(&self, execution: &ExecutionRef) -> Option<(ExecutionView, usize)> {
        let mut shard = self.shards[Self::shard_index(execution)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = shard.get(execution)?.clone();
        let mut entry = entry.lock().unwrap_or_else(PoisonError::into_inner);
        entry.removed = true;
        let view = entry.view.take();
        let accounted_payload_bytes = mem::take(&mut entry.accounted_payload_bytes);
        shard.remove(execution);
        view.map(|view| (view, accounted_payload_bytes))
    }

    pub(super) fn inspect<T>(
        &self,
        execution: &ExecutionRef,
        inspect: impl FnOnce(&ExecutionView) -> T,
    ) -> Option<T> {
        self.with_entry(execution, false, |view| view.as_ref().map(inspect))
            .flatten()
    }

    pub(super) fn for_each(&self, mut operation: impl FnMut(&ExecutionView)) {
        let entries = self
            .shards
            .iter()
            .flat_map(|shard| {
                shard
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for entry in entries {
            let entry = entry.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(view) = entry.view.as_ref()
                && !entry.removed
            {
                operation(view);
            }
        }
    }

    pub(super) fn snapshot(&self) -> Vec<ExecutionView> {
        let mut views = Vec::new();
        self.for_each(|view| views.push(view.clone()));
        views
    }

    pub(super) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .values()
                    .filter(|entry| {
                        let entry = entry.lock().unwrap_or_else(PoisonError::into_inner);
                        entry.view.is_some() && !entry.removed
                    })
                    .count()
            })
            .sum()
    }

    pub(super) fn contains_key(&self, execution: &ExecutionRef) -> bool {
        self.inspect(execution, |_| ()).is_some()
    }
}

pub(super) struct ShardedExecutionClaims {
    shards: [Mutex<BTreeMap<ExecutionRef, BTreeMap<String, NodeClaim>>>; EXECUTION_SHARD_COUNT],
}

impl ShardedExecutionClaims {
    pub(super) fn new() -> Self {
        Self {
            shards: ArrayFromFn(|_| Mutex::new(BTreeMap::new())),
        }
    }

    pub(super) fn with_execution<T>(
        &self,
        execution: &ExecutionRef,
        create: bool,
        operation: impl FnOnce(&mut BTreeMap<String, NodeClaim>) -> T,
    ) -> Option<T> {
        let mut shard = self.shards[ShardedExecutionViews::shard_index(execution)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let claims = if create {
            Some(shard.entry(execution.clone()).or_default())
        } else {
            shard.get_mut(execution)
        }?;
        let result = operation(claims);
        if claims.is_empty() {
            shard.remove(execution);
        }
        Some(result)
    }

    pub(super) fn remove_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Option<BTreeMap<String, NodeClaim>> {
        self.shards[ShardedExecutionViews::shard_index(execution)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(execution)
    }

    pub(super) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .values()
                    .map(BTreeMap::len)
                    .sum::<usize>()
            })
            .sum()
    }

    #[cfg(test)]
    pub(super) fn expiries(&self) -> Vec<DateTime<Utc>> {
        self.shards
            .iter()
            .flat_map(|shard| {
                shard
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .values()
                    .flat_map(|claims| claims.values().map(|claim| claim.expires_at))
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc as SyncArc;
    use std::sync::mpsc::channel;
    use std::thread;
    use std::time::Duration;

    use crate::domain::context::ExecutionRef;

    use super::{EXECUTION_SHARD_COUNT, ShardedExecutionViews};

    #[test]
    fn a_held_execution_entry_does_not_block_an_unrelated_entry() {
        let views = SyncArc::new(ShardedExecutionViews::new());
        let held_execution = ExecutionRef::new("entry-lock-test", "held").expect("execution");
        let mut independent_execution = None;
        for index in 0..EXECUTION_SHARD_COUNT {
            let candidate =
                ExecutionRef::new("entry-lock-test", format!("run-{index}")).expect("execution");
            if ShardedExecutionViews::shard_index(&candidate)
                != ShardedExecutionViews::shard_index(&held_execution)
            {
                independent_execution = Some(candidate);
                break;
            }
        }
        let independent_execution = independent_execution.expect("different shard");
        let (held_tx, held_rx) = channel();
        let (release_tx, release_rx) = channel();
        let held_views = SyncArc::clone(&views);
        let held_thread = thread::spawn(move || {
            held_views
                .with_entry(&held_execution, true, |_| {
                    held_tx.send(()).expect("signal held entry");
                    release_rx.recv().expect("release held entry");
                })
                .expect("held entry");
        });
        held_rx.recv().expect("entry lock acquired");

        let independent_views = SyncArc::clone(&views);
        let (completed_tx, completed_rx) = channel();
        let independent_thread = thread::spawn(move || {
            independent_views
                .with_entry(&independent_execution, true, |_| ())
                .expect("independent entry");
            completed_tx.send(()).expect("signal independent entry");
        });
        let completed = completed_rx.recv_timeout(Duration::from_secs(1)).is_ok();
        release_tx.send(()).expect("release held entry");
        held_thread.join().expect("held entry thread");
        independent_thread.join().expect("independent entry thread");

        assert!(completed, "an unrelated execution waited on the held entry");
    }
}
