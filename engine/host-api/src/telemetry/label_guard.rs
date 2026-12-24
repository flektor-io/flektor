use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

pub const DEFAULT_MAX_WORKFLOW_LABELS: usize = 256;
pub const MAX_WORKFLOW_LABELS: usize = 4_096;

static GLOBAL_WORKFLOW_LABEL_GUARD: OnceLock<WorkflowLabelGuard> = OnceLock::new();

/// Bounds the process-local set of workflow identifiers used by metric labels.
pub struct WorkflowLabelGuard {
    capacity: AtomicUsize,
    seen: Mutex<HashSet<String>>,
}

impl WorkflowLabelGuard {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: AtomicUsize::new(Self::bounded_capacity(capacity)),
            seen: Mutex::new(HashSet::new()),
        }
    }

    #[must_use]
    pub fn global() -> &'static Self {
        GLOBAL_WORKFLOW_LABEL_GUARD.get_or_init(|| Self::new(DEFAULT_MAX_WORKFLOW_LABELS))
    }

    /// Changes the maximum number of new workflow identifiers admitted from now on.
    pub fn set_capacity(&self, capacity: usize) {
        let _seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        self.capacity
            .store(Self::bounded_capacity(capacity), Ordering::Release);
    }

    /// Returns an admitted identifier or the fixed overflow label.
    #[must_use]
    pub fn label<'a>(&self, workflow_id: &'a str) -> Cow<'a, str> {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.contains(workflow_id) {
            return Cow::Borrowed(workflow_id);
        }
        if seen.len() >= self.capacity.load(Ordering::Acquire) {
            return Cow::Borrowed("other");
        }
        seen.insert(workflow_id.to_owned());
        Cow::Borrowed(workflow_id)
    }

    fn bounded_capacity(capacity: usize) -> usize {
        capacity.clamp(1, MAX_WORKFLOW_LABELS)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::WorkflowLabelGuard;

    #[test]
    fn workflow_label_guard_buckets_overflow_into_other_under_concurrency() {
        // Arrange
        let guard = Arc::new(WorkflowLabelGuard::new(8));
        let barrier = Arc::new(Barrier::new(33));
        #[expect(
            clippy::needless_collect,
            reason = "Spawn every thread before joining any so they run concurrently"
        )]
        let threads = (0..32)
            .map(|index| {
                let guard = Arc::clone(&guard);
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    guard.label(&format!("workflow-{index}")).into_owned()
                })
            })
            .collect::<Vec<_>>();

        // Act
        barrier.wait();
        let labels = threads
            .into_iter()
            .map(|thread| thread.join().expect("worker thread"))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            labels
                .iter()
                .filter(|label| label.as_str() == "other")
                .count(),
            24
        );
        assert_eq!(
            labels
                .iter()
                .filter(|label| label.as_str() != "other")
                .count(),
            8
        );
    }

    #[test]
    fn previously_admitted_workflow_labels_remain_stable_after_capacity_changes() {
        // Arrange
        let guard = WorkflowLabelGuard::new(2);
        let admitted = guard.label("workflow-1");
        guard.set_capacity(1);

        // Act
        let repeated = guard.label("workflow-1");
        let overflow = guard.label("workflow-2");

        // Assert
        assert_eq!(admitted, "workflow-1");
        assert_eq!(repeated, "workflow-1");
        assert_eq!(overflow, "other");
    }
}
