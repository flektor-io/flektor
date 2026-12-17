pub(super) use super::sharded_map::ShardedMap;
use crate::domain::error::CoreError;
use crate::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub(crate) struct LaneRegistry {
    pub(super) lanes: Arc<ShardedMap<String, LaneEntry>>,
}

pub(super) struct LaneEntry {
    semaphore: Arc<Semaphore>,
    references: usize,
}

pub(crate) struct LaneGuard {
    registry: LaneRegistry,
    execution_id: String,
    _permit: OwnedSemaphorePermit,
}

impl LaneRegistry {
    pub(crate) fn new() -> Self {
        Self {
            lanes: Arc::new(ShardedMap::new()),
        }
    }

    pub(crate) async fn acquire(&self, execution_id: &str) -> Result<LaneGuard, CoreError> {
        let semaphore = self
            .lanes
            .with_str(execution_id, |lanes| {
                if let Some(entry) = lanes.get_mut(execution_id) {
                    entry.references += 1;
                    return entry.semaphore.clone();
                }
                let semaphore = Arc::new(Semaphore::new(1));
                lanes.insert(
                    execution_id.to_owned(),
                    LaneEntry {
                        semaphore: Arc::clone(&semaphore),
                        references: 1,
                    },
                );
                semaphore
            })
            .map_err(|()| CoreError::Store {
                reason: "lane registry lock poisoned".into(),
            })?;
        if let Ok(permit) = semaphore.acquire_owned().await {
            Ok(LaneGuard {
                registry: self.clone(),
                execution_id: execution_id.to_string(),
                _permit: permit,
            })
        } else {
            self.release_reference(execution_id);
            Err(CoreError::Store {
                reason: "execution lane closed".into(),
            })
        }
    }

    fn release_reference(&self, execution_id: &str) {
        let _ = self.lanes.with_str(execution_id, |lanes| {
            if let Some(entry) = lanes.get_mut(execution_id) {
                entry.references = entry.references.saturating_sub(1);
                if entry.references == 0 {
                    lanes.remove(execution_id);
                }
            }
        });
    }
}

impl Drop for LaneGuard {
    fn drop(&mut self) {
        self.registry.release_reference(&self.execution_id);
    }
}

#[cfg(test)]
mod tests {
    use super::LaneRegistry;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;
    use tokio::task::yield_now as TaskYieldNow;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn competing_lane_acquisitions_are_exclusive_and_release_the_permit() {
        // Arrange
        let registry = LaneRegistry::new();
        let start = Arc::new(Barrier::new(24));
        let active = Arc::new(AtomicUsize::new(0));
        let maximum = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::with_capacity(24);

        for _ in 0..24 {
            let registry = registry.clone();
            let start = Arc::clone(&start);
            let active = Arc::clone(&active);
            let maximum = Arc::clone(&maximum);
            tasks.push(tokio::spawn(async move {
                start.wait().await;
                let _guard = registry.acquire("shared-execution").await.expect("lane");
                let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                maximum.fetch_max(current, Ordering::AcqRel);
                TaskYieldNow().await;
                active.fetch_sub(1, Ordering::AcqRel);
            }));
        }

        // Act
        for task in tasks {
            task.await.expect("lane task");
        }

        // Assert
        assert_eq!(maximum.load(Ordering::Acquire), 1);
        assert_eq!(active.load(Ordering::Acquire), 0);
        assert_eq!(registry.lanes.len().expect("lane registry"), 0);
    }
}
