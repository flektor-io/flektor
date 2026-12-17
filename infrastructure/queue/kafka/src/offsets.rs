use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ContiguousCommit {
    pub next_offset: i64,
    pub job_ids: Vec<String>,
}

#[derive(Default)]
pub(crate) struct OffsetTracker {
    partitions: HashMap<i32, BTreeMap<i64, TrackedOffset>>,
    entries: usize,
    maximum_entries: usize,
}

#[derive(Clone, Debug)]
struct TrackedOffset {
    job_id: String,
    acknowledged: bool,
}

impl OffsetTracker {
    pub(crate) fn new(maximum_entries: usize) -> Self {
        Self {
            partitions: HashMap::new(),
            entries: 0,
            maximum_entries,
        }
    }

    pub(crate) fn register(
        &mut self,
        partition: i32,
        offset: i64,
        job_id: String,
    ) -> Result<bool, ()> {
        let offsets = self.partitions.entry(partition).or_default();
        if let Some(existing) = offsets.get(&offset) {
            return if existing.job_id == job_id {
                Ok(false)
            } else {
                Err(())
            };
        }
        if self.entries >= self.maximum_entries {
            return Err(());
        }
        offsets.insert(
            offset,
            TrackedOffset {
                job_id,
                acknowledged: false,
            },
        );
        self.entries += 1;
        Ok(true)
    }

    pub(crate) fn acknowledge(&mut self, partition: i32, offset: i64) -> Option<ContiguousCommit> {
        let offsets = self.partitions.get_mut(&partition)?;
        offsets.get_mut(&offset)?.acknowledged = true;
        let mut next_offset = None;
        let mut job_ids = Vec::new();
        for (tracked_offset, tracked) in offsets {
            if !tracked.acknowledged {
                break;
            }
            next_offset = tracked_offset.checked_add(1);
            job_ids.push(tracked.job_id.clone());
        }
        Some(ContiguousCommit {
            next_offset: next_offset?,
            job_ids,
        })
    }

    pub(crate) fn commit_succeeded(&mut self, partition: i32, next_offset: i64) {
        let Some(offsets) = self.partitions.get_mut(&partition) else {
            return;
        };
        let committed = offsets.range(..next_offset).count();
        offsets.retain(|offset, _| *offset >= next_offset);
        self.entries = self.entries.saturating_sub(committed);
        if offsets.is_empty() {
            self.partitions.remove(&partition);
        }
    }

    pub(crate) fn entries(&self) -> usize {
        self.entries
    }

    pub(crate) fn clear(&mut self) {
        self.partitions.clear();
        self.entries = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::OffsetTracker;

    #[test]
    fn offsets_are_committed_only_as_a_contiguous_acknowledged_prefix() {
        // Arrange
        let mut tracker = OffsetTracker::new(4);
        tracker
            .register(0, 10, "job-a".into())
            .expect("register first");
        tracker
            .register(0, 11, "job-b".into())
            .expect("register second");
        tracker
            .register(0, 12, "job-c".into())
            .expect("register third");

        // Act
        let out_of_order = tracker.acknowledge(0, 11);
        let contiguous = tracker.acknowledge(0, 10).expect("find offset");

        // Assert
        assert!(out_of_order.is_none());
        assert_eq!(contiguous.next_offset, 12);
        assert_eq!(contiguous.job_ids, ["job-a", "job-b"]);
        assert_eq!(tracker.entries(), 3);
        tracker.commit_succeeded(0, 12);
        assert_eq!(tracker.entries(), 1);
    }

    #[test]
    fn offset_tracker_rejects_more_entries_than_its_configured_bound() {
        // Arrange
        let mut tracker = OffsetTracker::new(1);

        // Act
        let first = tracker.register(2, 1, "job-a".into());
        let second = tracker.register(2, 2, "job-b".into());

        // Assert
        assert!(first.is_ok());
        assert!(second.is_err());
        assert_eq!(tracker.entries(), 1);
    }

    #[test]
    fn duplicate_offset_with_the_same_identity_is_not_registered_twice() {
        // Arrange
        let mut tracker = OffsetTracker::new(2);
        tracker
            .register(1, 4, "job-a".into())
            .expect("register offset");

        // Act
        let duplicate = tracker.register(1, 4, "job-a".into());
        let acknowledged = tracker.acknowledge(1, 4).expect("find tracked offset");

        // Assert
        assert_eq!(duplicate, Ok(false));
        assert_eq!(acknowledged.job_ids, ["job-a"]);
        assert_eq!(acknowledged.next_offset, 5);
    }

    #[test]
    fn duplicate_offset_with_a_different_identity_is_rejected() {
        // Arrange
        let mut tracker = OffsetTracker::new(2);
        tracker
            .register(1, 4, "job-a".into())
            .expect("register offset");

        // Act
        let duplicate = tracker.register(1, 4, "job-b".into());

        // Assert
        assert!(duplicate.is_err());
        assert_eq!(tracker.entries(), 1);
    }

    #[test]
    fn clearing_a_revoked_assignment_releases_its_offset_window() {
        // Arrange
        let mut tracker = OffsetTracker::new(2);
        tracker
            .register(1, 4, "job-a".into())
            .expect("register offset");

        // Act
        tracker.clear();

        // Assert
        assert_eq!(tracker.entries(), 0);
        assert!(tracker.acknowledge(1, 4).is_none());
        assert!(tracker.register(1, 4, "job-a".into()).is_ok());
    }
}
