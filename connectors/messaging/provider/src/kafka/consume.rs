use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::{KafkaClientContext, KafkaStreamConsumer};
use flektor_messaging::{ConsumeReceipt, ConsumedMessage};
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

const MAX_RECEIPT_HISTORY: usize = 10_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PartitionCommit {
    pub topic: String,
    pub partition: i32,
    pub next_offset: i64,
}

pub(super) struct ConsumerSession {
    pub id: String,
    pub resource: String,
    pub subscription: String,
    pub consumer: Arc<KafkaStreamConsumer>,
    pub context: KafkaClientContext,
    pub state: Mutex<ConsumerState>,
    pub window: Mutex<()>,
    pub acknowledgements: Mutex<()>,
    pub rewinds: Arc<RewindStatus>,
}

#[derive(Default)]
pub(super) struct RewindStatus {
    pending: AtomicUsize,
    finished: Notify,
}

impl RewindStatus {
    pub(super) fn begin(&self) {
        self.pending.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn finish(&self) {
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.finished.notify_waiters();
        }
    }

    pub(super) async fn wait(&self) {
        loop {
            let finished = self.finished.notified();
            tokio::pin!(finished);
            finished.as_mut().enable();
            if self.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            finished.await;
        }
    }
}

pub(super) struct ConsumerState {
    pub leases: LeaseTable,
    pub offsets: OffsetTracker,
    pub pending: Option<PendingMessage>,
}

impl ConsumerState {
    pub(super) fn new(maximum_entries: usize, maximum_bytes: usize) -> Self {
        Self {
            leases: LeaseTable::new(maximum_entries, maximum_bytes),
            offsets: OffsetTracker::new(maximum_entries),
            pending: None,
        }
    }
}

pub(super) struct PendingMessage {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub payload: Vec<u8>,
    pub headers: BTreeMap<String, String>,
}

pub(super) struct WindowMessage {
    pub consumed: ConsumedMessage,
    pub expires_at: Instant,
    pub payload_bytes: usize,
}

#[derive(Default)]
pub(super) struct OffsetTracker {
    partitions: HashMap<(String, i32), PartitionOffsets>,
    entries: usize,
    maximum_entries: usize,
}

#[derive(Default)]
struct PartitionOffsets {
    committed_next: Option<i64>,
    observed: BTreeMap<i64, bool>,
}

impl OffsetTracker {
    pub(super) fn new(maximum_entries: usize) -> Self {
        Self {
            partitions: HashMap::new(),
            entries: 0,
            maximum_entries,
        }
    }

    pub(super) fn register(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<bool, ()> {
        let key = (topic.to_owned(), partition);
        if let Some(offsets) = self.partitions.get_mut(&key) {
            if offsets.observed.contains_key(&offset) {
                return Ok(false);
            }
            if self.entries >= self.maximum_entries
                || offsets
                    .committed_next
                    .is_some_and(|committed| offset < committed)
            {
                return Err(());
            }
            offsets.committed_next.get_or_insert(offset);
            offsets.observed.insert(offset, false);
        } else {
            if self.entries >= self.maximum_entries {
                return Err(());
            }
            self.partitions.insert(
                key,
                PartitionOffsets {
                    committed_next: Some(offset),
                    observed: BTreeMap::from([(offset, false)]),
                },
            );
        }
        self.entries += 1;
        Ok(true)
    }

    pub(super) fn acknowledge(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Option<PartitionCommit> {
        let offsets = self.partitions.get_mut(&(topic.to_owned(), partition))?;
        *offsets.observed.get_mut(&offset)? = true;
        let mut next_offset = offsets.committed_next?;
        for (tracked_offset, acknowledged) in &offsets.observed {
            if !acknowledged {
                break;
            }
            next_offset = tracked_offset.checked_add(1)?;
        }
        (Some(next_offset) > offsets.committed_next).then(|| PartitionCommit {
            topic: topic.to_owned(),
            partition,
            next_offset,
        })
    }

    pub(super) fn commit_succeeded(&mut self, commit: &PartitionCommit) {
        let key = (commit.topic.clone(), commit.partition);
        let Some(offsets) = self.partitions.get_mut(&key) else {
            return;
        };
        let committed = offsets.observed.range(..commit.next_offset).count();
        offsets
            .observed
            .retain(|offset, _| *offset >= commit.next_offset);
        offsets.committed_next = Some(commit.next_offset);
        self.entries = self.entries.saturating_sub(committed);
        if offsets.observed.is_empty() {
            self.partitions.remove(&key);
        }
    }

    #[cfg(test)]
    pub(super) const fn entries(&self) -> usize {
        self.entries
    }

    pub(super) fn can_register(&self, messages: &[PendingMessage]) -> bool {
        let mut additions = HashSet::with_capacity(messages.len());
        for message in messages {
            let key = (message.topic.clone(), message.partition, message.offset);
            if !self
                .partitions
                .get(&(message.topic.clone(), message.partition))
                .is_some_and(|partition| partition.observed.contains_key(&message.offset))
            {
                additions.insert(key);
            }
        }
        self.entries.saturating_add(additions.len()) <= self.maximum_entries
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LeaseError {
    Capacity,
    Expired,
    Unknown,
    Rebalanced,
}

#[derive(Clone, Debug)]
pub(super) struct LeaseRecord {
    pub receipt: ConsumeReceipt,
    pub expires_at: Instant,
    pub size_bytes: usize,
    attempt_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum LeaseAcknowledgement {
    Active(ConsumeReceipt),
    AlreadyAcknowledged,
}

#[derive(Default)]
pub(super) struct LeaseTable {
    active: BTreeMap<String, LeaseRecord>,
    expired: HashSet<String>,
    expired_order: VecDeque<String>,
    rebalanced: HashSet<String>,
    rebalanced_order: VecDeque<String>,
    acknowledged: HashSet<String>,
    acknowledged_order: VecDeque<String>,
    attempts: HashMap<String, u32>,
    attempt_order: VecDeque<String>,
    bytes: usize,
    maximum_entries: usize,
    maximum_bytes: usize,
}

impl LeaseTable {
    pub(super) fn new(maximum_entries: usize, maximum_bytes: usize) -> Self {
        Self {
            maximum_entries,
            maximum_bytes,
            ..Self::default()
        }
    }

    pub(super) fn issue(
        &mut self,
        subscription: &str,
        mut receipt: ConsumeReceipt,
        expires_at: Instant,
        size_bytes: usize,
    ) -> Result<(), LeaseError> {
        if self.active.len() >= self.maximum_entries
            || self.bytes.saturating_add(size_bytes) > self.maximum_bytes
            || self.active.contains_key(&receipt.receipt_id)
        {
            return Err(LeaseError::Capacity);
        }
        let attempt_key = delivery_key(subscription, &receipt);
        if !self.attempts.contains_key(&attempt_key) {
            self.remember_attempt(&attempt_key)?;
        }
        let attempt = self.attempts.entry(attempt_key.clone()).or_default();
        *attempt = attempt.checked_add(1).ok_or(LeaseError::Capacity)?;
        receipt.attempt = *attempt;
        self.bytes += size_bytes;
        self.active.insert(
            receipt.receipt_id.clone(),
            LeaseRecord {
                receipt,
                expires_at,
                size_bytes,
                attempt_key,
            },
        );
        Ok(())
    }

    pub(super) fn acknowledge(
        &mut self,
        receipt_id: &str,
        now: Instant,
    ) -> Result<LeaseAcknowledgement, LeaseError> {
        if self.rebalanced.contains(receipt_id) {
            return Err(LeaseError::Rebalanced);
        }
        if self.acknowledged.contains(receipt_id) {
            return Ok(LeaseAcknowledgement::AlreadyAcknowledged);
        }
        let Some(record) = self.active.get(receipt_id) else {
            return Err(if self.expired.contains(receipt_id) {
                LeaseError::Expired
            } else {
                LeaseError::Unknown
            });
        };
        if now >= record.expires_at {
            self.remove_active(receipt_id, Some(LeaseDisposition::Expired));
            return Err(LeaseError::Expired);
        }
        Ok(LeaseAcknowledgement::Active(record.receipt.clone()))
    }

    pub(super) fn expire(&mut self, now: Instant) -> Vec<LeaseRecord> {
        let expired_ids = self
            .active
            .iter()
            .filter(|(_, record)| now >= record.expires_at)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        expired_ids
            .iter()
            .filter_map(|id| self.remove_active(id, Some(LeaseDisposition::Expired)))
            .collect()
    }

    pub(super) fn complete_ack(&mut self, receipt_id: &str) -> Option<LeaseRecord> {
        let record = self.remove_active(receipt_id, None)?;
        self.remember(receipt_id, LeaseDisposition::Acknowledged);
        Some(record)
    }

    pub(super) fn revoke_partition(&mut self, topic: &str, partition: i32) -> Vec<LeaseRecord> {
        let revoked_ids = self
            .active
            .iter()
            .filter(|(_, record)| {
                record.receipt.topic == topic && record.receipt.partition == partition
            })
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        revoked_ids
            .iter()
            .filter_map(|id| self.remove_active(id, Some(LeaseDisposition::Rebalanced)))
            .collect()
    }

    pub(super) fn mark_rebalanced(&mut self, receipt_id: &str) {
        self.remember(receipt_id, LeaseDisposition::Rebalanced);
    }

    pub(super) fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(super) const fn active_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn receipt(&self, receipt_id: &str) -> Option<&ConsumeReceipt> {
        self.active.get(receipt_id).map(|record| &record.receipt)
    }

    fn remove_active(
        &mut self,
        receipt_id: &str,
        disposition: Option<LeaseDisposition>,
    ) -> Option<LeaseRecord> {
        let record = self.active.remove(receipt_id)?;
        self.bytes = self.bytes.saturating_sub(record.size_bytes);
        if let Some(disposition) = disposition {
            self.remember(receipt_id, disposition);
        }
        Some(record)
    }

    fn remember(&mut self, receipt_id: &str, disposition: LeaseDisposition) {
        let (set, order) = match disposition {
            LeaseDisposition::Expired => (&mut self.expired, &mut self.expired_order),
            LeaseDisposition::Acknowledged => {
                (&mut self.acknowledged, &mut self.acknowledged_order)
            }
            LeaseDisposition::Rebalanced => (&mut self.rebalanced, &mut self.rebalanced_order),
        };
        if set.insert(receipt_id.to_owned()) {
            order.push_back(receipt_id.to_owned());
        }
        while order.len() > MAX_RECEIPT_HISTORY {
            if let Some(oldest) = order.pop_front() {
                set.remove(&oldest);
            }
        }
    }

    fn remember_attempt(&mut self, attempt_key: &str) -> Result<(), LeaseError> {
        while self.attempts.len() >= MAX_RECEIPT_HISTORY {
            let Some(index) = self.attempt_order.iter().position(|key| {
                !self
                    .active
                    .values()
                    .any(|record| record.attempt_key == *key)
            }) else {
                return Err(LeaseError::Capacity);
            };
            let oldest = self
                .attempt_order
                .remove(index)
                .ok_or(LeaseError::Capacity)?;
            self.attempts.remove(&oldest);
        }
        self.attempts.insert(attempt_key.to_owned(), 0);
        self.attempt_order.push_back(attempt_key.to_owned());
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum LeaseDisposition {
    Expired,
    Acknowledged,
    Rebalanced,
}

fn delivery_key(subscription: &str, receipt: &ConsumeReceipt) -> String {
    format!(
        "{subscription}\0{}\0{}\0{}",
        receipt.topic, receipt.partition, receipt.offset
    )
}

#[cfg(test)]
mod tests {
    use std::mem::take as MemTake;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::task::yield_now as TaskYieldNow;

    use flektor_messaging::{AckStrength, ConsumeReceipt};
    use tokio::time::Instant;

    use super::{
        LeaseAcknowledgement, LeaseError, LeaseTable, OffsetTracker, PartitionCommit, RewindStatus,
    };

    fn receipt(id: &str, topic: &str, partition: i32, offset: i64) -> ConsumeReceipt {
        ConsumeReceipt {
            receipt_id: id.into(),
            topic: topic.into(),
            partition,
            offset,
            lease_expires_at: 1_760_000_000_000,
            delivery_id: format!("sub:{topic}:{partition}:{offset}"),
            attempt: 0,
            ack: AckStrength::Strong,
        }
    }

    #[test]
    fn offsets_commit_only_after_each_partition_has_a_contiguous_acknowledged_prefix() {
        // Arrange
        let mut tracker = OffsetTracker::new(4);
        tracker.register("orders", 0, 10).expect("register 10");
        tracker.register("orders", 0, 11).expect("register 11");
        tracker
            .register("audit", 0, 5)
            .expect("register other topic");

        // Act
        let later = tracker.acknowledge("orders", 0, 11);
        let other_topic = tracker.acknowledge("audit", 0, 5);
        let contiguous = tracker.acknowledge("orders", 0, 10);

        // Assert
        assert_eq!(later, None);
        assert_eq!(other_topic.map(|commit| commit.next_offset), Some(6));
        assert_eq!(contiguous.map(|commit| commit.next_offset), Some(12));
        assert_eq!(tracker.entries(), 3);
    }

    #[test]
    fn offsets_can_retry_a_failed_commit_and_release_window_after_success() {
        // Arrange
        let mut tracker = OffsetTracker::new(2);
        tracker.register("orders", 1, 20).expect("register 20");
        tracker.register("orders", 1, 21).expect("register 21");
        tracker.acknowledge("orders", 1, 20);
        let retry = tracker
            .acknowledge("orders", 1, 21)
            .expect("commit candidate");

        // Act
        let retry_same_commit = tracker
            .acknowledge("orders", 1, 20)
            .expect("failed commit remains retryable");
        tracker.commit_succeeded(&retry);

        // Assert
        assert_eq!(retry.next_offset, 22);
        assert_eq!(retry_same_commit.next_offset, 22);
        assert_eq!(tracker.entries(), 0);
    }

    #[test]
    fn failed_broker_commit_after_ack_keeps_the_offset_retryable() {
        // Arrange
        let mut leases = LeaseTable::new(2, 128);
        let mut tracker = OffsetTracker::new(2);
        let receipt = receipt("receipt-1", "orders", 0, 20);
        leases
            .issue(
                "orders-worker",
                receipt.clone(),
                Instant::now() + Duration::from_secs(60),
                8,
            )
            .expect("issue lease");
        tracker.register("orders", 0, 20).expect("register offset");
        let LeaseAcknowledgement::Active(active) = leases
            .acknowledge(&receipt.receipt_id, Instant::now())
            .expect("acknowledge active lease")
        else {
            panic!("first ACK must see an active lease");
        };
        assert_eq!(active.attempt, 1);
        leases.complete_ack(&receipt.receipt_id);
        let candidate = tracker
            .acknowledge("orders", 0, 20)
            .expect("contiguous ACK creates a commit candidate");
        let mut fail_once = true;
        let mut commit = |_candidate: &PartitionCommit| {
            if MemTake(&mut fail_once) {
                Err("injected broker commit failure")
            } else {
                Ok(())
            }
        };

        // Act
        let first_commit = commit(&candidate);
        let repeated_lease_ack = leases
            .acknowledge(&receipt.receipt_id, Instant::now())
            .expect("failed broker commit leaves the ACK idempotent");
        let retry_candidate = tracker
            .acknowledge("orders", 0, 20)
            .expect("failed broker commit leaves the offset candidate retryable");
        let retry_commit = commit(&retry_candidate);
        tracker.commit_succeeded(&retry_candidate);

        // Assert
        assert!(first_commit.is_err());
        assert_eq!(
            repeated_lease_ack,
            LeaseAcknowledgement::AlreadyAcknowledged
        );
        assert_eq!(retry_candidate, candidate);
        assert!(retry_commit.is_ok());
        assert_eq!(tracker.entries(), 0);
    }

    #[test]
    fn offset_tracking_rejects_unbounded_windows() {
        // Arrange
        let mut tracker = OffsetTracker::new(1);

        // Act
        let first = tracker.register("orders", 0, 1);
        let second = tracker.register("orders", 0, 2);

        // Assert
        assert!(first.is_ok());
        assert!(second.is_err());
        assert_eq!(tracker.entries(), 1);
    }

    #[test]
    fn leases_expire_for_redelivery_and_preserve_attempt_history() {
        // Arrange
        let now = Instant::now();
        let mut leases = LeaseTable::new(2, 1024);
        leases
            .issue(
                "orders-worker",
                receipt("receipt-1", "orders", 0, 10),
                now + Duration::from_millis(5),
                8,
            )
            .expect("lease one");

        // Act
        let expired = leases.expire(now + Duration::from_millis(10));
        let late_ack = leases.acknowledge("receipt-1", now + Duration::from_millis(11));
        leases
            .issue(
                "orders-worker",
                receipt("receipt-2", "orders", 0, 10),
                now + Duration::from_secs(1),
                8,
            )
            .expect("redelivery");

        // Assert
        assert_eq!(expired.len(), 1);
        assert_eq!(late_ack, Err(LeaseError::Expired));
        assert_eq!(leases.active_count(), 1);
        assert_eq!(leases.active_bytes(), 8);
        assert_eq!(leases.active["receipt-2"].receipt.attempt, 2);
    }

    #[test]
    fn unknown_and_previous_process_receipts_do_not_match_active_leases() {
        // Arrange
        let now = Instant::now();
        let mut leases = LeaseTable::new(2, 1024);
        leases
            .issue(
                "orders-worker",
                receipt("current:receipt-1", "orders", 0, 10),
                now + Duration::from_secs(1),
                8,
            )
            .expect("lease");

        // Act
        let previous = leases.acknowledge("previous:receipt-1", now);
        let unknown = leases.acknowledge("unknown", now);

        // Assert
        assert_eq!(previous, Err(LeaseError::Unknown));
        assert_eq!(unknown, Err(LeaseError::Unknown));
    }

    #[test]
    fn revoked_partition_receipts_fail_with_a_rebalance_classification() {
        // Arrange
        let now = Instant::now();
        let mut leases = LeaseTable::new(2, 1024);
        leases
            .issue(
                "orders-worker",
                receipt("receipt-1", "orders", 0, 10),
                now + Duration::from_secs(1),
                8,
            )
            .expect("lease");

        // Act
        let revoked = leases.revoke_partition("orders", 0);
        let late_ack = leases.acknowledge("receipt-1", now);

        // Assert
        assert_eq!(revoked.len(), 1);
        assert_eq!(late_ack, Err(LeaseError::Rebalanced));
        assert_eq!(leases.active_count(), 0);
    }

    #[test]
    fn inflight_receipt_count_and_bytes_are_bounded() {
        // Arrange
        let now = Instant::now();
        let mut leases = LeaseTable::new(1, 8);
        leases
            .issue(
                "orders-worker",
                receipt("receipt-1", "orders", 0, 10),
                now + Duration::from_secs(1),
                8,
            )
            .expect("first lease");

        // Act
        let count_limited = leases.issue(
            "orders-worker",
            receipt("receipt-2", "orders", 0, 11),
            now + Duration::from_secs(1),
            1,
        );

        // Assert
        assert_eq!(count_limited, Err(LeaseError::Capacity));
        assert_eq!(leases.active_count(), 1);
        assert_eq!(leases.active_bytes(), 8);
    }

    #[tokio::test]
    async fn all_rewind_waiters_resume_after_the_last_seek_finishes() {
        // Arrange
        let status = Arc::new(RewindStatus::default());
        status.begin();
        let first = {
            let status = Arc::clone(&status);
            tokio::spawn(async move { status.wait().await })
        };
        let second = {
            let status = Arc::clone(&status);
            tokio::spawn(async move { status.wait().await })
        };

        // Act
        TaskYieldNow().await;
        status.finish();

        // Assert
        first.await.expect("first waiter completes");
        second.await.expect("second waiter completes");
    }
}
