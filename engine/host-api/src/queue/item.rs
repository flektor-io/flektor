use crate::domain::context::{ExecutionContext, ExecutionRef, InvocationTarget};
use crate::domain::error::CoreError;
use crate::domain::state::{ErrorEvent, Job};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VQueueId(String);

impl VQueueId {
    pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "virtual queue id is empty".into(),
            });
        }
        Ok(Self(value))
    }

    pub fn derive(context: &ExecutionContext, target: &InvocationTarget) -> Self {
        let scope = target
            .scope()
            .map_or_else(|| target.canonical(), ToString::to_string);
        Self(format!(
            "vq:{}/{}/{}",
            context.namespace, context.environment, scope
        ))
    }

    pub fn for_execution(execution: &ExecutionRef, namespace: &str, environment: &str) -> Self {
        Self(format!(
            "vq:{namespace}/{environment}/workflow:{}",
            execution.execution_id
        ))
    }

    pub fn named(queue_id: &str) -> Self {
        Self(format!("vq:named:{queue_id}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VQueueId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemKey {
    pub has_lock: bool,
    pub run_at: DateTime<Utc>,
    pub seq: u64,
    pub item_id: String,
}

impl Ord for ItemKey {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .has_lock
            .cmp(&self.has_lock)
            .then_with(|| self.run_at.cmp(&other.run_at))
            .then_with(|| self.seq.cmp(&other.seq))
            .then_with(|| self.item_id.cmp(&other.item_id))
    }
}

impl PartialOrd for ItemKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ItemStage {
    #[default]
    Inbox,
    Running,
    Suspended,
    Paused,
    Finished,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
#[non_exhaustive]
pub enum YieldReason {
    LeaseLost,
    TransientError { attempt: i32 },
    Backpressure { kind: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ItemStatus {
    New,
    Scheduled {
        run_at: DateTime<Utc>,
    },
    Started {
        holder: String,
        lease_expires_at: DateTime<Utc>,
    },
    BackingOff {
        attempt: i32,
        next_at: DateTime<Utc>,
    },
    Yielded {
        reason: YieldReason,
    },
    Succeeded,
    Failed {
        error: ErrorEvent,
    },
    Cancelled {
        reason: String,
    },
    Killed {
        reason: String,
    },
}

impl ItemStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed { .. } | Self::Cancelled { .. } | Self::Killed { .. }
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueItem {
    pub schema_version: i32,
    pub item_id: String,
    pub queue: VQueueId,
    pub key: ItemKey,
    pub stage: ItemStage,
    pub status: ItemStatus,
    pub job: Job,
    pub enqueued_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<DateTime<Utc>>,
}

impl QueueItem {
    pub const SCHEMA_VERSION: i32 = 1;

    pub fn new(job: Job) -> Self {
        Self::new_at(job, Utc::now())
    }

    pub fn new_at(job: Job, now: DateTime<Utc>) -> Self {
        let item_id = job.invocation_id.to_string();
        let queue = VQueueId::for_execution(&job.execution, &job.namespace, &job.environment);
        Self {
            schema_version: Self::SCHEMA_VERSION,
            item_id: item_id.clone(),
            queue,
            key: ItemKey {
                has_lock: false,
                run_at: now,
                seq: 0,
                item_id,
            },
            stage: ItemStage::Inbox,
            status: ItemStatus::New,
            job,
            enqueued_at: now,
            lease_expires_at: None,
        }
    }

    pub fn with_queue(mut self, queue: VQueueId) -> Self {
        self.queue = queue;
        self
    }

    pub fn with_run_at(self, run_at: DateTime<Utc>) -> Self {
        self.with_run_at_at(run_at, Utc::now())
    }

    pub fn with_run_at_at(mut self, run_at: DateTime<Utc>, now: DateTime<Utc>) -> Self {
        self.key.run_at = run_at;
        self.status = if run_at > now {
            ItemStatus::Scheduled { run_at }
        } else {
            ItemStatus::New
        };
        self
    }

    pub fn with_lock_hint(mut self, has_lock: bool) -> Self {
        self.key.has_lock = has_lock;
        self
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ItemTransition {
    Start {
        holder: String,
        lease_expires_at: DateTime<Utc>,
    },
    Suspend {
        reason: String,
    },
    Backoff {
        attempt: i32,
        next_at: DateTime<Utc>,
    },
    Yield {
        reason: YieldReason,
    },
    Resume,
    FinishSucceeded,
    FinishFailed {
        error: ErrorEvent,
    },
    Cancel {
        reason: String,
    },
    Kill {
        reason: String,
    },
}

impl ItemTransition {
    pub fn finish_succeeded() -> Self {
        Self::FinishSucceeded
    }

    pub fn back_off(attempt: i32, next_at: DateTime<Utc>) -> Self {
        Self::Backoff { attempt, next_at }
    }

    pub fn finish_failed(error: ErrorEvent) -> Self {
        Self::FinishFailed { error }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueReceipt {
    pub item_id: String,
    pub queue: VQueueId,
    pub seq: u64,
    pub duplicate: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeasedItem {
    pub item: QueueItem,
    pub holder: String,
    pub lease_expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VQueueStats {
    pub inbox: u64,
    pub running: u64,
    pub suspended: u64,
    pub paused: u64,
    pub finished: u64,
    pub oldest_enqueued_at: Option<DateTime<Utc>>,
    pub paused_queue: bool,
}

impl VQueueStats {
    pub fn len(&self) -> u64 {
        self.inbox + self.running + self.suspended + self.paused
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_active(&self) -> bool {
        self.running > 0 || (self.inbox > 0 && !self.paused_queue)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::error::{ErrorCode, ErrorPhase};

    use crate::queue::item::{
        DateTime, ErrorEvent, ExecutionContext, ExecutionRef, InvocationTarget, ItemKey, ItemStage,
        ItemStatus, ItemTransition, Job, Ordering, QueueItem, Utc, VQueueId, VQueueStats,
        YieldReason,
    };

    fn job() -> Job {
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "invocation_id": "inv-1",
            "namespace": "tenant",
            "environment": "prod",
            "generation": 1,
            "transition_id": "transition-1",
            "node": {"id": "step", "operation": "mapping"}
        }))
        .expect("job")
    }

    #[test]
    fn a_queue_id_is_derived_from_the_context_and_the_target() {
        // Arrange
        let context = ExecutionContext {
            namespace: "tenant".into(),
            environment: "prod".into(),
            ..ExecutionContext::default()
        };
        let target = InvocationTarget::default();

        // Act
        let derived = VQueueId::derive(&context, &target);
        let valid = VQueueId::new("vq:custom").expect("id");

        // Assert
        assert!(derived.as_str().starts_with("vq:tenant/prod/"));
        assert_eq!(valid.to_string(), "vq:custom");
    }

    #[test]
    fn items_are_ordered_by_lock_then_schedule_then_sequence() {
        // Arrange
        let base = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let locked = ItemKey {
            has_lock: true,
            run_at: base,
            seq: 5,
            item_id: "b".into(),
        };
        let unlocked = ItemKey {
            has_lock: false,
            run_at: base,
            seq: 1,
            item_id: "a".into(),
        };
        let later = ItemKey {
            run_at: base + chrono::Duration::seconds(10),
            ..unlocked.clone()
        };
        let higher_seq = ItemKey {
            seq: 9,
            ..unlocked.clone()
        };
        let other_id = ItemKey {
            item_id: "z".into(),
            ..unlocked.clone()
        };

        // Act
        let lock_first = locked.cmp(&unlocked);
        let schedule = unlocked.cmp(&later);
        let sequence = unlocked.cmp(&higher_seq);
        let tie_break = unlocked.cmp(&other_id);
        let partial = unlocked.partial_cmp(&later);

        // Assert
        assert_eq!(lock_first, Ordering::Less);
        assert_eq!(schedule, Ordering::Less);
        assert_eq!(sequence, Ordering::Less);
        assert_eq!(tie_break, Ordering::Less);
        assert_eq!(partial, Some(Ordering::Less));
    }

    #[test]
    fn only_a_settled_item_status_is_terminal() {
        // Arrange
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let statuses = [
            ItemStatus::New,
            ItemStatus::Scheduled { run_at: now },
            ItemStatus::Started {
                holder: "worker".into(),
                lease_expires_at: now,
            },
            ItemStatus::BackingOff {
                attempt: 1,
                next_at: now,
            },
            ItemStatus::Yielded {
                reason: YieldReason::LeaseLost,
            },
            ItemStatus::Succeeded,
            ItemStatus::Cancelled {
                reason: "stop".into(),
            },
            ItemStatus::Killed {
                reason: "stop".into(),
            },
        ];

        // Act
        let terminal = statuses.each_ref().map(ItemStatus::is_terminal);

        // Assert
        assert_eq!(
            terminal,
            [false, false, false, false, false, true, true, true]
        );
    }

    #[test]
    fn a_new_item_starts_in_the_inbox_on_its_execution_queue() {
        // Arrange
        let job = job();

        // Act
        let item = QueueItem::new(job);

        // Assert
        assert_eq!(item.schema_version, QueueItem::SCHEMA_VERSION);
        assert_eq!(item.item_id, "inv-1");
        assert_eq!(item.queue.as_str(), "vq:tenant/prod/workflow:exec-1");
        assert!(matches!(item.stage, ItemStage::Inbox));
        assert!(matches!(item.status, ItemStatus::New));
        assert!(!item.key.has_lock);
        assert!(item.lease_expires_at.is_none());
    }

    #[test]
    fn an_item_can_be_scheduled_against_a_fixed_authority_timestamp() {
        // Arrange
        let now = DateTime::<Utc>::from_timestamp(100, 0).expect("timestamp");
        let future = DateTime::<Utc>::from_timestamp(200, 0).expect("timestamp");

        // Act
        let item = QueueItem::new_at(job(), now).with_run_at_at(future, now);

        // Assert
        assert_eq!(item.enqueued_at, now);
        assert!(matches!(item.status, ItemStatus::Scheduled { run_at } if run_at == future));
    }

    #[test]
    fn an_item_scheduled_in_the_future_is_not_ready_yet() {
        // Arrange
        let future = Utc::now() + chrono::Duration::hours(1);
        let past = Utc::now() - chrono::Duration::hours(1);

        // Act
        let scheduled = QueueItem::new(job())
            .with_queue(VQueueId::named("orders"))
            .with_run_at(future)
            .with_lock_hint(true);
        let ready = QueueItem::new(job()).with_run_at(past);

        // Assert
        assert_eq!(scheduled.queue.as_str(), "vq:named:orders");
        assert!(matches!(scheduled.status, ItemStatus::Scheduled { .. }));
        assert!(scheduled.key.has_lock);
        assert!(matches!(ready.status, ItemStatus::New));
    }

    #[test]
    fn the_transition_constructors_build_their_own_variant() {
        // Arrange
        let next_at = DateTime::<Utc>::from_timestamp(60, 0).expect("timestamp");
        let error = ErrorEvent {
            code: ErrorCode::Internal,
            phase: ErrorPhase::NodeRun,
            message: "boom".into(),
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        };

        // Act
        let succeeded = ItemTransition::finish_succeeded();
        let backoff = ItemTransition::back_off(3, next_at);
        let failed = ItemTransition::finish_failed(error);

        // Assert
        assert!(matches!(succeeded, ItemTransition::FinishSucceeded));
        assert!(matches!(
            backoff,
            ItemTransition::Backoff { attempt: 3, .. }
        ));
        assert!(matches!(failed, ItemTransition::FinishFailed { .. }));
    }

    #[test]
    fn virtual_queue_ids_validate_and_preserve_their_canonical_forms() {
        // Arrange
        let named = VQueueId::named("orders");
        let execution = ExecutionRef::new("execution", "run").unwrap();

        // Act
        let from_execution = VQueueId::for_execution(&execution, "tenant", "prod");
        let empty = VQueueId::new(" ");

        // Assert
        assert_eq!(named.as_str(), "vq:named:orders");
        assert_eq!(from_execution.as_str(), "vq:tenant/prod/workflow:execution");
        assert!(empty.is_err());
        assert_eq!(named.to_string(), "vq:named:orders");
    }

    #[test]
    fn queue_stats_distinguish_empty_and_active_queues() {
        // Arrange
        let empty = VQueueStats::default();
        let inbox = VQueueStats {
            inbox: 2,
            ..VQueueStats::default()
        };
        let paused = VQueueStats {
            inbox: 2,
            paused_queue: true,
            ..VQueueStats::default()
        };
        let running = VQueueStats {
            running: 1,
            ..VQueueStats::default()
        };

        // Act
        let values = [
            (empty, false),
            (inbox, true),
            (paused, false),
            (running, true),
        ];

        // Assert
        for (stats, active) in values {
            if stats.is_empty() {
                assert_eq!(stats.len(), 0);
            } else {
                assert!(!stats.is_empty());
            }
            assert_eq!(stats.is_active(), active);
        }
    }
}
