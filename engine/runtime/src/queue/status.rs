use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::EntityRef;
use crate::domain::context::Scope;
use crate::domain::context::{Capability, SelectorFingerprint};
use crate::policy::rules::{LimitLevel, RuleId};
use crate::queue::{VQueueId, VQueueStats};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HolderKind {
    Workflow,
    Entity,
    Service,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BlockedKind {
    EntityLock,
    Concurrency,
    Rate,
    Deferred,

    NoMatchingWorker,
    QueuePaused,
    AwaitingTurn,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
#[non_exhaustive]
pub enum BlockedReason {
    EntityLock {
        entity: EntityRef,
        holder_kind: HolderKind,
    },
    Concurrency {
        level: LimitLevel,
        limit_key: String,
        rule: Option<RuleId>,
    },
    Rate {
        level: LimitLevel,
        limit_key: String,
        rule: Option<RuleId>,
        estimated_retry_at: Option<DateTime<Utc>>,
    },
    Deferred {
        until: DateTime<Utc>,
    },

    NoMatchingWorker {
        selector_fingerprint: SelectorFingerprint,
        missing_labels: BTreeSet<String>,
        missing_capabilities: BTreeSet<Capability>,
        observed_at: DateTime<Utc>,
    },
    QueuePaused,
    AwaitingTurn {
        position: Option<u64>,
    },
}

impl BlockedReason {
    pub fn kind(&self) -> BlockedKind {
        match self {
            Self::EntityLock { .. } => BlockedKind::EntityLock,
            Self::Concurrency { .. } => BlockedKind::Concurrency,
            Self::Rate { .. } => BlockedKind::Rate,
            Self::Deferred { .. } => BlockedKind::Deferred,
            Self::NoMatchingWorker { .. } => BlockedKind::NoMatchingWorker,
            Self::QueuePaused => BlockedKind::QueuePaused,
            Self::AwaitingTurn { .. } => BlockedKind::AwaitingTurn,
        }
    }

    pub fn resource(&self, scope: Option<&Scope>, since: DateTime<Utc>) -> BlockedResource {
        let (limit_key, rule_pattern, estimated_retry_at) = match self {
            Self::Concurrency {
                limit_key, rule, ..
            } => (
                Some(limit_key.clone()),
                rule.as_ref().map(ToString::to_string),
                None,
            ),
            Self::Rate {
                limit_key,
                rule,
                estimated_retry_at,
                ..
            } => (
                Some(limit_key.clone()),
                rule.as_ref().map(ToString::to_string),
                *estimated_retry_at,
            ),
            Self::Deferred { until } => (None, None, Some(*until)),
            _ => (None, None, None),
        };
        BlockedResource {
            kind: self.kind(),
            scope: scope.map(ToString::to_string),
            limit_key,
            rule_pattern,
            estimated_retry_at,
            since,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockedResource {
    pub kind: BlockedKind,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    pub rule_pattern: Option<String>,
    pub estimated_retry_at: Option<DateTime<Utc>>,
    pub since: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SchedulingStatus {
    Dormant,
    Empty,
    Ready,
    Scheduled {
        at: DateTime<Utc>,
    },
    BlockedOn {
        reason: BlockedReason,
        since: DateTime<Utc>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedBlockedState {
    pub reason: BlockedReason,
    pub since: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VQueueSchedulerStatus {
    pub queue: VQueueId,
    pub status: SchedulingStatus,
    pub head_item_id: Option<String>,
    pub stats: VQueueStats,
    #[serde(with = "duration_map")]
    pub blocked_totals: BTreeMap<BlockedKind, Duration>,
}

impl VQueueSchedulerStatus {
    pub fn from_state(
        queue: VQueueId,
        stats: VQueueStats,
        head_item_id: Option<String>,
        ready: bool,
        scheduled_at: Option<DateTime<Utc>>,
        blocked: Option<PersistedBlockedState>,
        now: DateTime<Utc>,
    ) -> Self {
        let status = if let Some(blocked) = blocked {
            SchedulingStatus::BlockedOn {
                reason: blocked.reason,
                since: blocked.since,
            }
        } else if stats.is_empty() && stats.running == 0 {
            SchedulingStatus::Dormant
        } else if stats.inbox == 0 && stats.running > 0 {
            SchedulingStatus::Empty
        } else if let Some(at) = scheduled_at {
            SchedulingStatus::Scheduled { at }
        } else if ready {
            SchedulingStatus::Ready
        } else {
            SchedulingStatus::BlockedOn {
                reason: BlockedReason::AwaitingTurn { position: None },
                since: now,
            }
        };
        Self {
            queue,
            status,
            head_item_id,
            stats,
            blocked_totals: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct BlockedStateTracker {
    current: Option<PersistedBlockedState>,
    totals: BTreeMap<BlockedKind, Duration>,
    writes: u64,
}

impl BlockedStateTracker {
    pub fn observe(&mut self, reason: Option<BlockedReason>, now: DateTime<Utc>) -> bool {
        let same = match (&self.current, &reason) {
            (None, None) => true,
            (Some(current), Some(next)) => current.reason == *next,
            _ => false,
        };
        if same {
            return false;
        }
        if let Some(previous) = &self.current {
            let elapsed = now
                .signed_duration_since(previous.since)
                .num_milliseconds()
                .max(0);
            *self.totals.entry(previous.reason.kind()).or_default() +=
                Duration::from_millis(elapsed as u64);
        }
        self.current = reason.map(|reason| PersistedBlockedState { reason, since: now });
        self.writes += 1;
        true
    }

    pub fn rebuild(persisted: Option<PersistedBlockedState>, now: DateTime<Utc>) -> Self {
        let mut tracker = Self {
            current: persisted,
            ..Self::default()
        };
        if let Some(current) = &tracker.current {
            let elapsed = now
                .signed_duration_since(current.since)
                .num_milliseconds()
                .max(0);
            tracker
                .totals
                .insert(current.reason.kind(), Duration::from_millis(elapsed as u64));
        }
        tracker
    }

    pub fn current(&self) -> Option<&PersistedBlockedState> {
        self.current.as_ref()
    }

    pub fn totals(&self) -> &BTreeMap<BlockedKind, Duration> {
        &self.totals
    }

    pub fn writes(&self) -> u64 {
        self.writes
    }
}

mod duration_map {
    use std::time::Duration;

    use crate::queue::status::BlockedKind;
    use serde::ser::SerializeMap;
    use serde::{Deserialize, Deserializer, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S>(
        values: &BTreeMap<BlockedKind, Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(values.len()))?;
        for (key, value) in values {
            map.serialize_entry(key, &(value.as_millis().min(u128::from(u64::MAX)) as u64))?;
        }
        map.end()
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<BTreeMap<BlockedKind, Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let values = BTreeMap::<BlockedKind, u64>::deserialize(deserializer)?;
        Ok(values
            .into_iter()
            .map(|(key, value)| (key, Duration::from_millis(value)))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{EntityKey, WorkerSelector};

    use crate::queue::status::{
        BTreeMap, BTreeSet, BlockedKind, BlockedReason, BlockedStateTracker, Duration, EntityRef,
        HolderKind, LimitLevel, PersistedBlockedState, RuleId, SchedulingStatus, Scope, Utc,
        VQueueId, VQueueSchedulerStatus, VQueueStats,
    };
    use chrono::Duration as ChronoDuration;

    #[test]
    fn blocked_reasons_expose_kinds_resources_and_tracker_totals() {
        let now = Utc::now();
        let reason = BlockedReason::Rate {
            level: LimitLevel::Namespace,
            limit_key: "api".into(),
            rule: Some(RuleId::new("rate").unwrap()),
            estimated_retry_at: Some(now + ChronoDuration::seconds(5)),
        };

        // Arrange
        let mut tracker = BlockedStateTracker::default();

        // Act
        let changed = tracker.observe(Some(reason.clone()), now);
        let unchanged = tracker.observe(Some(reason.clone()), now + ChronoDuration::seconds(1));
        let finished = tracker.observe(None, now + ChronoDuration::seconds(3));
        let resource = reason.resource(None, now);

        // Assert
        assert!(changed);
        assert!(!unchanged);
        assert!(finished);
        assert_eq!(tracker.writes(), 2);
        assert_eq!(tracker.current(), None);
        assert_eq!(tracker.totals()[&BlockedKind::Rate], Duration::from_secs(3));
        assert_eq!(resource.kind, BlockedKind::Rate);
        assert_eq!(resource.limit_key.as_deref(), Some("api"));
        assert_eq!(resource.rule_pattern.as_deref(), Some("rate"));
    }

    #[test]
    fn queue_status_distinguishes_dormant_empty_scheduled_ready_and_blocked_states() {
        let queue = VQueueId::named("orders");
        let now = Utc::now();

        // Arrange
        let dormant = VQueueSchedulerStatus::from_state(
            queue.clone(),
            VQueueStats::default(),
            None,
            false,
            None,
            None,
            now,
        );
        let empty = VQueueSchedulerStatus::from_state(
            queue.clone(),
            VQueueStats {
                running: 1,
                ..VQueueStats::default()
            },
            None,
            false,
            None,
            None,
            now,
        );

        // Act
        let ready = VQueueSchedulerStatus::from_state(
            queue.clone(),
            VQueueStats {
                inbox: 1,
                ..VQueueStats::default()
            },
            Some("job-1".into()),
            true,
            None,
            None,
            now,
        );
        let scheduled = VQueueSchedulerStatus::from_state(
            queue.clone(),
            VQueueStats {
                inbox: 1,
                ..VQueueStats::default()
            },
            None,
            false,
            Some(now),
            None,
            now,
        );
        let blocked = VQueueSchedulerStatus::from_state(
            queue,
            VQueueStats {
                inbox: 1,
                ..VQueueStats::default()
            },
            None,
            false,
            None,
            None,
            now,
        );

        // Assert
        assert!(matches!(dormant.status, SchedulingStatus::Dormant));
        assert!(matches!(empty.status, SchedulingStatus::Empty));
        assert!(matches!(ready.status, SchedulingStatus::Ready));
        assert!(matches!(
            scheduled.status,
            SchedulingStatus::Scheduled { .. }
        ));
        assert!(matches!(blocked.status, SchedulingStatus::BlockedOn { .. }));
    }

    #[test]
    fn blocked_reason_variants_map_to_resources_and_round_trip_duration_totals() {
        let now = Utc::now();
        let entity = EntityRef::new(
            "org",
            "project",
            "namespace",
            "environment",
            "service",
            EntityKey::new("key").unwrap(),
        )
        .unwrap();
        let scope = Scope::new("tenant-a").unwrap();
        let reasons = [
            BlockedReason::EntityLock {
                entity,
                holder_kind: HolderKind::Entity,
            },
            BlockedReason::Concurrency {
                level: LimitLevel::Service,
                limit_key: "service".into(),
                rule: None,
            },
            BlockedReason::Deferred { until: now },
            BlockedReason::NoMatchingWorker {
                selector_fingerprint: WorkerSelector::default().fingerprint(),
                missing_labels: BTreeSet::from(["region".into()]),
                missing_capabilities: BTreeSet::new(),
                observed_at: now,
            },
            BlockedReason::QueuePaused,
            BlockedReason::AwaitingTurn { position: Some(2) },
        ];

        // Arrange
        let mut tracker = BlockedStateTracker::default();

        // Act
        for (index, reason) in reasons.iter().cloned().enumerate() {
            assert!(tracker.observe(Some(reason), now + ChronoDuration::seconds(index as i64)));
        }
        let resource = reasons[1].resource(Some(&scope), now);
        let deferred = reasons[2].resource(None, now);
        let json = serde_json::to_value(VQueueSchedulerStatus {
            queue: VQueueId::named("orders"),
            status: SchedulingStatus::Ready,
            head_item_id: None,
            stats: VQueueStats::default(),
            blocked_totals: BTreeMap::from([(BlockedKind::Deferred, Duration::from_millis(42))]),
        })
        .unwrap();
        let decoded: VQueueSchedulerStatus = serde_json::from_value(json).unwrap();
        let rebuilt = BlockedStateTracker::rebuild(
            Some(PersistedBlockedState {
                reason: BlockedReason::QueuePaused,
                since: now,
            }),
            now + ChronoDuration::seconds(4),
        );
        let future = BlockedStateTracker::rebuild(
            Some(PersistedBlockedState {
                reason: BlockedReason::QueuePaused,
                since: now + ChronoDuration::seconds(4),
            }),
            now,
        );

        // Assert
        assert_eq!(reasons[0].kind(), BlockedKind::EntityLock);
        assert_eq!(reasons[3].kind(), BlockedKind::NoMatchingWorker);
        assert_eq!(reasons[4].kind(), BlockedKind::QueuePaused);
        assert_eq!(reasons[5].kind(), BlockedKind::AwaitingTurn);
        assert_eq!(resource.scope.as_deref(), Some("tenant-a"));
        assert_eq!(resource.limit_key.as_deref(), Some("service"));
        assert_eq!(deferred.estimated_retry_at, Some(now));
        assert_eq!(
            decoded.blocked_totals[&BlockedKind::Deferred],
            Duration::from_millis(42)
        );
        assert_eq!(
            rebuilt.totals()[&BlockedKind::QueuePaused],
            Duration::from_secs(4)
        );
        assert_eq!(future.totals()[&BlockedKind::QueuePaused], Duration::ZERO);
    }
}
