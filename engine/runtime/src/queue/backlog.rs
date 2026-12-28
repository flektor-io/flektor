use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
use crate::domain::workflow::LimitSet;
use crate::queue::ItemStage;
use crate::telemetry::Metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkClass {
    Interactive,
    Send,
    Continuation,
    Batch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SheddingAction {
    Reject,
    Shed,
    ExpireOldest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SheddingReason {
    Items,
    Bytes,
    Age,
    ExpireOldest,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacklogPolicy {
    pub max_items: Option<u64>,
    pub max_bytes: Option<u64>,
    #[serde(with = "duration_millis_option")]
    pub max_age: Option<Duration>,
    pub on_exceeded: SheddingAction,
    pub protected: BTreeSet<WorkClass>,
    #[serde(with = "duration_millis")]
    pub min_backoff: Duration,
    #[serde(with = "duration_millis")]
    pub jitter: Duration,
}

impl Default for BacklogPolicy {
    fn default() -> Self {
        Self {
            max_items: None,
            max_bytes: None,
            max_age: None,
            on_exceeded: SheddingAction::Reject,
            protected: BTreeSet::from([WorkClass::Continuation]),
            min_backoff: Duration::from_secs(1),
            jitter: Duration::from_millis(250),
        }
    }
}

impl BacklogPolicy {
    pub fn normalize(mut self, limits: &LimitSet) -> Result<Self, CoreError> {
        if self.max_items == Some(0)
            || self.max_bytes == Some(0)
            || self.max_age.is_some_and(|age| age.is_zero())
        {
            return Err(CoreError::InvalidCommand {
                reason: "backlog limits must be positive".into(),
            });
        }
        self.max_bytes = self
            .max_bytes
            .map(|max_bytes| max_bytes.min(limits.transport_bytes as u64));
        Ok(self)
    }

    pub fn admit(
        &self,
        snapshot: &BacklogSnapshot,
        class: WorkClass,
        bytes: usize,
        now: DateTime<Utc>,
    ) -> AdmissionDecision {
        let mut reasons = Vec::new();
        if self
            .max_items
            .is_some_and(|limit| snapshot.items.saturating_add(1) > limit)
        {
            reasons.push(SheddingReason::Items);
        }
        if self
            .max_bytes
            .is_some_and(|limit| snapshot.bytes.saturating_add(bytes as u64) > limit)
        {
            reasons.push(SheddingReason::Bytes);
        }
        if self.max_age.is_some_and(|max_age| {
            snapshot.oldest_enqueued_at.is_some_and(|oldest| {
                now.signed_duration_since(oldest)
                    >= chrono::Duration::from_std(max_age).unwrap_or_default()
            })
        }) {
            reasons.push(SheddingReason::Age);
        }
        let observed = snapshot.clone();
        let class_name = match class {
            WorkClass::Interactive => "interactive",
            WorkClass::Send => "send",
            WorkClass::Continuation => "continuation",
            WorkClass::Batch => "batch",
        };
        if reasons.is_empty() || self.protected.contains(&class) {
            Metrics::backlog_admission("admit", class_name);
            return AdmissionDecision {
                verdict: AdmissionVerdict::Admit,
                observed,
            };
        }
        let reason = reasons[0];
        let decision = match self.on_exceeded {
            SheddingAction::Reject => AdmissionDecision {
                verdict: AdmissionVerdict::Reject {
                    reason,
                    retry_after: self.retry_after(snapshot, now),
                },
                observed,
            },
            SheddingAction::Shed => AdmissionDecision {
                verdict: AdmissionVerdict::AdmitDegraded { reason },
                observed,
            },
            SheddingAction::ExpireOldest => AdmissionDecision {
                verdict: AdmissionVerdict::AdmitDegraded {
                    reason: SheddingReason::ExpireOldest,
                },
                observed,
            },
        };
        Metrics::backlog_admission(
            match decision.verdict {
                AdmissionVerdict::Admit => "admit",
                AdmissionVerdict::AdmitDegraded { .. } => "admit_degraded",
                AdmissionVerdict::Reject { .. } => "reject",
            },
            class_name,
        );
        decision
    }

    pub fn expire_candidates(
        &self,
        items: &[BacklogItem],
        now: DateTime<Utc>,
    ) -> Vec<BacklogExpiry> {
        let Some(max_age) = self.max_age else {
            return Vec::new();
        };
        let Ok(max_age) = chrono::Duration::from_std(max_age) else {
            return Vec::new();
        };
        let mut candidates: Vec<&BacklogItem> = items
            .iter()
            .filter(|item| {
                item.stage != ItemStage::Finished
                    && !self.protected.contains(&item.class)
                    && now.signed_duration_since(item.enqueued_at) >= max_age
            })
            .collect();
        candidates.sort_by_key(|item| (item.enqueued_at, item.item_id.clone()));
        candidates
            .into_iter()
            .map(|item| BacklogExpiry {
                item_id: item.item_id.clone(),
                reason: "backlog expiry".into(),
            })
            .collect()
    }

    fn retry_after(&self, snapshot: &BacklogSnapshot, now: DateTime<Utc>) -> Option<Duration> {
        let throughput = snapshot.throughput_per_second?.max(f64::EPSILON);
        let excess = self.max_items.map_or(0, |limit| {
            snapshot.items.saturating_add(1).saturating_sub(limit)
        });
        let base = Duration::from_secs_f64(excess as f64 / throughput).max(self.min_backoff);
        let jitter_ms = self.jitter.as_millis();
        let jitter = if jitter_ms == 0 {
            Duration::ZERO
        } else {
            Duration::from_millis(
                ((snapshot.items as u128 + now.timestamp_millis().unsigned_abs() as u128)
                    % (jitter_ms + 1)) as u64,
            )
        };
        Some(base + jitter)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacklogSnapshot {
    pub items: u64,
    pub bytes: u64,
    pub oldest_enqueued_at: Option<DateTime<Utc>>,
    pub throughput_per_second: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionDecision {
    pub verdict: AdmissionVerdict,
    pub observed: BacklogSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AdmissionVerdict {
    Admit,
    AdmitDegraded {
        reason: SheddingReason,
    },
    Reject {
        reason: SheddingReason,
        #[serde(with = "duration_millis_option")]
        retry_after: Option<Duration>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacklogItem {
    pub item_id: String,
    pub class: WorkClass,
    pub stage: ItemStage,
    pub enqueued_at: DateTime<Utc>,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacklogExpiry {
    pub item_id: String,
    pub reason: String,
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis().min(u128::from(u64::MAX)) as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

mod duration_millis_option {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(value: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        value
            .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<u64>::deserialize(deserializer).map(|value| value.map(Duration::from_millis))
    }
}

#[cfg(test)]
mod tests {
    use crate::queue::backlog::{
        AdmissionVerdict, BTreeSet, BacklogItem, BacklogPolicy, BacklogSnapshot, DateTime,
        Duration, ItemStage, LimitSet, SheddingAction, SheddingReason, Utc, WorkClass,
    };
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap()
    }

    #[test]
    fn backlog_admission_handles_limits_protection_and_shedding_actions() {
        let snapshot = BacklogSnapshot {
            items: 3,
            bytes: 90,
            oldest_enqueued_at: Some(now() - chrono::Duration::seconds(10)),
            throughput_per_second: Some(2.0),
        };

        // Arrange
        let mut policy = BacklogPolicy {
            max_items: Some(3),
            max_bytes: Some(100),
            max_age: Some(Duration::from_secs(5)),
            ..BacklogPolicy::default()
        };

        // Act
        let rejected = policy.admit(&snapshot, WorkClass::Interactive, 20, now());
        policy.on_exceeded = SheddingAction::Shed;
        let degraded = policy.admit(&snapshot, WorkClass::Interactive, 20, now());
        policy.on_exceeded = SheddingAction::ExpireOldest;
        let protected = policy.admit(&snapshot, WorkClass::Continuation, 20, now());

        // Assert
        assert!(matches!(
            rejected.verdict,
            AdmissionVerdict::Reject {
                reason: SheddingReason::Items,
                retry_after: Some(_)
            }
        ));
        assert!(matches!(
            degraded.verdict,
            AdmissionVerdict::AdmitDegraded {
                reason: SheddingReason::Items
            }
        ));
        assert_eq!(protected.verdict, AdmissionVerdict::Admit);
        assert!(policy.normalize(&LimitSet::default()).is_ok());
        assert!(
            BacklogPolicy {
                max_items: Some(0),
                ..BacklogPolicy::default()
            }
            .normalize(&LimitSet::default())
            .is_err()
        );
    }

    #[test]
    fn backlog_expiry_orders_eligible_items_and_skips_finished_or_protected_items() {
        let timestamp = now();
        let policy = BacklogPolicy {
            max_age: Some(Duration::from_secs(10)),
            protected: BTreeSet::from([WorkClass::Continuation]),
            ..BacklogPolicy::default()
        };

        // Arrange
        let items = vec![
            BacklogItem {
                item_id: "b".into(),
                class: WorkClass::Interactive,
                stage: ItemStage::Inbox,
                enqueued_at: timestamp - chrono::Duration::seconds(20),
                bytes: 1,
            },
            BacklogItem {
                item_id: "a".into(),
                class: WorkClass::Interactive,
                stage: ItemStage::Inbox,
                enqueued_at: timestamp - chrono::Duration::seconds(20),
                bytes: 1,
            },
            BacklogItem {
                item_id: "protected".into(),
                class: WorkClass::Continuation,
                stage: ItemStage::Inbox,
                enqueued_at: timestamp - chrono::Duration::seconds(20),
                bytes: 1,
            },
            BacklogItem {
                item_id: "finished".into(),
                class: WorkClass::Interactive,
                stage: ItemStage::Finished,
                enqueued_at: timestamp - chrono::Duration::seconds(20),
                bytes: 1,
            },
        ];

        // Act
        let expired = policy.expire_candidates(&items, timestamp);

        // Assert
        assert_eq!(
            expired
                .iter()
                .map(|item| item.item_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert!(
            policy
                .expire_candidates(&items, timestamp - chrono::Duration::seconds(30))
                .is_empty()
        );
    }

    #[test]
    fn backlog_admission_covers_byte_age_and_expire_oldest_decisions() {
        let timestamp = now();
        let snapshot = BacklogSnapshot {
            items: 2,
            bytes: 9,
            oldest_enqueued_at: Some(timestamp - chrono::Duration::seconds(20)),
            throughput_per_second: None,
        };

        // Arrange
        let byte_policy = BacklogPolicy {
            max_bytes: Some(10),
            jitter: Duration::ZERO,
            ..BacklogPolicy::default()
        };
        let age_policy = BacklogPolicy {
            max_age: Some(Duration::from_secs(10)),
            on_exceeded: SheddingAction::ExpireOldest,
            ..BacklogPolicy::default()
        };

        // Act
        let byte_decision = byte_policy.admit(&snapshot, WorkClass::Send, 2, timestamp);
        let age_decision = age_policy.admit(&snapshot, WorkClass::Batch, 1, timestamp);
        let no_throughput = BacklogPolicy {
            max_items: Some(1),
            ..BacklogPolicy::default()
        }
        .admit(&snapshot, WorkClass::Interactive, 1, timestamp);
        let no_age = BacklogPolicy::default().expire_candidates(&[], timestamp);

        // Assert
        assert!(matches!(
            byte_decision.verdict,
            AdmissionVerdict::Reject {
                reason: SheddingReason::Bytes,
                retry_after: None
            }
        ));
        assert_eq!(
            age_decision.verdict,
            AdmissionVerdict::AdmitDegraded {
                reason: SheddingReason::ExpireOldest
            }
        );
        assert!(matches!(
            no_throughput.verdict,
            AdmissionVerdict::Reject {
                retry_after: None,
                ..
            }
        ));
        assert!(no_age.is_empty());
        assert_eq!(
            byte_policy
                .normalize(&LimitSet {
                    transport_bytes: 5,
                    ..LimitSet::default()
                })
                .unwrap()
                .max_bytes,
            Some(5)
        );
    }
}
