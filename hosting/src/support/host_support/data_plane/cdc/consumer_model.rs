//! Durable CDC consumer model and snapshot validation.

use crate::host_support::data_plane::{
    CdcJournal, CdcJournalEntry, ChangeBatch, CheckpointRetentionPolicy, ConsumerLease,
};
use crate::host_support::ports::DATA_PLANE_ERRORS;
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CdcProfile {
    Microbatch,
    Consumer,
    ConsumerBounded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsumerLifecycle {
    Active,
    Suspended,
    Cancelled,
}

/// Tracks one CDC consumer's lifecycle and the fencing lease used to commit checkpoints.
///
/// A consumer may suspend and resume until it is cancelled. Cancellation is terminal. A commit is
/// accepted only when the supplied epoch equals the consumer's current lease epoch, so a worker
/// that lost its lease cannot advance the checkpoint after a rebalance. The `Consumer` profile
/// additionally requires a positive epoch when constructed; snapshots apply that lease invariant
/// to every profile when restored.
///
/// # Errors
///
/// [`DurableConsumer::new`] returns [`CoreError`] when the `Consumer` profile has a non-positive
/// epoch. [`suspend`](Self::suspend) and [`resume`](Self::resume) return a classified
/// `CONSUMER_CANCELLED` error after cancellation. [`can_commit`](Self::can_commit) returns a
/// classified cancellation or `EPOCH_FENCED` error when the lease is stale.
///
/// # Examples
///
/// ```
/// use flektor_host::host_support::data_plane::{
///     CheckpointRetentionPolicy, CdcProfile, ConsumerLease, DurableConsumer,
/// };
///
/// let lease = ConsumerLease {
///     pipeline_id: "orders".into(),
///     shard: "0".into(),
///     owner: "worker-a".into(),
///     epoch: 1,
///     checkpoint: None,
/// };
/// let consumer = DurableConsumer::new(
///     CdcProfile::Consumer,
///     lease,
///     CheckpointRetentionPolicy::Fail,
/// ).expect("positive lease epoch");
/// consumer.can_commit(1).expect("current lease epoch");
/// ```
#[derive(Clone, Debug)]
pub struct DurableConsumer {
    pub profile: CdcProfile,
    pub lease: ConsumerLease,
    pub lifecycle: ConsumerLifecycle,
    pub retention_policy: CheckpointRetentionPolicy,
}

impl DurableConsumer {
    /// Creates an active consumer after validating the profile's lease requirements.
    ///
    /// A durable `Consumer` profile must start with a positive fencing epoch. Other profiles are
    /// still fenced by [`can_commit`](Self::can_commit) and by snapshot validation.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError`] if the profile is `Consumer` and `lease.epoch` is not positive.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_host::host_support::data_plane::{
    ///     CheckpointRetentionPolicy, CdcProfile, ConsumerLease, DurableConsumer,
    /// };
    ///
    /// let consumer = DurableConsumer::new(
    ///     CdcProfile::Consumer,
    ///     ConsumerLease {
    ///         pipeline_id: "orders".into(),
    ///         shard: "0".into(),
    ///         owner: "worker-a".into(),
    ///         epoch: 1,
    ///         checkpoint: None,
    ///     },
    ///     CheckpointRetentionPolicy::Fail,
    /// );
    /// assert!(consumer.is_ok());
    /// ```
    pub fn new(
        profile: CdcProfile,
        lease: ConsumerLease,
        retention_policy: CheckpointRetentionPolicy,
    ) -> Result<Self, CoreError> {
        if matches!(profile, CdcProfile::Consumer) && lease.epoch <= 0 {
            return Err(CoreError::Message {
                message: "durable consumer requires a positive lease epoch".into(),
            });
        }
        Ok(Self {
            profile,
            lease,
            lifecycle: ConsumerLifecycle::Active,
            retention_policy,
        })
    }

    pub fn suspend(&mut self) -> Result<(), CoreError> {
        if self.lifecycle == ConsumerLifecycle::Cancelled {
            return Err(DATA_PLANE_ERRORS.classified(
                "CONSUMER_CANCELLED",
                "cancelled consumer cannot suspend",
                false,
                true,
            ));
        }
        self.lifecycle = ConsumerLifecycle::Suspended;
        Ok(())
    }

    pub fn resume(&mut self) -> Result<(), CoreError> {
        if self.lifecycle == ConsumerLifecycle::Cancelled {
            return Err(DATA_PLANE_ERRORS.classified(
                "CONSUMER_CANCELLED",
                "cancelled consumer cannot resume",
                false,
                true,
            ));
        }
        self.lifecycle = ConsumerLifecycle::Active;
        Ok(())
    }

    pub fn cancel(&mut self) {
        self.lifecycle = ConsumerLifecycle::Cancelled;
    }

    pub fn can_commit(&self, epoch: i64) -> Result<(), CoreError> {
        if self.lifecycle == ConsumerLifecycle::Cancelled {
            return Err(DATA_PLANE_ERRORS.classified(
                "CONSUMER_CANCELLED",
                "cancelled consumer cannot commit",
                false,
                true,
            ));
        }
        if epoch != self.lease.epoch {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "consumer epoch is no longer current",
                false,
                true,
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CdcPendingBatch {
    pub batch: ChangeBatch,
    pub load_committed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CdcShardSnapshot {
    pub lease: ConsumerLease,
    pub lifecycle: ConsumerLifecycle,
    pub retention_policy: CheckpointRetentionPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_batch: Option<CdcPendingBatch>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CdcConsumerSnapshot {
    pub subscription_id: String,
    pub pipeline_id: String,
    pub profile: CdcProfile,
    pub shards: BTreeMap<String, CdcShardSnapshot>,
    pub journal: Vec<CdcJournalEntry>,
}

impl CdcConsumerSnapshot {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.subscription_id.trim().is_empty() || self.pipeline_id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "CDC consumer snapshot requires subscription and pipeline".into(),
            });
        }
        for (shard, state) in &self.shards {
            if shard != &state.lease.shard
                || state.lease.pipeline_id != self.pipeline_id
                || state.lease.epoch <= 0
            {
                return Err(CoreError::Message {
                    message: "CDC consumer snapshot contains an invalid shard lease".into(),
                });
            }
            if let Some(pending) = &state.pending_batch {
                pending.batch.validate_for(self.profile.clone())?;
            }
        }
        CdcJournal::restore(self.journal.clone())?;
        Ok(())
    }
}
