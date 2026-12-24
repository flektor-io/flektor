use std::collections::BTreeMap;

use crate::host_support::data_plane::{
    CdcJournal, CdcJournalAction, CdcJournalEntry, ChangeBatch, ChangePosition,
    CheckpointRetentionPolicy, ConsumerLease, ConsumerLeaseStore,
};
use crate::host_support::ports::DATA_PLANE_ERRORS;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{StateKey, StateMutation, StateOperation, StateScope};
use flektor_contracts::ports::StateStorePort;
use flektor_runtime::adapters::service::cdc::{
    CdcControlAction, CdcControlRequest, CdcControlResponse,
};
use sha2::{Digest, Sha256};

pub use crate::host_support::data_plane::cdc::consumer_model::*;

#[derive(Clone)]
pub struct CdcConsumerService {
    snapshot: CdcConsumerSnapshot,
    journal: CdcJournal,
    leases: ConsumerLeaseStore,
}

impl CdcConsumerService {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn new(
        subscription_id: impl Into<String>,
        profile: CdcProfile,
        pipeline_id: impl Into<String>,
        owner: impl Into<String>,
        shards: &[&str],
        retention_policy: CheckpointRetentionPolicy,
        leases: ConsumerLeaseStore,
    ) -> Result<Self, CoreError> {
        let subscription_id = subscription_id.into();
        let pipeline_id = pipeline_id.into();
        let owner = owner.into();
        if subscription_id.trim().is_empty() || pipeline_id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "CDC consumer requires subscription and pipeline".into(),
            });
        }
        let acquired = leases.acquire_many(&pipeline_id, shards, &owner)?;
        let mut states = BTreeMap::new();
        for lease in acquired {
            states.insert(
                lease.shard.clone(),
                CdcShardSnapshot {
                    lease,
                    lifecycle: ConsumerLifecycle::Active,
                    retention_policy: retention_policy.clone(),
                    pending_batch: None,
                },
            );
        }
        Ok(Self {
            snapshot: CdcConsumerSnapshot {
                subscription_id,
                pipeline_id,
                profile,
                shards: states,
                journal: Vec::new(),
            },
            journal: CdcJournal::new(),
            leases,
        })
    }

    pub fn restore(
        snapshot: CdcConsumerSnapshot,
        leases: ConsumerLeaseStore,
    ) -> Result<Self, CoreError> {
        snapshot.validate()?;
        let restored_leases = snapshot
            .shards
            .values()
            .map(|state| state.lease.clone())
            .collect::<Vec<_>>();
        leases.restore_leases(&restored_leases)?;
        let journal = CdcJournal::restore(snapshot.journal.clone())?;
        Ok(Self {
            snapshot,
            journal,
            leases,
        })
    }

    pub fn snapshot(&self) -> Result<CdcConsumerSnapshot, CoreError> {
        let mut snapshot = self.snapshot.clone();
        snapshot.journal = self.journal.entries()?;
        Ok(snapshot)
    }

    pub fn lease(&self, shard: &str) -> Option<&ConsumerLease> {
        self.snapshot.shards.get(shard).map(|state| &state.lease)
    }

    pub fn lifecycle(&self, shard: &str) -> Option<ConsumerLifecycle> {
        self.snapshot.shards.get(shard).map(|state| state.lifecycle)
    }

    pub fn rebalance(
        &mut self,
        owner: &str,
        shards: &[&str],
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        let leases = self
            .leases
            .rebalance(&self.snapshot.pipeline_id, shards, owner)?;
        for lease in &leases {
            let state =
                self.snapshot
                    .shards
                    .entry(lease.shard.clone())
                    .or_insert(CdcShardSnapshot {
                        lease: lease.clone(),
                        lifecycle: ConsumerLifecycle::Active,
                        retention_policy: CheckpointRetentionPolicy::Fail,
                        pending_batch: None,
                    });
            state.lease = lease.clone();
            state.lifecycle = ConsumerLifecycle::Active;
            state.pending_batch = None;
        }
        Ok(leases)
    }

    pub fn publish_batch(&mut self, batch: ChangeBatch) -> Result<(), CoreError> {
        batch.validate_for(self.snapshot.profile.clone())?;
        let shard = batch.shard.clone();
        let epoch = batch.epoch;
        let batch_key = batch.batch_key.clone();
        let state = self.snapshot.shards.get(&shard).ok_or_else(|| {
            DATA_PLANE_ERRORS.classified("SHARD_UNASSIGNED", "shard is not assigned", false, true)
        })?;
        if state.lease.epoch != batch.epoch {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "batch belongs to a stale consumer epoch",
                false,
                true,
            ));
        }
        if state.lifecycle == ConsumerLifecycle::Cancelled {
            return Err(DATA_PLANE_ERRORS.classified(
                "CONSUMER_CANCELLED",
                "cancelled consumer cannot publish a batch",
                false,
                true,
            ));
        }
        if state
            .pending_batch
            .as_ref()
            .is_some_and(|pending| pending.batch.batch_key != batch_key)
        {
            return Err(CoreError::Message {
                message: "a shard already has a pending CDC batch".into(),
            });
        }
        let event = self.journal_event(
            &shard,
            epoch,
            CdcJournalAction::BatchPublished,
            None,
            Some(batch_key),
        );
        self.journal.append(event)?;
        let state = self.snapshot.shards.get_mut(&shard).ok_or_else(|| {
            DATA_PLANE_ERRORS.classified("SHARD_UNASSIGNED", "shard is not assigned", false, true)
        })?;
        state.pending_batch = Some(CdcPendingBatch {
            batch,
            load_committed: false,
        });
        Ok(())
    }

    pub fn mark_load_committed(
        &mut self,
        shard: &str,
        epoch: i64,
        batch_key: &str,
    ) -> Result<(), CoreError> {
        {
            let state = self.snapshot.shards.get_mut(shard).ok_or_else(|| {
                DATA_PLANE_ERRORS.classified(
                    "SHARD_UNASSIGNED",
                    "shard is not assigned",
                    false,
                    true,
                )
            })?;
            Self::ensure_epoch(state, epoch)?;
            let pending = state.pending_batch.as_mut().ok_or_else(|| {
                DATA_PLANE_ERRORS.classified(
                    "STAGING_NOT_FOUND",
                    "CDC batch staging is missing",
                    true,
                    false,
                )
            })?;
            if pending.batch.batch_key != batch_key {
                return Err(DATA_PLANE_ERRORS.classified(
                    "BATCH_KEY_CONTENT_MISMATCH",
                    "loaded batch key does not match pending batch",
                    false,
                    true,
                ));
            }
            pending.load_committed = true;
        }
        let event = self.journal_event(
            shard,
            epoch,
            CdcJournalAction::LoadCommitted,
            None,
            Some(batch_key.into()),
        );
        self.journal.append(event)?;
        Ok(())
    }

    pub fn handle_control(
        &mut self,
        request: &CdcControlRequest,
    ) -> Result<CdcControlResponse, CoreError> {
        request.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        if request.subscription_id != self.snapshot.subscription_id
            || request.pipeline_id != self.snapshot.pipeline_id
        {
            return Err(DATA_PLANE_ERRORS.classified(
                "SHARD_UNASSIGNED",
                "CDC control request targets another subscription",
                false,
                true,
            ));
        }
        let checkpoint = request
            .checkpoint
            .as_ref()
            .map(ChangePosition::from_cdc)
            .transpose()?;
        let (state_checkpoint, checkpoint_event, checkpoint_lease) = {
            let state = self
                .snapshot
                .shards
                .get_mut(&request.shard)
                .ok_or_else(|| {
                    DATA_PLANE_ERRORS.classified(
                        "SHARD_UNASSIGNED",
                        "shard is not assigned",
                        false,
                        true,
                    )
                })?;
            Self::ensure_epoch(state, request.epoch)?;
            let checkpoint_event =
                apply_control_action(state, &request.action, checkpoint.as_ref())?;
            (
                state.lease.checkpoint.clone(),
                checkpoint_event,
                matches!(request.action, CdcControlAction::Checkpoint).then(|| state.lease.clone()),
            )
        };
        if let (Some(lease), Some(position)) = (checkpoint_lease, checkpoint_event.clone()) {
            self.leases.checkpoint(&lease, position)?;
        }
        let action = journal_action_for(&request.action);
        let journal_checkpoint = checkpoint_event;
        let journal_event = self.journal_event(
            &request.shard,
            request.epoch,
            action,
            journal_checkpoint.or_else(|| {
                (!matches!(request.action, CdcControlAction::Checkpoint))
                    .then_some(state_checkpoint.clone())
                    .flatten()
            }),
            None,
        );
        self.journal.append(journal_event)?;
        Ok(CdcControlResponse::accepted(
            request.epoch,
            state_checkpoint.as_ref().map(ChangePosition::to_cdc),
        ))
    }

    pub async fn handle_control_durable(
        &mut self,
        context: &NodeContext,
        state: &dyn StateStorePort,
        state_scope: StateScope,
        state_key: StateKey,
        expected_state_revision: i64,
        request: &CdcControlRequest,
    ) -> Result<CdcControlResponse, CoreError> {
        // Stage against isolated journal and lease stores. `handle_control` mutates those
        // structures, so running it against `self` before the durable CAS would publish a
        // transition locally even when persistence rejects the expected revision.
        let mut candidate = Self {
            snapshot: self.snapshot()?,
            journal: CdcJournal::restore(self.journal.entries()?)?,
            leases: ConsumerLeaseStore::new(),
        };
        let candidate_leases = candidate
            .snapshot
            .shards
            .values()
            .map(|shard| shard.lease.clone())
            .collect::<Vec<_>>();
        candidate.leases.restore_leases(&candidate_leases)?;

        let response = candidate.handle_control(request)?;
        let next_snapshot = candidate.snapshot()?;
        state
            .apply(
                context,
                StateMutation {
                    scope: state_scope,
                    operations: vec![StateOperation::Set {
                        key: state_key,
                        value: serde_json::to_value(&next_snapshot).map_err(|_error| {
                            CoreError::Store {
                                reason: format!(
                                    "encode CDC snapshot: {error}",
                                    error = "<redacted>"
                                ),
                            }
                        })?,
                        expected_revision: Some(expected_state_revision),
                    }],
                    fencing_token: None,
                },
            )
            .await?;

        // Publish only after the durable CAS succeeds. A newer lease epoch still fences this
        // transition through `restore_leases` before local state is committed.
        let committed_leases = next_snapshot
            .shards
            .values()
            .map(|shard| shard.lease.clone())
            .collect::<Vec<_>>();
        self.leases.restore_leases(&committed_leases)?;
        self.snapshot = candidate.snapshot;
        self.journal = candidate.journal;
        Ok(response)
    }

    fn ensure_epoch(state: &CdcShardSnapshot, epoch: i64) -> Result<(), CoreError> {
        if state.lease.epoch != epoch {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "consumer epoch is no longer current",
                false,
                true,
            ));
        }
        Ok(())
    }

    fn journal_event(
        &self,
        shard: &str,
        epoch: i64,
        action: CdcJournalAction,
        checkpoint: Option<ChangePosition>,
        batch_key: Option<String>,
    ) -> CdcJournalEntry {
        let material = format!(
            "{}:{}:{}:{}:{:?}:{:?}:{:?}",
            self.snapshot.subscription_id,
            self.snapshot.pipeline_id,
            shard,
            epoch,
            action,
            checkpoint,
            batch_key
        );
        let event_id = format!("cdc_{}", hex::encode(Sha256::digest(material.as_bytes())));
        CdcJournalEntry {
            event_id,
            sequence: 0,
            subscription_id: self.snapshot.subscription_id.clone(),
            pipeline_id: self.snapshot.pipeline_id.clone(),
            shard: shard.into(),
            epoch,
            action,
            checkpoint,
            batch_key,
        }
    }
}

fn apply_control_action(
    state: &mut CdcShardSnapshot,
    action: &CdcControlAction,
    checkpoint: Option<&ChangePosition>,
) -> Result<Option<ChangePosition>, CoreError> {
    match action {
        CdcControlAction::Suspend => {
            if state.lifecycle != ConsumerLifecycle::Cancelled {
                state.lifecycle = ConsumerLifecycle::Suspended;
            }
            Ok(None)
        }
        CdcControlAction::Wake | CdcControlAction::Reconnect => {
            if state.lifecycle == ConsumerLifecycle::Cancelled {
                return Err(DATA_PLANE_ERRORS.classified(
                    "CONSUMER_CANCELLED",
                    "cancelled consumer cannot wake or reconnect",
                    false,
                    true,
                ));
            }
            state.lifecycle = ConsumerLifecycle::Active;
            Ok(None)
        }
        CdcControlAction::Cancel => {
            state.lifecycle = ConsumerLifecycle::Cancelled;
            state.pending_batch = None;
            Ok(None)
        }
        CdcControlAction::Checkpoint => {
            if state.lifecycle != ConsumerLifecycle::Active {
                return Err(DATA_PLANE_ERRORS.classified(
                    "CONSUMER_CANCELLED",
                    "suspended consumer cannot checkpoint",
                    false,
                    true,
                ));
            }
            let checkpoint = checkpoint.cloned().ok_or_else(|| CoreError::Message {
                message: "checkpoint action requires a position".into(),
            })?;
            if let Some(pending) = &state.pending_batch
                && (!pending.load_committed || pending.batch.end_inclusive != checkpoint)
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "STAGING_NOT_FOUND",
                    "checkpoint requires the loaded pending batch",
                    true,
                    false,
                ));
            }
            state.lease.checkpoint = Some(checkpoint.clone());
            state.pending_batch = None;
            Ok(Some(checkpoint))
        }
    }
}

fn journal_action_for(action: &CdcControlAction) -> CdcJournalAction {
    match action {
        CdcControlAction::Suspend => CdcJournalAction::Suspend,
        CdcControlAction::Wake => CdcJournalAction::Wake,
        CdcControlAction::Reconnect => CdcJournalAction::Reconnect,
        CdcControlAction::Cancel => CdcJournalAction::Cancel,
        CdcControlAction::Checkpoint => CdcJournalAction::Checkpoint,
    }
}

#[cfg(test)]
mod tests {
    use super::super::coordinator::TestMemoryState;
    use super::apply_control_action;
    use crate::host_support::data_plane::cdc::consumer::{
        CdcConsumerService, CdcPendingBatch, CdcProfile, ConsumerLifecycle, DurableConsumer,
    };
    use crate::host_support::data_plane::etl::SourceSnapshot;
    use crate::host_support::data_plane::{
        ChangeBatch, ChangePosition, CheckpointRetentionPolicy, ConsumerLease, ConsumerLeaseStore,
        DeduplicationScope,
    };
    use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::state::{StateKey, StateScope};
    use flektor_contracts::ports::{ArtifactPartitions, ArtifactRef, ArtifactScope};
    use flektor_runtime::adapters::service::cdc::{
        CdcControlAction, CdcControlRequest, CdcPosition,
    };
    use std::sync::Arc;

    fn lease(epoch: i64) -> ConsumerLease {
        ConsumerLease {
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            owner: "worker".into(),
            epoch,
            checkpoint: None,
        }
    }

    fn position(offset: &str) -> ChangePosition {
        ChangePosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: offset.as_bytes().to_vec(),
            source_version: "v1".into(),
        }
    }

    fn artifact() -> ArtifactRef {
        let digest = format!("sha256:{}", "a".repeat(64));
        ArtifactRef {
            schema_version: 1,
            artifact_id: "art_batch".into(),
            scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
            digest: digest.clone(),
            byte_size: 1,
            content_type: "application/vnd.apache.parquet".into(),
            format: "parquet".into(),
            schema_fingerprint: digest.clone(),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: digest,
            },
            producer: Default::default(),
            retention: Default::default(),
        }
    }

    fn batch() -> ChangeBatch {
        ChangeBatch {
            source_id: "pipeline".into(),
            shard: "0".into(),
            epoch: 1,
            start_exclusive: position("0"),
            end_inclusive: position("1"),
            source_snapshot: SourceSnapshot::NotAvailable {
                reason: "source does not expose snapshots".into(),
            },
            artifact: artifact(),
            batch_key: "batch".into(),
            change_count: 1,
            deduplication_scope: DeduplicationScope::Pipeline,
        }
    }

    #[test]
    fn durable_consumer_lifecycle_rejects_cancelled_and_stale_commits() {
        // Arrange
        let mut consumer = DurableConsumer::new(
            CdcProfile::Consumer,
            lease(1),
            CheckpointRetentionPolicy::Fail,
        )
        .expect("consumer");
        let invalid = DurableConsumer::new(
            CdcProfile::Consumer,
            lease(0),
            CheckpointRetentionPolicy::Fail,
        );

        // Act
        let suspended = consumer.suspend();
        let resumed = consumer.resume();
        let current = consumer.can_commit(1);
        let stale = consumer.can_commit(2);
        consumer.cancel();
        let cancelled_suspend = consumer.suspend();
        let cancelled_resume = consumer.resume();
        let cancelled_commit = consumer.can_commit(1);

        // Assert
        assert!(invalid.is_err());
        assert!(suspended.is_ok());
        assert!(resumed.is_ok());
        assert!(current.is_ok());
        assert!(matches!(stale, Err(CoreError::Structured(error)) if error.code == "EPOCH_FENCED"));
        assert_eq!(consumer.lifecycle, ConsumerLifecycle::Cancelled);
        assert!(cancelled_suspend.is_err());
        assert!(cancelled_resume.is_err());
        assert!(cancelled_commit.is_err());
    }

    #[test]
    fn service_publishes_loads_checkpoints_and_rebalances_shards() {
        // Arrange
        let leases = ConsumerLeaseStore::new();
        let mut service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Consumer,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            leases,
        )
        .expect("service");
        let published = batch();
        let epoch = service.lease("0").expect("lease").epoch;

        // Act
        service.publish_batch(published.clone()).expect("publish");
        let duplicate = service.publish_batch({
            let mut other = published;
            other.batch_key = "other".into();
            other
        });
        let wrong_key = service.mark_load_committed("0", epoch, "other");
        service
            .mark_load_committed("0", epoch, "batch")
            .expect("load");
        let checkpoint = service
            .handle_control(&CdcControlRequest {
                subscription_id: "subscription".into(),
                pipeline_id: "pipeline".into(),
                shard: "0".into(),
                epoch,
                action: CdcControlAction::Checkpoint,
                checkpoint: Some(CdcPosition {
                    source_id: "pipeline".into(),
                    shard: "0".into(),
                    offset: b"1".to_vec(),
                    source_version: "v1".into(),
                }),
            })
            .expect("checkpoint");
        let rebalanced = service.rebalance("worker-2", &["1"]).expect("rebalance");
        let snapshot = service.snapshot().expect("snapshot");

        // Assert
        assert!(
            matches!(duplicate, Err(CoreError::Message { message }) if message.contains("pending"))
        );
        assert!(
            matches!(wrong_key, Err(CoreError::Structured(error)) if error.code == "BATCH_KEY_CONTENT_MISMATCH")
        );
        assert!(checkpoint.accepted);
        assert_eq!(rebalanced[0].shard, "1");
        assert_eq!(snapshot.shards.len(), 2);
        assert!(snapshot.validate().is_ok());
    }

    #[test]
    fn snapshots_reject_empty_identity_and_invalid_shard_keys() {
        // Arrange
        let leases = ConsumerLeaseStore::new();
        let service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            leases,
        )
        .expect("service");
        let mut empty = service.snapshot().expect("snapshot");
        empty.subscription_id.clear();
        let mut wrong_shard = service.snapshot().expect("snapshot");
        let state = wrong_shard.shards.remove("0").expect("shard");
        wrong_shard.shards.insert("wrong".into(), state);

        // Act
        let empty_result = empty.validate();
        let wrong_shard_result = wrong_shard.validate();

        // Assert
        assert!(empty_result.is_err());
        assert!(wrong_shard_result.is_err());
    }

    #[test]
    fn service_controls_and_pending_batch_operations_fence_invalid_requests() {
        // Arrange
        let leases = ConsumerLeaseStore::new();
        let mut service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            leases,
        )
        .expect("service");
        let epoch = service.lease("0").expect("lease").epoch;
        let control = |subscription_id: &str,
                       shard: &str,
                       action: CdcControlAction,
                       request_epoch: i64,
                       checkpoint: Option<CdcPosition>| CdcControlRequest {
            subscription_id: subscription_id.to_owned(),
            pipeline_id: "pipeline".to_owned(),
            shard: shard.to_owned(),
            epoch: request_epoch,
            action,
            checkpoint,
        };

        // Act
        let missing_load = service.mark_load_committed("missing", epoch, "batch");
        let stale_load = service.mark_load_committed("0", epoch + 1, "batch");
        let empty_load = service.mark_load_committed("0", epoch, "batch");
        let wrong_subscription =
            service.handle_control(&control("other", "0", CdcControlAction::Wake, epoch, None));
        let missing_shard = service.handle_control(&control(
            "subscription",
            "missing",
            CdcControlAction::Wake,
            epoch,
            None,
        ));
        let suspended = service.handle_control(&control(
            "subscription",
            "0",
            CdcControlAction::Suspend,
            epoch,
            None,
        ));
        let suspended_checkpoint = service.handle_control(&control(
            "subscription",
            "0",
            CdcControlAction::Checkpoint,
            epoch,
            Some(position("1").to_cdc()),
        ));
        let resumed = service.handle_control(&control(
            "subscription",
            "0",
            CdcControlAction::Wake,
            epoch,
            None,
        ));
        let cancelled = service.handle_control(&control(
            "subscription",
            "0",
            CdcControlAction::Cancel,
            epoch,
            None,
        ));
        let cancelled_wake = service.handle_control(&control(
            "subscription",
            "0",
            CdcControlAction::Wake,
            epoch,
            None,
        ));

        // Assert
        assert!(missing_load.is_err());
        assert!(stale_load.is_err());
        assert!(empty_load.is_err());
        assert!(wrong_subscription.is_err());
        assert!(missing_shard.is_err());
        assert!(suspended.is_ok());
        assert!(suspended_checkpoint.is_err());
        assert!(resumed.is_ok());
        assert!(cancelled.is_ok());
        assert!(cancelled_wake.is_err());
    }

    #[tokio::test]
    async fn validates_batch_edges_and_persists_durable_control_state() {
        // Arrange
        let invalid_service = CdcConsumerService::new(
            "",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            ConsumerLeaseStore::new(),
        );
        let leases = ConsumerLeaseStore::new();
        let service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            leases,
        )
        .expect("service");
        let mut invalid_pending = service.snapshot().expect("snapshot");
        invalid_pending
            .shards
            .get_mut("0")
            .expect("shard")
            .pending_batch = Some(CdcPendingBatch {
            batch: {
                let mut batch = batch();
                batch.change_count = 0;
                batch
            },
            load_committed: false,
        });
        let mut missing_batch = batch();
        missing_batch.shard = "missing".into();
        missing_batch.start_exclusive.shard = "missing".into();
        missing_batch.end_inclusive.shard = "missing".into();
        let mut stale_batch = batch();
        stale_batch.epoch = 2;
        let mut reconnect_service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            ConsumerLeaseStore::new(),
        )
        .expect("service");
        let epoch = reconnect_service.lease("0").expect("lease").epoch;
        let reconnect = CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            epoch,
            action: CdcControlAction::Reconnect,
            checkpoint: None,
        };
        let mut pending_service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Consumer,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            ConsumerLeaseStore::new(),
        )
        .expect("service");
        let pending_epoch = pending_service.lease("0").expect("lease").epoch;
        pending_service.publish_batch(batch()).expect("publish");
        let checkpoint = CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            epoch: pending_epoch,
            action: CdcControlAction::Checkpoint,
            checkpoint: Some(position("1").to_cdc()),
        };
        let mut cancelled_service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            ConsumerLeaseStore::new(),
        )
        .expect("service");
        cancelled_service
            .handle_control(&CdcControlRequest {
                subscription_id: "subscription".into(),
                pipeline_id: "pipeline".into(),
                shard: "0".into(),
                epoch: cancelled_service.lease("0").expect("lease").epoch,
                action: CdcControlAction::Cancel,
                checkpoint: None,
            })
            .expect("cancel");
        let mut checkpoint_state = service.snapshot().expect("snapshot").shards["0"].clone();

        // Act
        let invalid_result = invalid_service;
        let pending_result = invalid_pending.validate();
        let missing_result = {
            let mut service = service.clone();
            service.publish_batch(missing_batch)
        };
        let stale_result = {
            let mut service = service.clone();
            service.publish_batch(stale_batch)
        };
        let reconnect_result = reconnect_service.handle_control(&reconnect);
        let pending_checkpoint = pending_service.handle_control(&checkpoint);
        let cancelled_publish = cancelled_service.publish_batch(batch());
        let checkpoint_without_position =
            apply_control_action(&mut checkpoint_state, &CdcControlAction::Checkpoint, None);
        let durable_state = Arc::new(TestMemoryState::default());
        let durable_scope =
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution"));
        let durable_key = StateKey::user("consumer").expect("key");
        let durable_service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            ConsumerLeaseStore::new(),
        )
        .expect("service");
        let durable_epoch = durable_service.lease("0").expect("lease").epoch;
        let durable_request = CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            epoch: durable_epoch,
            action: CdcControlAction::Wake,
            checkpoint: None,
        };
        let durable_result = {
            let mut service = durable_service;
            service
                .handle_control_durable(
                    &NodeContext::new(),
                    durable_state.as_ref(),
                    durable_scope,
                    durable_key,
                    0,
                    &durable_request,
                )
                .await
        };

        // Assert
        assert!(invalid_result.is_err());
        assert!(pending_result.is_err());
        assert!(missing_result.is_err());
        assert!(stale_result.is_err());
        assert!(reconnect_result.is_ok());
        assert!(pending_checkpoint.is_err());
        assert!(cancelled_publish.is_err());
        assert!(checkpoint_without_position.is_err());
        assert!(durable_result.is_ok());
    }

    #[tokio::test]
    async fn failed_durable_control_cas_does_not_publish_local_state_or_journal() {
        let leases = ConsumerLeaseStore::new();
        let mut service = CdcConsumerService::new(
            "subscription",
            CdcProfile::Microbatch,
            "pipeline",
            "worker",
            &["0"],
            CheckpointRetentionPolicy::Fail,
            leases.clone(),
        )
        .expect("service");
        let epoch = service.lease("0").expect("lease").epoch;
        let before = service.snapshot().expect("snapshot");
        let state = TestMemoryState::default();
        let request = CdcControlRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "pipeline".into(),
            shard: "0".into(),
            epoch,
            action: CdcControlAction::Suspend,
            checkpoint: None,
        };

        let result = service
            .handle_control_durable(
                &NodeContext::new(),
                &state,
                StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution")),
                StateKey::user("consumer").expect("key"),
                1,
                &request,
            )
            .await;

        assert!(matches!(result, Err(CoreError::ExecutionConflict)));
        assert_eq!(service.snapshot().expect("after snapshot"), before);
        assert_eq!(service.lifecycle("0"), Some(ConsumerLifecycle::Active));
        assert_eq!(leases.current("pipeline", "0").expect("lease").epoch, epoch);
    }
}
