use crate::host_support::data_plane::ChangePosition;
use crate::host_support::ports::DATA_PLANE_ERRORS;
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerLease {
    pub pipeline_id: String,
    pub shard: String,
    pub owner: String,
    pub epoch: i64,
    pub checkpoint: Option<ChangePosition>,
}

#[derive(Clone, Default)]
pub struct ConsumerLeaseStore {
    leases: Arc<Mutex<BTreeMap<(String, String), ConsumerLease>>>,
}

impl ConsumerLeaseStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn acquire(
        &self,
        pipeline_id: impl Into<String>,
        shard: impl Into<String>,
        owner: impl Into<String>,
    ) -> Result<ConsumerLease, CoreError> {
        let key = (pipeline_id.into(), shard.into());
        if key.0.trim().is_empty() || key.1.trim().is_empty() {
            return Err(CoreError::Message {
                message: "consumer pipeline_id and shard are required".into(),
            });
        }
        let mut leases = self.leases.lock().map_err(|_| CoreError::Store {
            reason: "consumer lease lock poisoned".into(),
        })?;
        let epoch = next_epoch(leases.get(&key))?;
        let lease = ConsumerLease {
            pipeline_id: key.0.clone(),
            shard: key.1.clone(),
            owner: owner.into(),
            epoch,
            checkpoint: leases.get(&key).and_then(|lease| lease.checkpoint.clone()),
        };
        leases.insert(key, lease.clone());
        Ok(lease)
    }

    pub fn restore_leases(&self, restored: &[ConsumerLease]) -> Result<(), CoreError> {
        let mut leases = self.leases.lock().map_err(|_| CoreError::Store {
            reason: "consumer lease lock poisoned".into(),
        })?;
        for lease in restored {
            if lease.pipeline_id.trim().is_empty()
                || lease.shard.trim().is_empty()
                || lease.owner.trim().is_empty()
                || lease.epoch <= 0
            {
                return Err(CoreError::Message {
                    message: "cannot restore an invalid consumer lease".into(),
                });
            }
            if let Some(current) = leases.get(&(lease.pipeline_id.clone(), lease.shard.clone()))
                && current.epoch > lease.epoch
            {
                return Err(DATA_PLANE_ERRORS.classified(
                    "EPOCH_FENCED",
                    "consumer snapshot belongs to an older epoch",
                    false,
                    true,
                ));
            }
            leases.insert(
                (lease.pipeline_id.clone(), lease.shard.clone()),
                lease.clone(),
            );
        }
        Ok(())
    }

    pub fn checkpoint(
        &self,
        lease: &ConsumerLease,
        checkpoint: ChangePosition,
    ) -> Result<(), CoreError> {
        checkpoint.validate()?;
        let mut leases = self.leases.lock().map_err(|_| CoreError::Store {
            reason: "consumer lease lock poisoned".into(),
        })?;
        let current = leases
            .get_mut(&(lease.pipeline_id.clone(), lease.shard.clone()))
            .ok_or_else(|| {
                DATA_PLANE_ERRORS.classified(
                    "SHARD_UNASSIGNED",
                    "consumer lease is missing",
                    false,
                    true,
                )
            })?;
        if current.epoch != lease.epoch || current.owner != lease.owner {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "consumer lease belongs to a newer epoch",
                false,
                true,
            ));
        }
        if checkpoint.source_id != lease.pipeline_id || checkpoint.shard != lease.shard {
            return Err(DATA_PLANE_ERRORS.classified(
                "POSITION_NOT_COMPARABLE",
                "checkpoint does not belong to this consumer lease",
                false,
                true,
            ));
        }
        current.checkpoint = Some(checkpoint);
        Ok(())
    }

    pub fn current(&self, pipeline_id: &str, shard: &str) -> Option<ConsumerLease> {
        self.leases
            .lock()
            .ok()
            .and_then(|leases| leases.get(&(pipeline_id.into(), shard.into())).cloned())
    }

    pub fn release(&self, lease: &ConsumerLease) -> Result<(), CoreError> {
        let mut leases = self.leases.lock().map_err(|_| CoreError::Store {
            reason: "consumer lease lock poisoned".into(),
        })?;
        let key = (lease.pipeline_id.clone(), lease.shard.clone());
        let current = leases.get(&key).ok_or_else(|| {
            DATA_PLANE_ERRORS.classified(
                "SHARD_UNASSIGNED",
                "consumer lease is missing",
                false,
                true,
            )
        })?;
        if current.epoch != lease.epoch || current.owner != lease.owner {
            return Err(DATA_PLANE_ERRORS.classified(
                "EPOCH_FENCED",
                "consumer lease belongs to a newer epoch",
                false,
                true,
            ));
        }
        leases.remove(&key);
        Ok(())
    }

    pub fn acquire_many(
        &self,
        pipeline_id: &str,
        shards: &[&str],
        owner: &str,
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        if pipeline_id.trim().is_empty() || owner.trim().is_empty() || shards.is_empty() {
            return Err(CoreError::Message {
                message: "consumer pipeline, shards and owner are required".into(),
            });
        }
        let mut unique = BTreeSet::new();
        for shard in shards {
            if shard.trim().is_empty() || !unique.insert(*shard) {
                return Err(CoreError::Message {
                    message: "consumer shards must be non-empty and unique".into(),
                });
            }
        }
        let mut leases = self.leases.lock().map_err(|_| CoreError::Store {
            reason: "consumer lease lock poisoned".into(),
        })?;
        // Compute every epoch before changing the map. If any shard exhausted its fencing
        // counter, acquisition must fail atomically instead of partially rebalancing the batch.
        let result = shards
            .iter()
            .map(|shard| -> Result<_, CoreError> {
                let key = (pipeline_id.to_owned(), (*shard).to_owned());
                let epoch = next_epoch(leases.get(&key))?;
                let lease = ConsumerLease {
                    pipeline_id: pipeline_id.into(),
                    shard: (*shard).into(),
                    owner: owner.into(),
                    epoch,
                    checkpoint: leases.get(&key).and_then(|lease| lease.checkpoint.clone()),
                };
                Ok((key, lease))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut acquired = Vec::with_capacity(result.len());
        for (key, lease) in result {
            leases.insert(key, lease.clone());
            acquired.push(lease);
        }
        Ok(acquired)
    }

    pub fn rebalance(
        &self,
        pipeline_id: &str,
        shards: &[&str],
        owner: &str,
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        self.acquire_many(pipeline_id, shards, owner)
    }

    pub fn fencing_token(lease: &ConsumerLease) -> i64 {
        lease.epoch
    }
}

fn next_epoch(current: Option<&ConsumerLease>) -> Result<i64, CoreError> {
    current
        .map_or(Some(1), |lease| lease.epoch.checked_add(1))
        .ok_or_else(|| {
            DATA_PLANE_ERRORS.classified(
                "LEASE_EPOCH_EXHAUSTED",
                "consumer lease fencing epoch is exhausted",
                false,
                true,
            )
        })
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::ChangePosition;
    use crate::host_support::data_plane::cdc::lease::{ConsumerLease, ConsumerLeaseStore};

    fn position(pipeline_id: &str, shard: &str) -> ChangePosition {
        ChangePosition {
            source_id: pipeline_id.into(),
            shard: shard.into(),
            offset: vec![1],
            source_version: "v1".into(),
        }
    }

    #[test]
    fn leases_preserve_checkpoints_and_fence_old_owners() {
        // Arrange
        let store = ConsumerLeaseStore::new();
        let first = store.acquire("orders", "0", "worker-a").expect("lease");
        store
            .checkpoint(&first, position("orders", "0"))
            .expect("checkpoint");

        // Act
        let second = store.acquire("orders", "0", "worker-b").expect("rebalance");
        let stale_checkpoint = store.checkpoint(&first, position("orders", "0"));
        let wrong_position = store.checkpoint(&second, position("other", "0"));
        let released = store.release(&second);
        let missing = store.release(&second);

        // Assert
        assert_eq!(second.epoch, 2);
        assert!(second.checkpoint.is_some());
        assert_eq!(
            stale_checkpoint.expect_err("old epoch").to_string(),
            "<redacted>"
        );
        assert_eq!(
            wrong_position.expect_err("position mismatch").to_string(),
            "<redacted>"
        );
        assert!(released.is_ok());
        assert!(missing.is_err());
        assert!(store.current("orders", "0").is_none());
    }

    #[test]
    fn epoch_exhaustion_fails_without_changing_any_lease() {
        let store = ConsumerLeaseStore::new();
        store
            .restore_leases(&[
                ConsumerLease {
                    pipeline_id: "orders".into(),
                    shard: "normal".into(),
                    owner: "worker-a".into(),
                    epoch: 4,
                    checkpoint: None,
                },
                ConsumerLease {
                    pipeline_id: "orders".into(),
                    shard: "exhausted".into(),
                    owner: "worker-a".into(),
                    epoch: i64::MAX,
                    checkpoint: None,
                },
            ])
            .expect("restore leases");

        let error = store
            .acquire_many("orders", &["normal", "exhausted"], "worker-b")
            .expect_err("epoch cannot wrap");

        assert!(error.to_string().contains("<redacted>"));
        assert_eq!(store.current("orders", "normal").expect("normal").epoch, 4);
        assert_eq!(
            store
                .current("orders", "exhausted")
                .expect("exhausted")
                .epoch,
            i64::MAX
        );
    }

    #[test]
    fn lease_bulk_operations_validate_inputs_and_restore_epochs() {
        // Arrange
        let store = ConsumerLeaseStore::new();
        let invalid = store.acquire_many("", &["0"], "worker");
        let duplicate = store.acquire_many("orders", &["0", "0"], "worker");
        let leases = store
            .acquire_many("orders", &["0", "1"], "worker")
            .expect("leases");

        // Act
        let restored = store.restore_leases(&leases);
        let rebalanced = store.rebalance("orders", &["0"], "worker-2");
        let older = store.restore_leases(&[leases[0].clone()]);

        // Assert
        assert!(invalid.is_err());
        assert!(duplicate.is_err());
        assert!(restored.is_ok());
        assert!(older.is_err());
        assert_eq!(rebalanced.expect("rebalance")[0].epoch, 2);
        assert_eq!(ConsumerLeaseStore::fencing_token(&leases[0]), 1);
    }
}
