use std::collections::{BTreeMap, BTreeSet};

use crate::host_support::data_plane::cdc::{
    ChangePosition, CheckpointRecovery, CheckpointRetentionPolicy, ConsumerLease,
    ConsumerLeaseStore, RetentionGapRecord,
};
use crate::host_support::data_plane::etl::batch::SourceSnapshot;
use crate::host_support::ports::DATA_PLANE_ERRORS;
use flektor_contracts::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeRecord {
    pub position: ChangePosition,
    pub payload_digest: String,
    pub byte_size: u64,
}

impl ChangeRecord {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.position.validate()?;
        if !self.payload_digest.starts_with("sha256:") || self.byte_size == 0 {
            return Err(CoreError::Message {
                message: "change record requires a digest and positive byte_size".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeWindow {
    pub records: Vec<ChangeRecord>,
    pub start_exclusive: Option<ChangePosition>,
    pub end_inclusive: Option<ChangePosition>,
    pub source_version: Option<String>,
}

#[derive(Clone, Debug)]
pub struct DeterministicChangeSource {
    source_id: String,
    shard: String,
    records: Vec<ChangeRecord>,
    retained_from: usize,
}

impl DeterministicChangeSource {
    pub fn new(
        source_id: impl Into<String>,
        shard: impl Into<String>,
        records: Vec<ChangeRecord>,
    ) -> Result<Self, CoreError> {
        let source = Self {
            source_id: source_id.into(),
            shard: shard.into(),
            records,
            retained_from: 0,
        };
        if source.source_id.trim().is_empty() || source.shard.trim().is_empty() {
            return Err(CoreError::Message {
                message: "change source requires source_id and shard".into(),
            });
        }
        for record in &source.records {
            record.validate()?;
            if record.position.source_id != source.source_id
                || record.position.shard != source.shard
            {
                return Err(CoreError::Message {
                    message: "change record does not belong to the source".into(),
                });
            }
        }
        Ok(source)
    }

    pub fn retain_from(&mut self, index: usize) {
        self.retained_from = index.min(self.records.len());
    }

    pub fn available_from(&self) -> Option<ChangePosition> {
        self.records
            .get(self.retained_from)
            .map(|record| record.position.clone())
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn read_after_with_policy(
        &self,
        checkpoint: Option<&ChangePosition>,
        max_changes: usize,
        policy: CheckpointRetentionPolicy,
        recorded_at: impl Into<String>,
        reseed_snapshot: SourceSnapshot,
    ) -> Result<CheckpointRecovery, CoreError> {
        match self.read_after(checkpoint, max_changes) {
            Ok(window) => Ok(CheckpointRecovery::Continue(window)),
            Err(error) if error_code(&error) == Some("CHECKPOINT_BEHIND_RETENTION") => match policy
            {
                CheckpointRetentionPolicy::Fail => Err(error),
                CheckpointRetentionPolicy::ReseedFromSnapshot => Ok(CheckpointRecovery::Reseed {
                    snapshot: reseed_snapshot,
                }),
                CheckpointRetentionPolicy::SkipWithRecord => {
                    let window = self.read_after(None, max_changes)?;
                    let checkpoint = checkpoint.cloned().ok_or_else(|| CoreError::Message {
                        message: "skip_with_record requires an expired checkpoint".into(),
                    })?;
                    let gap = RetentionGapRecord {
                        source_id: self.source_id.clone(),
                        shard: self.shard.clone(),
                        checkpoint,
                        available_from: self.available_from(),
                        estimated_count: self.retained_from as u64,
                        recorded_at: recorded_at.into(),
                    };
                    gap.validate()?;
                    Ok(CheckpointRecovery::Skip {
                        window,
                        gap: Box::new(gap),
                    })
                }
            },
            Err(error) => Err(error),
        }
    }

    pub fn read_after(
        &self,
        checkpoint: Option<&ChangePosition>,
        max_changes: usize,
    ) -> Result<ChangeWindow, CoreError> {
        if max_changes == 0 {
            return Err(CoreError::Message {
                message: "max_changes must be positive".into(),
            });
        }
        let start = match checkpoint {
            None => self.retained_from,
            Some(position) => {
                position.validate()?;
                if position.source_id != self.source_id || position.shard != self.shard {
                    return Err(DATA_PLANE_ERRORS.classified(
                        "POSITION_NOT_COMPARABLE",
                        "checkpoint does not belong to this source shard",
                        false,
                        true,
                    ));
                }
                let index = self
                    .records
                    .iter()
                    .position(|record| record.position == *position)
                    .ok_or_else(|| {
                        DATA_PLANE_ERRORS.classified(
                            "CHECKPOINT_BEHIND_RETENTION",
                            "checkpoint is no longer retained",
                            false,
                            true,
                        )
                    })?;
                if index < self.retained_from {
                    return Err(DATA_PLANE_ERRORS.classified(
                        "CHECKPOINT_BEHIND_RETENTION",
                        "checkpoint is no longer retained",
                        false,
                        true,
                    ));
                }
                index + 1
            }
        };
        let Some(first) = self.records.get(start) else {
            return Ok(ChangeWindow {
                records: Vec::new(),
                start_exclusive: checkpoint.cloned(),
                end_inclusive: None,
                source_version: None,
            });
        };
        let version = first.position.source_version.clone();
        let records = self.records[start..]
            .iter()
            .take(max_changes)
            .take_while(|record| record.position.source_version == version)
            .cloned()
            .collect::<Vec<_>>();
        Ok(ChangeWindow {
            start_exclusive: checkpoint.cloned(),
            end_inclusive: records.last().map(|record| record.position.clone()),
            source_version: Some(version),
            records,
        })
    }
}

fn error_code(error: &CoreError) -> Option<&str> {
    match error {
        CoreError::Structured(error) => Some(error.code.as_str()),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CdcSimulatorCrash {
    AfterArtifact,
    AfterLoad,
    BeforeCheckpoint,
    AfterReconnect,
    AfterRebalance,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CdcSimulationReport {
    pub checkpoints: BTreeMap<String, Option<ChangePosition>>,
    pub delivered_batches: u64,
    pub duplicate_batches: u64,
    pub deduplicated_batches: u64,
    pub crashes: u64,
    pub events: Vec<String>,
}

pub struct DeterministicCdcSimulator {
    sources: BTreeMap<String, DeterministicChangeSource>,
    leases: ConsumerLeaseStore,
    checkpoints: BTreeMap<String, Option<ChangePosition>>,
    seen_batch_keys: BTreeSet<String>,
    loaded_batch_keys: BTreeSet<String>,
    delivered_batches: u64,
    duplicate_batches: u64,
    deduplicated_batches: u64,
    crashes: u64,
    events: Vec<String>,
}

impl DeterministicCdcSimulator {
    pub fn new(sources: BTreeMap<String, DeterministicChangeSource>) -> Result<Self, CoreError> {
        if sources.is_empty() {
            return Err(CoreError::Message {
                message: "CDC simulator requires at least one shard".into(),
            });
        }
        for (shard, source) in &sources {
            if shard != &source.shard {
                return Err(CoreError::Message {
                    message: "CDC simulator shard key does not match its source".into(),
                });
            }
        }
        Ok(Self {
            sources,
            leases: ConsumerLeaseStore::new(),
            checkpoints: BTreeMap::new(),
            seen_batch_keys: BTreeSet::new(),
            loaded_batch_keys: BTreeSet::new(),
            delivered_batches: 0,
            duplicate_batches: 0,
            deduplicated_batches: 0,
            crashes: 0,
            events: Vec::new(),
        })
    }

    pub fn start(
        &mut self,
        pipeline_id: &str,
        owner: &str,
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        let shards = self.sources.keys().map(String::as_str).collect::<Vec<_>>();
        let leases = self.leases.acquire_many(pipeline_id, &shards, owner)?;
        for lease in &leases {
            self.checkpoints
                .entry(lease.shard.clone())
                .or_insert_with(|| lease.checkpoint.clone());
        }
        Ok(leases)
    }

    pub fn rebalance(
        &mut self,
        pipeline_id: &str,
        owner: &str,
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        self.start(pipeline_id, owner)
    }

    pub fn reconnect(
        &mut self,
        pipeline_id: &str,
        owner: &str,
    ) -> Result<Vec<ConsumerLease>, CoreError> {
        self.rebalance(pipeline_id, owner)
    }

    pub fn run_once(
        &mut self,
        pipeline_id: &str,
        owner: &str,
        max_changes: usize,
        crash: Option<CdcSimulatorCrash>,
    ) -> Result<CdcSimulationReport, CoreError> {
        if max_changes == 0 {
            return Err(CoreError::Message {
                message: "max_changes must be positive".into(),
            });
        }
        let leases = self
            .sources
            .keys()
            .filter_map(|shard| self.leases.current(pipeline_id, shard))
            .filter(|lease| lease.owner == owner)
            .collect::<Vec<_>>();
        if leases.len() != self.sources.len() {
            return Err(DATA_PLANE_ERRORS.classified(
                "SHARD_UNASSIGNED",
                "simulator owner does not hold every shard",
                false,
                true,
            ));
        }
        if crash == Some(CdcSimulatorCrash::AfterReconnect) {
            self.reconnect(pipeline_id, owner)?;
            self.crashes = self.crashes.saturating_add(1);
            self.events.push("crash_after_reconnect".into());
            return Ok(self.report());
        }
        if crash == Some(CdcSimulatorCrash::AfterRebalance) {
            self.rebalance(pipeline_id, owner)?;
            self.crashes = self.crashes.saturating_add(1);
            self.events.push("crash_after_rebalance".into());
            return Ok(self.report());
        }
        for lease in leases {
            let source = self
                .sources
                .get(&lease.shard)
                .ok_or_else(|| CoreError::Message {
                    message: "simulator source disappeared".into(),
                })?;
            let checkpoint = self.checkpoints.get(&lease.shard).cloned().flatten();
            let window = source.read_after(checkpoint.as_ref(), max_changes)?;
            if window.records.is_empty() {
                continue;
            }
            let end = window
                .end_inclusive
                .clone()
                .ok_or_else(|| CoreError::Message {
                    message: "CDC window has no end position".into(),
                })?;
            let key_material = serde_json::to_vec(&(
                pipeline_id,
                &lease.shard,
                &checkpoint,
                &end,
                &window.source_version,
            ))
            .map_err(|_error| CoreError::Message {
                message: format!("encode simulator batch key: {error}", error = "<redacted>"),
            })?;
            let batch_key = format!("sim_{}", hex::encode(Sha256::digest(key_material)));
            self.events
                .push(format!("artifact_published:{}:{}", lease.shard, batch_key));
            if self.seen_batch_keys.insert(batch_key.clone()) {
                self.delivered_batches = self.delivered_batches.saturating_add(1);
            } else {
                self.duplicate_batches = self.duplicate_batches.saturating_add(1);
                self.deduplicated_batches = self.deduplicated_batches.saturating_add(1);
            }
            if crash == Some(CdcSimulatorCrash::AfterArtifact) {
                self.crashes = self.crashes.saturating_add(1);
                self.events.push("crash_after_artifact".into());
                break;
            }
            self.loaded_batch_keys.insert(batch_key.clone());
            self.events
                .push(format!("load_committed:{}:{}", lease.shard, batch_key));
            if crash.is_some_and(|point| {
                matches!(
                    point,
                    CdcSimulatorCrash::AfterLoad | CdcSimulatorCrash::BeforeCheckpoint
                )
            }) {
                self.crashes = self.crashes.saturating_add(1);
                self.events.push("crash_before_checkpoint".into());
                break;
            }
            self.leases.checkpoint(&lease, end.clone())?;
            self.checkpoints.insert(lease.shard.clone(), Some(end));
            self.events
                .push(format!("checkpoint_committed:{}", lease.shard));
        }
        Ok(self.report())
    }

    pub fn report(&self) -> CdcSimulationReport {
        CdcSimulationReport {
            checkpoints: self.checkpoints.clone(),
            delivered_batches: self.delivered_batches,
            duplicate_batches: self.duplicate_batches,
            deduplicated_batches: self.deduplicated_batches,
            crashes: self.crashes,
            events: self.events.clone(),
        }
    }

    pub fn leases(&self) -> ConsumerLeaseStore {
        self.leases.clone()
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::cdc::simulation::{
        CdcSimulatorCrash, ChangePosition, ChangeRecord, CheckpointRecovery,
        CheckpointRetentionPolicy, DeterministicCdcSimulator, DeterministicChangeSource,
    };
    use crate::host_support::data_plane::etl::SourceSnapshot;
    use std::collections::BTreeMap;

    fn record(source_id: &str, shard: &str, offset: &str) -> ChangeRecord {
        ChangeRecord {
            position: ChangePosition {
                source_id: source_id.into(),
                shard: shard.into(),
                offset: offset.as_bytes().to_vec(),
                source_version: "v1".into(),
            },
            payload_digest: format!("sha256:{}", "a".repeat(64)),
            byte_size: 1,
        }
    }

    #[test]
    fn sources_and_simulators_reject_invalid_inputs_and_cover_empty_windows() {
        // Arrange
        let empty_source = DeterministicChangeSource::new("", "0", Vec::new());
        let invalid_record = DeterministicChangeSource::new(
            "pipeline",
            "0",
            vec![ChangeRecord {
                position: ChangePosition {
                    source_id: "pipeline".into(),
                    shard: "0".into(),
                    offset: vec![1],
                    source_version: "v1".into(),
                },
                payload_digest: "plain".into(),
                byte_size: 0,
            }],
        );
        let source =
            DeterministicChangeSource::new("pipeline", "0", vec![record("pipeline", "0", "1")])
                .expect("source");
        let mut sources = BTreeMap::new();
        sources.insert("wrong".into(), source.clone());
        let empty_simulator = DeterministicCdcSimulator::new(BTreeMap::new());
        let mismatched_simulator = DeterministicCdcSimulator::new(sources);
        let mut valid_sources = BTreeMap::new();
        valid_sources.insert("0".into(), source);
        let mut simulator = DeterministicCdcSimulator::new(valid_sources).expect("simulator");

        // Act
        let zero_window = simulator.run_once("pipeline", "worker", 0, None);
        let unassigned = simulator.run_once("pipeline", "worker", 1, None);
        let leases = simulator.start("pipeline", "worker").expect("start");
        let empty_window = simulator.run_once("pipeline", "worker", 1, None);
        let after_reconnect = simulator
            .run_once(
                "pipeline",
                "worker",
                1,
                Some(CdcSimulatorCrash::AfterReconnect),
            )
            .expect("reconnect crash");
        let after_rebalance = simulator
            .run_once(
                "pipeline",
                "worker",
                1,
                Some(CdcSimulatorCrash::AfterRebalance),
            )
            .expect("rebalance crash");
        let source_empty =
            DeterministicChangeSource::new("pipeline", "1", vec![record("pipeline", "1", "1")])
                .expect("source");
        let no_checkpoint = source_empty.read_after(None, 1).expect("window");
        let checkpoint = ChangePosition {
            source_id: "pipeline".into(),
            shard: "1".into(),
            offset: b"1".to_vec(),
            source_version: "v1".into(),
        };
        let drained = source_empty
            .read_after(Some(&checkpoint), 1)
            .expect("drained");

        // Assert
        assert!(empty_source.is_err());
        assert!(invalid_record.is_err());
        assert!(empty_simulator.is_err());
        assert!(mismatched_simulator.is_err());
        assert!(zero_window.is_err());
        assert!(unassigned.is_err());
        assert_eq!(leases.len(), 1);
        assert_eq!(empty_window.expect("window").delivered_batches, 1);
        assert!(after_reconnect.crashes >= 1);
        assert!(after_rebalance.crashes >= 2);
        assert_eq!(no_checkpoint.records.len(), 1);
        assert!(drained.records.is_empty());
    }

    #[test]
    fn source_reads_cover_position_errors_and_retention_recovery_variants() {
        // Arrange
        let mut source = DeterministicChangeSource::new(
            "pipeline",
            "0",
            vec![record("pipeline", "0", "1"), record("pipeline", "0", "2")],
        )
        .expect("source");
        let other = ChangePosition {
            source_id: "other".into(),
            shard: "0".into(),
            offset: b"1".to_vec(),
            source_version: "v1".into(),
        };
        let missing = ChangePosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: b"missing".to_vec(),
            source_version: "v1".into(),
        };

        // Act
        let zero = source.read_after(None, 0);
        let wrong = source.read_after(Some(&other), 1);
        let missing_result = source.read_after(Some(&missing), 1);
        let continued = source
            .read_after_with_policy(
                None,
                1,
                CheckpointRetentionPolicy::Fail,
                "time",
                SourceSnapshot::NotAvailable {
                    reason: "none".into(),
                },
            )
            .expect("continue");
        source.retain_from(1);
        let old = ChangePosition {
            source_id: "pipeline".into(),
            shard: "0".into(),
            offset: b"1".to_vec(),
            source_version: "v1".into(),
        };
        let failed = source.read_after_with_policy(
            Some(&old),
            1,
            CheckpointRetentionPolicy::Fail,
            "time",
            SourceSnapshot::NotAvailable {
                reason: "none".into(),
            },
        );
        let reseeded = source.read_after_with_policy(
            Some(&old),
            1,
            CheckpointRetentionPolicy::ReseedFromSnapshot,
            "time",
            SourceSnapshot::Snapshot {
                id: "snapshot".into(),
                taken_at: "time".into(),
            },
        );

        // Assert
        assert!(zero.is_err());
        assert!(wrong.is_err());
        assert!(missing_result.is_err());
        assert!(matches!(continued, CheckpointRecovery::Continue(_)));
        assert!(failed.is_err());
        assert!(matches!(reseeded, Ok(CheckpointRecovery::Reseed { .. })));
    }
}
