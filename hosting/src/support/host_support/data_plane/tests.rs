use crate::host_support::data_plane::cdc::{
    CdcConsumerService, CdcProfile, CdcSimulatorCrash, ChangePosition, ChangeRecord,
    CheckpointRecovery, CheckpointRetentionPolicy, ConsumerLeaseStore, ConsumerLifecycle,
    DeduplicationScope, DeterministicCdcSimulator, DeterministicChangeSource,
};
use crate::host_support::data_plane::etl::SourceSnapshot;
use flektor_contracts::domain::error::CoreError;
use flektor_runtime::adapters::service::cdc::{CdcControlAction, CdcControlRequest, CdcPosition};
use std::collections::BTreeMap;

#[test]
fn cdc_positions_ignore_epoch_but_batches_validate_scope() {
    // Arrange
    let first = ChangePosition {
        source_id: "db".into(),
        shard: "0".into(),
        offset: b"10".to_vec(),
        source_version: "v1".into(),
    };
    let mut second = first.clone();
    second.offset = b"11".to_vec();

    // Act
    let positions_comparable = first.comparable_with(&second);
    let shard_covers_rebalance = DeduplicationScope::Shard.covers_rebalance();

    // Assert
    assert!(positions_comparable);
    assert!(!shard_covers_rebalance);
}

#[test]
fn consumer_lease_fences_old_epochs() {
    // Arrange
    let leases = ConsumerLeaseStore::new();
    let checkpoint = ChangePosition {
        source_id: "pipeline".into(),
        shard: "0".into(),
        offset: b"1".to_vec(),
        source_version: "v1".into(),
    };

    // Act
    let first = leases.acquire("pipeline", "0", "worker-a").expect("lease");
    let second = leases
        .acquire("pipeline", "0", "worker-b")
        .expect("rebalance");
    let first_result = leases.checkpoint(&first, checkpoint.clone());
    let second_result = leases.checkpoint(&second, checkpoint);

    // Assert
    assert!(matches!(
        first_result,
        Err(CoreError::Structured(error)) if error.code == "EPOCH_FENCED"
    ));
    assert!(second_result.is_ok());
}

#[test]
fn deterministic_source_cuts_at_schema_changes_and_reports_retention_gaps() {
    // Arrange
    let records = ["1", "2", "3"]
        .into_iter()
        .enumerate()
        .map(|(index, offset)| ChangeRecord {
            position: ChangePosition {
                source_id: "pipeline".into(),
                shard: "0".into(),
                offset: offset.as_bytes().to_vec(),
                source_version: if index < 2 { "v1" } else { "v2" }.into(),
            },
            payload_digest: format!("sha256:{}", "a".repeat(64)),
            byte_size: 1,
        })
        .collect();
    let mut source = DeterministicChangeSource::new("pipeline", "0", records).expect("source");

    // Act
    let first_window = source.read_after(None, 10).expect("window");
    source.retain_from(2);
    let old = ChangePosition {
        source_id: "pipeline".into(),
        shard: "0".into(),
        offset: b"1".to_vec(),
        source_version: "v1".into(),
    };
    let retention_result = source.read_after(Some(&old), 1);

    // Assert
    assert_eq!(first_window.records.len(), 2);
    assert!(matches!(
        retention_result,
        Err(CoreError::Structured(error)) if error.code == "CHECKPOINT_BEHIND_RETENTION"
    ));
}

fn change_record(source_id: &str, shard: &str, offset: &str) -> ChangeRecord {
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
fn durable_service_journals_suspend_wake_checkpoint_and_restores_without_rows() {
    // Arrange
    let leases = ConsumerLeaseStore::new();
    let mut service = CdcConsumerService::new(
        "subscription",
        CdcProfile::Consumer,
        "pipeline",
        "worker-a",
        &["0"],
        CheckpointRetentionPolicy::Fail,
        leases.clone(),
    )
    .expect("service");
    let epoch = service.lease("0").expect("lease").epoch;
    let control = |action, checkpoint| CdcControlRequest {
        subscription_id: "subscription".into(),
        pipeline_id: "pipeline".into(),
        shard: "0".into(),
        epoch,
        action,
        checkpoint,
    };
    let position = ChangePosition {
        source_id: "pipeline".into(),
        shard: "0".into(),
        offset: b"1".to_vec(),
        source_version: "v1".into(),
    };

    // Act
    service
        .handle_control(&control(CdcControlAction::Suspend, None))
        .expect("suspend");
    service
        .handle_control(&control(CdcControlAction::Wake, None))
        .expect("wake");
    service
        .handle_control(&control(
            CdcControlAction::Checkpoint,
            Some(CdcPosition {
                source_id: position.source_id.clone(),
                shard: position.shard.clone(),
                offset: position.offset.clone(),
                source_version: position.source_version.clone(),
            }),
        ))
        .expect("checkpoint");
    let snapshot = service.snapshot().expect("snapshot");
    let restored =
        CdcConsumerService::restore(snapshot, ConsumerLeaseStore::new()).expect("restore");

    // Assert
    let restored_snapshot = restored.snapshot().expect("snapshot");
    assert_eq!(restored_snapshot.journal.len(), 3);
    assert!(
        restored_snapshot
            .journal
            .iter()
            .all(|entry| entry.batch_key.is_none())
    );
    assert_eq!(
        restored
            .lease("0")
            .and_then(|lease| lease.checkpoint.clone()),
        Some(position)
    );
    assert_eq!(restored.lifecycle("0"), Some(ConsumerLifecycle::Active));
}

#[test]
fn retention_policies_are_explicit_and_skip_materializes_a_gap() {
    // Arrange
    let records = (0..4)
        .map(|offset| change_record("pipeline", "0", &offset.to_string()))
        .collect();
    let mut source = DeterministicChangeSource::new("pipeline", "0", records).expect("source");
    source.retain_from(2);
    let checkpoint = ChangePosition {
        source_id: "pipeline".into(),
        shard: "0".into(),
        offset: b"0".to_vec(),
        source_version: "v1".into(),
    };

    // Act
    let skipped = source
        .read_after_with_policy(
            Some(&checkpoint),
            10,
            CheckpointRetentionPolicy::SkipWithRecord,
            "2026-08-16T00:00:00Z",
            SourceSnapshot::NotAvailable {
                reason: "test".into(),
            },
        )
        .expect("skip");
    let reseeded = source.read_after_with_policy(
        Some(&checkpoint),
        10,
        CheckpointRetentionPolicy::ReseedFromSnapshot,
        "2026-08-16T00:00:00Z",
        SourceSnapshot::Snapshot {
            id: "snapshot".into(),
            taken_at: "2026-08-16T00:00:00Z".into(),
        },
    );

    // Assert
    match skipped {
        CheckpointRecovery::Skip { window, gap } => {
            assert_eq!(window.records.len(), 2);
            assert_eq!(gap.estimated_count, 2);
            assert_eq!(gap.available_from.expect("available").offset, b"2");
        }
        other => panic!("unexpected recovery: {other:?}"),
    }
    assert!(matches!(reseeded, Ok(CheckpointRecovery::Reseed { .. })));
}

#[test]
fn simulator_replays_after_crash_and_fences_rebalanced_owner() {
    // Arrange
    let mut sources = BTreeMap::new();
    sources.insert(
        "0".into(),
        DeterministicChangeSource::new("pipeline", "0", vec![change_record("pipeline", "0", "1")])
            .expect("source"),
    );
    sources.insert(
        "1".into(),
        DeterministicChangeSource::new("pipeline", "1", vec![change_record("pipeline", "1", "1")])
            .expect("source"),
    );
    let mut simulator = DeterministicCdcSimulator::new(sources).expect("simulator");

    // Act
    let old_leases = simulator.start("pipeline", "worker-a").expect("start");
    let first = simulator
        .run_once(
            "pipeline",
            "worker-a",
            10,
            Some(CdcSimulatorCrash::AfterLoad),
        )
        .expect("crash");
    simulator
        .rebalance("pipeline", "worker-b")
        .expect("rebalance");
    let fenced_result = simulator
        .leases()
        .checkpoint(&old_leases[0], change_record("pipeline", "0", "1").position);
    let recovered = simulator
        .run_once("pipeline", "worker-b", 10, None)
        .expect("recover");

    // Assert
    assert_eq!(first.crashes, 1);
    assert!(matches!(
        fenced_result,
        Err(CoreError::Structured(error)) if error.code == "EPOCH_FENCED"
    ));
    assert!(recovered.duplicate_batches > 0);
    assert_eq!(recovered.checkpoints.len(), 2);
}
