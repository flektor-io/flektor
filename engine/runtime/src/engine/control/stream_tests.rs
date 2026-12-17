use super::{
    CoreError, StreamAckCandidate, available_stream_window_slots, consume_stream_rate_slot,
    contiguous_acknowledgements, manifest_covers_acknowledgements, stream_credits,
    validate_window_sequence,
};
use crate::contracts::ports::StreamWindow;
use crate::domain::state::{
    StreamPartitionCheckpoint, StreamRunState, StreamWindowState, StreamWindowStatus,
};
use chrono::{Duration, Utc};
use serde_json::json;
use std::collections::BTreeMap;

fn window_state(
    partition_id: &str,
    sequence: u64,
    status: StreamWindowStatus,
) -> StreamWindowState {
    let window = StreamWindow {
        schema_version: 1,
        delivery_id: format!("{partition_id}-{sequence}"),
        partition_id: partition_id.into(),
        sequence,
        cursor_before: format!("cursor-{}", sequence.saturating_sub(1)),
        cursor_after: format!("cursor-{sequence}"),
        payload_reference: format!("payload-{partition_id}-{sequence}"),
        byte_count: 1,
        record_count: Some(1),
    };
    StreamWindowState {
        window: serde_json::to_value(window).expect("valid stream window"),
        status,
        ..StreamWindowState::default()
    }
}

fn owned_stream_credits(run: &StreamRunState) -> Result<(u32, u64), CoreError> {
    let mut windows = 0_u32;
    let mut bytes = 0_u64;
    for state in run
        .pending_windows
        .values()
        .filter(|window| window.status != StreamWindowStatus::Failed)
    {
        let window: StreamWindow = serde_json::from_value(state.window.clone()).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "invalid persisted stream window".into(),
            }
        })?;
        windows = windows
            .checked_add(1)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream pending window count overflow".into(),
            })?;
        bytes = bytes
            .checked_add(window.byte_count)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream bytes in flight overflow".into(),
            })?;
    }
    Ok((windows, bytes))
}

fn owned_validate_window_sequence(
    run: &StreamRunState,
    window: &StreamWindow,
) -> Result<(), CoreError> {
    let checkpoint = run.partitions.get(&window.partition_id);
    let previous = run
        .pending_windows
        .values()
        .filter_map(|state| serde_json::from_value::<StreamWindow>(state.window.clone()).ok())
        .filter(|pending| pending.partition_id == window.partition_id)
        .max_by_key(|pending| pending.sequence);
    if let Some(previous) = previous {
        let expected =
            previous
                .sequence
                .checked_add(1)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "stream partition sequence overflow".into(),
                })?;
        if window.sequence != expected || window.cursor_before != previous.cursor_after {
            return Err(CoreError::InvalidCommand {
                reason: "stream source returned a noncontiguous partition window".into(),
            });
        }
    } else if let Some(checkpoint) = checkpoint
        && let Some(sequence) = checkpoint.acknowledged_sequence
    {
        let expected = sequence
            .checked_add(1)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream partition sequence overflow".into(),
            })?;
        if window.sequence != expected
            || checkpoint
                .cursor_after
                .as_ref()
                .is_some_and(|cursor| cursor != &window.cursor_before)
        {
            return Err(CoreError::InvalidCommand {
                reason: "stream source did not resume from the acknowledged checkpoint".into(),
            });
        }
    }
    Ok(())
}

#[test]
fn coordinator_dispatch_slots_respect_running_worker_limit() {
    // Arrange
    let running = StreamWindowState {
        status: StreamWindowStatus::Running,
        ..StreamWindowState::default()
    };
    let pending = StreamWindowState {
        status: StreamWindowStatus::Pending,
        ..StreamWindowState::default()
    };
    let run = StreamRunState {
        pending_windows: BTreeMap::from([
            ("running-1".into(), running.clone()),
            ("running-2".into(), running),
            ("pending-1".into(), pending),
        ]),
        ..StreamRunState::default()
    };

    // Act / Assert
    assert_eq!(available_stream_window_slots(&run, 4), 2);
    assert_eq!(available_stream_window_slots(&run, 2), 0);
    assert_eq!(available_stream_window_slots(&run, 1), 0);
}

#[test]
fn artifact_stream_ack_requires_every_output_in_the_durable_manifest_chain() {
    // Arrange
    let acknowledgements = [StreamAckCandidate {
        partition_id: "partition-1".into(),
        through_sequence: 1,
        cursor_after: "cursor-1".into(),
        delivery_ids: vec!["delivery-1".into(), "delivery-2".into()],
    }];
    let mut run = StreamRunState {
        pending_windows: BTreeMap::from([
            (
                "delivery-1".into(),
                StreamWindowState {
                    manifest_included: true,
                    ..StreamWindowState::default()
                },
            ),
            ("delivery-2".into(), StreamWindowState::default()),
        ]),
        ..StreamRunState::default()
    };

    // Act / Assert
    assert!(!manifest_covers_acknowledgements(&run, &acknowledgements));
    run.pending_windows
        .get_mut("delivery-2")
        .expect("arranged window")
        .manifest_included = true;
    assert!(manifest_covers_acknowledgements(&run, &acknowledgements));
}

#[test]
fn acknowledgements_advance_only_over_each_partitions_contiguous_committed_prefix() {
    // Arrange
    let run = StreamRunState {
        partitions: BTreeMap::from([(
            "resumed".into(),
            StreamPartitionCheckpoint {
                acknowledged_sequence: Some(4),
                cursor_after: Some("cursor-4".into()),
                ..StreamPartitionCheckpoint::default()
            },
        )]),
        pending_windows: BTreeMap::from([
            (
                "blocked-0".into(),
                window_state("blocked", 0, StreamWindowStatus::Pending),
            ),
            (
                "blocked-1".into(),
                window_state("blocked", 1, StreamWindowStatus::Committed),
            ),
            (
                "gap-0".into(),
                window_state("gap", 0, StreamWindowStatus::Committed),
            ),
            (
                "gap-2".into(),
                window_state("gap", 2, StreamWindowStatus::Committed),
            ),
            (
                "resumed-5".into(),
                window_state("resumed", 5, StreamWindowStatus::AckPending),
            ),
            (
                "resumed-6".into(),
                window_state("resumed", 6, StreamWindowStatus::Committed),
            ),
            (
                "resumed-7".into(),
                window_state("resumed", 7, StreamWindowStatus::Committed),
            ),
        ]),
        ..StreamRunState::default()
    };

    // Act
    let acknowledgements = contiguous_acknowledgements(&run).expect("ack candidates");

    // Assert
    assert_eq!(
        acknowledgements,
        vec![
            StreamAckCandidate {
                partition_id: "gap".into(),
                through_sequence: 0,
                cursor_after: "cursor-0".into(),
                delivery_ids: vec!["gap-0".into()],
            },
            StreamAckCandidate {
                partition_id: "resumed".into(),
                through_sequence: 7,
                cursor_after: "cursor-7".into(),
                delivery_ids: vec!["resumed-5".into(), "resumed-6".into(), "resumed-7".into()],
            },
        ]
    );
}

#[test]
fn host_rate_ceiling_is_enforced_and_its_window_survives_until_reset() {
    // Arrange
    let now = Utc::now();
    let mut started_at = None;
    let mut operations = 0;

    // Act / Assert
    assert_eq!(
        consume_stream_rate_slot(&mut started_at, &mut operations, 2, now)
            .expect("first rate slot"),
        None
    );
    assert_eq!(
        consume_stream_rate_slot(&mut started_at, &mut operations, 2, now)
            .expect("second rate slot"),
        None
    );
    assert_eq!(
        consume_stream_rate_slot(&mut started_at, &mut operations, 2, now)
            .expect("rate-limited slot"),
        Some(1_000)
    );
    assert_eq!(
        consume_stream_rate_slot(
            &mut started_at,
            &mut operations,
            2,
            now + Duration::milliseconds(500),
        )
        .expect("remaining rate-limited slot"),
        Some(500)
    );
    assert_eq!(
        consume_stream_rate_slot(
            &mut started_at,
            &mut operations,
            2,
            now + Duration::seconds(1),
        )
        .expect("next rate window"),
        None
    );
    assert_eq!(operations, 1);
}

#[test]
fn borrowed_stream_window_deserialization_matches_owned_behavior() {
    let valid = window_state("partition", 4, StreamWindowStatus::Pending).window;
    let malformed = json!({"partitionId": "partition", "sequence": "invalid"});
    let mut extra_fields = valid.clone();
    extra_fields
        .as_object_mut()
        .expect("window object")
        .insert("futureField".into(), json!(true));

    for window in [&valid, &malformed, &extra_fields] {
        let run = StreamRunState {
            pending_windows: BTreeMap::from([(
                "delivery".into(),
                StreamWindowState {
                    window: window.clone(),
                    status: StreamWindowStatus::Pending,
                    ..StreamWindowState::default()
                },
            )]),
            ..StreamRunState::default()
        };
        assert_eq!(
            format!("{:?}", stream_credits(&run)),
            format!("{:?}", owned_stream_credits(&run))
        );
    }

    let target: StreamWindow =
        serde_json::from_value(window_state("partition", 5, StreamWindowStatus::Pending).window)
            .expect("target stream window");
    for pending in [valid, malformed, extra_fields] {
        let run = StreamRunState {
            pending_windows: BTreeMap::from([(
                "delivery".into(),
                StreamWindowState {
                    window: pending,
                    status: StreamWindowStatus::Pending,
                    ..StreamWindowState::default()
                },
            )]),
            ..StreamRunState::default()
        };
        assert_eq!(
            format!("{:?}", validate_window_sequence(&run, &target)),
            format!("{:?}", owned_validate_window_sequence(&run, &target))
        );
    }
}
