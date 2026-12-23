#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::process::Command;
use std::time::{Duration, Instant};

use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::ports::{ExecutionEvent, ExecutionJournalStore, MAX_REPLAY_PAGE_SIZE};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use sqlx::types::Json;
use tokio::time::timeout as TimeTimeout;

use crate::postgres_json_documents::{execution, start, tree, view};
use crate::postgres_terminal_wakeups::{connect, start_database};

/// Starts an execution and repeats its first event until it has `count` of them. The sequences
/// have gaps, and each event carries `padding` bytes.
async fn journal(
    storage: &PostgresStorage,
    name: &str,
    count: usize,
    padding: usize,
) -> ExecutionRef {
    let execution = execution(name);
    start(storage, &view(&execution)).await;
    sqlx::query(
        "INSERT INTO flektor_execution_events
            (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
         SELECT seed.execution_id, seed.run_id, seed.sequence + item * 3,
                'item-' || item, item + 1,
                jsonb_set(jsonb_set(seed.event_json, '{sequence}',
                                    to_jsonb(seed.sequence + item * 3)),
                          '{after,state,padding}',
                          to_jsonb(ARRAY(SELECT md5(item || '-' || part)
                                         FROM generate_series(1, $3) AS part))),
                clock_timestamp()
         FROM flektor_execution_events AS seed
         CROSS JOIN generate_series(1, $2) AS item
         WHERE seed.execution_id = $1",
    )
    .bind(name)
    .bind(i64::try_from(count - 1).expect("event count"))
    .bind(i32::try_from(padding / 36).expect("padding"))
    .execute(storage.pool())
    .await
    .expect("extend the journal");
    execution
}

/// Reads the journal as one aggregated document, which is how replay read it before.
async fn aggregated(storage: &PostgresStorage, execution: &ExecutionRef) -> Vec<ExecutionEvent> {
    let Json(events): Json<Vec<ExecutionEvent>> = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(event_json ORDER BY sequence), '[]'::jsonb)
         FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("aggregate events");
    events
}

#[tokio::test]
async fn paged_and_full_replay_return_every_event_in_order() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let context = NodeContext::new();

    for count in [1, 255, 256, 257] {
        let execution = journal(&storage, &format!("journal-{count}"), count, 0).await;
        let expected = aggregated(&storage, &execution).await;

        // Act
        let full = storage
            .replay_events(&context, &execution)
            .await
            .expect("full replay");
        let mut pages = Vec::new();
        let mut paged = Vec::new();
        let mut cursor = None;
        loop {
            // A larger limit than the maximum page must be capped.
            let page = storage
                .replay_events_page(&context, &execution, cursor, MAX_REPLAY_PAGE_SIZE + 1)
                .await
                .expect("replay page");
            assert_eq!(page.available_from, Some(expected[0].sequence));
            assert_eq!(
                page.next_sequence,
                page.events.last().map(|event| event.sequence)
            );
            if page.events.is_empty() {
                break;
            }
            cursor = page.next_sequence;
            pages.push(page.events.len());
            paged.extend(page.events);
        }

        // Assert
        assert_eq!(expected.len(), count);
        assert_eq!(tree(&full), tree(&expected));
        assert_eq!(tree(&paged), tree(&expected));
        assert_eq!(pages[0], count.min(MAX_REPLAY_PAGE_SIZE));
        assert_eq!(pages.len(), count.div_ceil(MAX_REPLAY_PAGE_SIZE));
        let definition = view(&execution).definition;
        assert!(
            full.iter()
                .all(|event| event.after.definition == definition)
        );
    }
}

#[tokio::test]
async fn an_unknown_execution_and_a_removed_prefix_keep_their_results() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let context = NodeContext::new();
    let compacted = journal(&storage, "compacted", 10, 0).await;
    let sequences: Vec<u64> = aggregated(&storage, &compacted)
        .await
        .iter()
        .map(|event| event.sequence)
        .collect();
    sqlx::query("DELETE FROM flektor_execution_events WHERE execution_id = $1 AND sequence < $2")
        .bind("compacted")
        .bind(i64::try_from(sequences[4]).expect("sequence"))
        .execute(storage.pool())
        .await
        .expect("remove the prefix");

    // Act
    let unknown = storage
        .replay_events_page(&context, &execution("unknown"), None, 10)
        .await
        .expect("replay an unknown execution");
    let page = storage
        .replay_events_page(&context, &compacted, None, 3)
        .await
        .expect("replay the rest");

    // Assert
    assert!(unknown.events.is_empty());
    assert_eq!(
        (unknown.next_sequence, unknown.available_from),
        (None, None)
    );
    assert_eq!(page.available_from, Some(sequences[4]));
    let read: Vec<u64> = page.events.iter().map(|event| event.sequence).collect();
    assert_eq!(read, sequences[4..7]);
}

#[tokio::test]
async fn a_damaged_last_event_fails_the_replay_and_releases_the_connection() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let context = NodeContext::new();
    let damaged = journal(&storage, "damaged", 200, 2_000).await;
    let healthy = journal(&storage, "healthy", 5, 0).await;
    sqlx::query(
        "UPDATE flektor_execution_events
         SET event_json = jsonb_set(event_json, '{revision}', '\"one\"')
         WHERE execution_id = 'damaged' AND sequence =
               (SELECT MAX(sequence) FROM flektor_execution_events WHERE execution_id = 'damaged')",
    )
    .execute(storage.pool())
    .await
    .expect("damage the last event");
    let connections = storage.pool().options().get_max_connections();

    // Act
    let mut errors = Vec::new();
    for _ in 0..=connections {
        errors.push(
            storage
                .replay_events(&context, &damaged)
                .await
                .expect_err("a damaged event fails the replay"),
        );
    }
    let recovered = storage
        .replay_events(&context, &healthy)
        .await
        .expect("replay after the failures");

    // Assert
    assert!(errors.iter().all(|error| matches!(
        error,
        CoreError::StorageFailure(StorageFailureKind::Permanent)
    )));
    assert_eq!(recovered.len(), 5);
}

#[tokio::test]
async fn a_cancelled_replay_releases_its_connection() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let context = NodeContext::new();
    let execution = journal(&storage, "cancelled", 2_000, 10_000).await;
    let connections = storage.pool().options().get_max_connections();

    // Act
    let mut cancelled = 0;
    for delay in 0..=connections {
        let replay = storage.replay_events(&context, &execution);
        if TimeTimeout(Duration::from_millis(20 + u64::from(delay)), replay)
            .await
            .is_err()
        {
            cancelled += 1;
        }
    }
    let page = storage
        .replay_events_page(&context, &execution, None, 10)
        .await
        .expect("replay after the cancellations");

    // Assert
    assert!(cancelled > 0, "at least one replay must be cancelled");
    assert_eq!(page.events.len(), 10);
}

/// Largest private memory of a PostgreSQL backend, from the growth of its virtual memory.
fn backend_peak_kib(container: &str) -> u64 {
    let output = Command::new("docker")
        .args(["exec", container, "sh", "-c"])
        .arg("grep -h VmPeak /proc/[0-9]*/status | awk '{print $2}' | sort -n | tail -1")
        .output()
        .expect("read backend memory");
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .expect("backend memory")
}

fn parameter(name: &str, default: usize) -> usize {
    EnvVar(name).map_or(default, |value| value.parse().expect("number"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and FLEKTOR_REPLAY_READER=aggregate or rows"]
async fn measure_replay_memory_and_latency() {
    // Arrange
    let Some((container, dsn)) = start_database().await else {
        return;
    };
    let aggregate = EnvVar("FLEKTOR_REPLAY_READER").as_deref() == Ok("aggregate");
    let count = parameter("FLEKTOR_REPLAY_EVENTS", 256);
    let padding = parameter("FLEKTOR_REPLAY_EVENT_BYTES", 100_000);
    let samples = parameter("FLEKTOR_REPLAY_SAMPLES", 20);
    let context = NodeContext::new();
    let seeder = connect(&dsn).await;
    let execution = journal(&seeder, "measured", count, padding).await;
    seeder.pool().close().await;
    let storage = connect(&dsn).await;
    let backend = backend_peak_kib(container.id());

    // Act
    let mut latencies = Vec::new();
    for _ in 0..samples {
        let started = Instant::now();
        let events = if aggregate {
            aggregated(&storage, &execution).await
        } else {
            storage
                .replay_events(&context, &execution)
                .await
                .expect("replay")
        };
        latencies.push(started.elapsed());
        assert_eq!(events.len(), count);
    }
    latencies.sort_unstable();

    // Assert
    println!(
        "aggregate={aggregate} events={count} padding={padding} p50_us={} min_us={} max_us={} \
         backend_peak_growth_mib={}",
        latencies[samples / 2].as_micros(),
        latencies[0].as_micros(),
        latencies[samples - 1].as_micros(),
        backend_peak_kib(container.id()).saturating_sub(backend) / 1_024,
    );
}
