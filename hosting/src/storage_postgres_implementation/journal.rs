//! Encoding of the execution journal.
//!
//! An event is stored complete, or without its `after` view and with the `patch` that turns the view
//! of the previous event into it. `patched_bytes` is zero for a complete event; otherwise it adds up
//! the stored text since the last complete one. An event is stored complete again when that sum would
//! exceed the text of its view. The journal therefore grows with the changes, and a reader never
//! decodes more patches than the size of one view.

use std::sync::Arc;

use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::ports::{ExecutionEvent, MAX_REPLAY_PAGE_SIZE, TransitionDelta};
use futures::TryStreamExt;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::{PgConnection, Row, postgres::PgRow, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

const AFTER: &str = "after";
const PATCH: &str = "patch";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum PathStep {
    Index(usize),
    Key(String),
}

/// Changes between two JSON documents. The paths of `set` and `remove` never overlap, and the items
/// that extend an array appear in order.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct ViewPatch {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    set: Vec<(Vec<PathStep>, Value)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    remove: Vec<Vec<PathStep>>,
}

impl ViewPatch {
    fn between(before: &Value, after: Value) -> Self {
        let mut patch = Self::default();
        patch.compare(before, after, &mut Vec::new());
        patch
    }

    fn compare(&mut self, before: &Value, after: Value, path: &mut Vec<PathStep>) {
        match (before, after) {
            (Value::Object(before), Value::Object(after)) => {
                for key in before.keys().filter(|key| !after.contains_key(*key)) {
                    let mut removed = path.clone();
                    removed.push(PathStep::Key(key.clone()));
                    self.remove.push(removed);
                }
                for (key, value) in after {
                    let previous = before.get(&key);
                    self.compare_child(previous, value, PathStep::Key(key), path);
                }
            }
            (Value::Array(before), Value::Array(after)) if before.len() <= after.len() => {
                for (index, value) in after.into_iter().enumerate() {
                    self.compare_child(before.get(index), value, PathStep::Index(index), path);
                }
            }
            (before, after) => {
                if *before != after {
                    self.set.push((path.clone(), after));
                }
            }
        }
    }

    fn compare_child(
        &mut self,
        before: Option<&Value>,
        after: Value,
        step: PathStep,
        path: &mut Vec<PathStep>,
    ) {
        path.push(step);
        match before {
            Some(before) => self.compare(before, after, path),
            None => self.set.push((path.clone(), after)),
        }
        path.pop();
    }

    /// Returns `None` when the patch does not belong to `document`.
    fn apply(self, document: &mut Value) -> Option<()> {
        for path in self.remove {
            let (last, parents) = path.split_last()?;
            match (Self::descend(document, parents)?, last) {
                (Value::Object(fields), PathStep::Key(key)) => {
                    fields.remove(key)?;
                }
                _ => return None,
            }
        }
        for (path, value) in self.set {
            let Some((last, parents)) = path.split_last() else {
                *document = value;
                continue;
            };
            match (Self::descend(document, parents)?, last) {
                (Value::Object(fields), PathStep::Key(key)) => {
                    fields.insert(key.clone(), value);
                }
                (Value::Array(items), PathStep::Index(index)) if *index == items.len() => {
                    items.push(value);
                }
                (Value::Array(items), PathStep::Index(index)) => *items.get_mut(*index)? = value,
                _ => return None,
            }
        }
        Some(())
    }

    fn descend<'document>(
        document: &'document mut Value,
        path: &[PathStep],
    ) -> Option<&'document mut Value> {
        path.iter()
            .try_fold(document, |value, step| match (value, step) {
                (Value::Object(fields), PathStep::Key(key)) => fields.get_mut(key),
                (Value::Array(items), PathStep::Index(index)) => items.get_mut(*index),
                _ => None,
            })
    }
}

/// The last event of a journal.
struct LatestEvent {
    sequence: i64,
    revision: i64,
    patched_bytes: i64,
}

/// Where a transition goes in the journal.
pub(crate) struct JournalPosition {
    latest: Option<LatestEvent>,
    /// Sequence of the event that already holds this transition.
    pub(crate) duplicate: Option<i64>,
}

impl JournalPosition {
    pub(crate) fn next_sequence(&self) -> Result<u64, CoreError> {
        self.latest
            .as_ref()
            .map_or(Some(0), |latest| latest.sequence.checked_add(1))
            .and_then(|sequence| u64::try_from(sequence).ok())
            .ok_or(CoreError::ExecutionConflict)
    }
}

/// The stored form of one event.
struct EncodedEvent {
    event: String,
    /// The view after the event, unless `event` contains it.
    view: Option<String>,
    patched_bytes: i64,
}

impl EncodedEvent {
    fn complete(event: &ExecutionEvent) -> Result<Self, CoreError> {
        Ok(Self {
            event: Self::text(event)?,
            view: None,
            patched_bytes: 0,
        })
    }

    /// Encodes `event` against `before`, the stored view of the previous event.
    fn new(event: &ExecutionEvent, before: &[u8], patched_bytes: i64) -> Result<Self, CoreError> {
        let mut stored = PostgresStorage::encode(event)?;
        let after = stored
            .as_object_mut()
            .and_then(|fields| fields.remove(AFTER))
            .ok_or_else(PostgresStorage::serialization_error)?;
        let view = Self::text(&after)?;
        let before = PostgresStorage::decode_text(before)?;
        stored[PATCH] = PostgresStorage::encode(&ViewPatch::between(&before, after))?;
        let encoded = Self::text(&stored)?;
        let patched_bytes = i64::try_from(encoded.len())
            .ok()
            .and_then(|bytes| patched_bytes.checked_add(bytes));
        match patched_bytes {
            Some(bytes) if usize::try_from(bytes).is_ok_and(|bytes| bytes <= view.len()) => {
                Ok(Self {
                    event: encoded,
                    view: Some(view),
                    patched_bytes: bytes,
                })
            }
            _ => Self::complete(event),
        }
    }

    fn text(value: &impl Serialize) -> Result<String, CoreError> {
        serde_json::to_string(value).map_err(|_| PostgresStorage::serialization_error())
    }
}

/// Restores consecutive events, starting at a complete one.
#[derive(Default)]
struct JournalDecoder {
    previous: Option<PreviousView>,
}

enum PreviousView {
    /// A complete event. Its view is read only if a patch follows.
    Stored(PgRow),
    Restored(Value),
}

impl JournalDecoder {
    fn next<T: DeserializeOwned>(&mut self, row: PgRow) -> Result<T, CoreError> {
        if Self::is_complete(&row)? {
            let event = PostgresStorage::decode_column(&row, "event_json")?;
            self.previous = Some(PreviousView::Stored(row));
            return Ok(event);
        }
        let mut fields = self.patched(&row)?;
        let event = T::deserialize(&fields).map_err(|_| Self::damaged());
        self.previous = fields
            .get_mut(AFTER)
            .map(|view| PreviousView::Restored(view.take()));
        event
    }

    /// Reads an event that precedes the requested ones.
    fn skip(&mut self, row: PgRow) -> Result<(), CoreError> {
        self.previous = Some(if Self::is_complete(&row)? {
            PreviousView::Stored(row)
        } else {
            PreviousView::Restored(self.patched(&row)?[AFTER].take())
        });
        Ok(())
    }

    /// Returns a patched event as the complete event that it stands for.
    fn patched(&mut self, row: &PgRow) -> Result<Value, CoreError> {
        let mut fields: Map<String, Value> = PostgresStorage::decode_column(row, "event_json")?;
        let patch: ViewPatch =
            PostgresStorage::decode(fields.remove(PATCH).ok_or_else(Self::damaged)?)?;
        let mut view = match self.previous.take().ok_or_else(Self::damaged)? {
            PreviousView::Stored(row) => {
                PostgresStorage::decode_column::<Map<String, Value>>(&row, "event_json")?
                    .remove(AFTER)
                    .ok_or_else(Self::damaged)?
            }
            PreviousView::Restored(view) => view,
        };
        patch.apply(&mut view).ok_or_else(Self::damaged)?;
        fields.insert(AFTER.into(), view);
        Ok(Value::Object(fields))
    }

    fn is_complete(row: &PgRow) -> Result<bool, CoreError> {
        row.try_get::<i64, _>("patched_bytes")
            .map(|bytes| bytes == 0)
            .map_err(PostgresStorage::core_sqlx)
    }

    const fn damaged() -> CoreError {
        CoreError::StorageFailure(StorageFailureKind::Permanent)
    }
}

impl PostgresStorage {
    /// Reads the end of the journal and the event that already holds this transition, if any.
    pub(crate) async fn journal_position_on(
        connection: &mut PgConnection,
        delta: &TransitionDelta,
    ) -> Result<JournalPosition, CoreError> {
        let row = sqlx::query(
            "SELECT latest.sequence, latest.revision, latest.patched_bytes,
                    (SELECT sequence FROM flektor_execution_events
                     WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3) AS duplicate
             FROM (SELECT) AS journal
             LEFT JOIN LATERAL (
                 SELECT sequence, revision, patched_bytes FROM flektor_execution_events
                 WHERE execution_id = $1 AND run_id = $2
                 ORDER BY sequence DESC LIMIT 1
             ) AS latest ON TRUE",
        )
        .bind_execution(&delta.execution)
        .bind(&delta.transition_id)
        .fetch_one(connection)
        .await
        .map_err(Self::core_sqlx)?;
        let latest = match row.try_get("sequence").map_err(Self::core_sqlx)? {
            Some(sequence) => Some(LatestEvent {
                sequence,
                revision: row.try_get("revision").map_err(Self::core_sqlx)?,
                patched_bytes: row.try_get("patched_bytes").map_err(Self::core_sqlx)?,
            }),
            None => None,
        };
        Ok(JournalPosition {
            latest,
            duplicate: row.try_get("duplicate").map_err(Self::core_sqlx)?,
        })
    }

    /// Replaces the view with the one in `event` and appends the event. `before` is the stored text
    /// of the view that the transition replaces. The new view travels once: the server takes it from
    /// a complete event.
    pub(crate) async fn store_transition_on(
        connection: &mut PgConnection,
        delta: &TransitionDelta,
        event: &ExecutionEvent,
        position: &JournalPosition,
        before: &[u8],
    ) -> Result<(), CoreError> {
        let view = &event.after;
        let definition = delta
            .state_migration
            .as_ref()
            .map(|state_migration| Json(&*state_migration.target_definition));
        // A patch needs the previous event, and that event must have produced the stored view.
        let encoded = match &position.latest {
            Some(latest) if latest.revision == delta.expected_revision => {
                EncodedEvent::new(event, before, latest.patched_bytes)?
            }
            _ => EncodedEvent::complete(event)?,
        };
        let stored = sqlx::query(
            "WITH updated AS (
                UPDATE flektor_executions
                SET revision = $1,
                    view_json = COALESCE($13::text::jsonb, $2::text::jsonb -> 'after'),
                    definition_json = COALESCE($3::jsonb, definition_json),
                    workflow_id = $4, status = $5, finished_at = $6, updated_at = $7
                WHERE execution_id = $8 AND run_id = $9 AND revision = $10
                RETURNING execution_id, run_id
             )
             INSERT INTO flektor_execution_events
                (execution_id, run_id, sequence, transition_id, revision, event_json, created_at,
                 patched_bytes)
             SELECT execution_id, run_id, $11, $12, $1, $2::text::jsonb, $7, $14 FROM updated",
        )
        .bind(view.revision)
        .bind(encoded.event)
        .bind(definition)
        .bind(&view.metadata.workflow_id)
        .bind(view.status.as_str())
        .bind(view.finished_at)
        .bind(event.at)
        .bind_execution(&event.execution)
        .bind(delta.expected_revision)
        .bind(i64::try_from(event.sequence).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(&event.transition_id)
        .bind(encoded.view)
        .bind(encoded.patched_bytes)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        if stored.rows_affected() != 1 {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    /// Appends the first event of an execution.
    pub(crate) async fn append_event(
        connection: &mut PgConnection,
        event: &ExecutionEvent,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_execution_events
             (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind_execution(&event.execution)
        .bind(i64::try_from(event.sequence).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(&event.transition_id)
        .bind(event.revision)
        .bind(Json(event))
        .bind(event.at)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    /// Reads up to `limit` events after `after_sequence`; a null limit reads every event.
    async fn journal_events_on<T: DeserializeOwned>(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        after_sequence: i64,
        limit: Option<i64>,
    ) -> Result<Vec<T>, CoreError> {
        // One statement keeps one snapshot. Decoding each row as it arrives keeps a single encoded
        // event in memory instead of the whole history.
        let mut rows = sqlx::query(
            "WITH page AS (
                SELECT MIN(sequence) AS first, MAX(sequence) AS last
                FROM (SELECT sequence FROM flektor_execution_events
                      WHERE execution_id = $1 AND run_id = $2 AND sequence > $3
                      ORDER BY sequence LIMIT $4) AS requested
             )
             SELECT sequence, patched_bytes, event_json FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2
               AND sequence <= (SELECT last FROM page)
               AND sequence >= COALESCE(
                   (SELECT sequence FROM flektor_execution_events
                    WHERE execution_id = $1 AND run_id = $2 AND patched_bytes = 0
                      AND sequence <= (SELECT first FROM page)
                    ORDER BY sequence DESC LIMIT 1),
                   (SELECT first FROM page))
             ORDER BY sequence",
        )
        .bind_execution(execution)
        .bind(after_sequence)
        .bind(limit)
        .fetch(connection);
        let mut decoder = JournalDecoder::default();
        let mut events = Vec::new();
        while let Some(row) = rows.try_next().await.map_err(Self::core_sqlx)? {
            let sequence: i64 = row.try_get("sequence").map_err(Self::core_sqlx)?;
            if sequence > after_sequence {
                events.push(decoder.next(row)?);
            } else {
                decoder.skip(row)?;
            }
        }
        Ok(events)
    }

    /// Reads the event with this sequence.
    pub(crate) async fn journal_event_on<T: DeserializeOwned>(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        sequence: i64,
    ) -> Result<T, CoreError> {
        Self::journal_events_on(connection, execution, sequence.saturating_sub(1), Some(1))
            .await?
            .pop()
            .ok_or(CoreError::StorageFailure(StorageFailureKind::Permanent))
    }

    pub(crate) async fn replay_event_values(
        &self,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: Option<usize>,
    ) -> Result<(Vec<ExecutionEvent>, Option<u64>), CoreError> {
        let mut connection = self.pool.acquire().await.map_err(Self::core_sqlx)?;
        let available_from = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MIN(sequence) FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2",
        )
        .bind_execution(execution)
        .fetch_one(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| CoreError::Store {
            reason: "negative journal sequence".into(),
        })?;
        let after_sequence = after_sequence
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::ExecutionConflict)?
            .unwrap_or(-1);
        let limit = limit
            .map(|limit| i64::try_from(limit.min(MAX_REPLAY_PAGE_SIZE)))
            .transpose()
            .map_err(|_| CoreError::ExecutionConflict)?;
        let mut events: Vec<ExecutionEvent> =
            Self::journal_events_on(&mut connection, execution, after_sequence, limit).await?;
        if !events.is_empty() {
            let definition = sqlx::query(
                "SELECT definition_json FROM flektor_executions
                 WHERE execution_id = $1 AND run_id = $2",
            )
            .bind_execution(execution)
            .fetch_optional(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?
            .ok_or(CoreError::ExecutionNotFound)?;
            let definition = Arc::new(Self::decode_column(&definition, "definition_json")?);
            for event in &mut events {
                Arc::make_mut(&mut event.after).definition = Arc::clone(&definition);
                if let Some(before) = &mut event.before {
                    Arc::make_mut(before).definition = Arc::clone(&definition);
                }
            }
        }
        Ok((events, available_from))
    }

    /// Removes the events below `sequence`. The first event that stays becomes a complete one.
    pub(crate) async fn remove_events_below(
        &self,
        execution: &ExecutionRef,
        sequence: i64,
    ) -> Result<u64, CoreError> {
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        // A concurrent commit must not append a patch to an event that this transaction removes.
        sqlx::query(
            "SELECT 1 FROM flektor_executions WHERE execution_id = $1 AND run_id = $2 FOR UPDATE",
        )
        .bind_execution(execution)
        .execute(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        let first: Option<(i64, i64)> = sqlx::query_as(
            "SELECT sequence, patched_bytes FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2 AND sequence >= $3
             ORDER BY sequence LIMIT 1",
        )
        .bind_execution(execution)
        .bind(sequence)
        .fetch_optional(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some((first, 1..)) = first {
            let event: Value = Self::journal_event_on(&mut tx, execution, first).await?;
            sqlx::query(
                "UPDATE flektor_execution_events SET event_json = $4, patched_bytes = 0
                 WHERE execution_id = $1 AND run_id = $2 AND sequence = $3",
            )
            .bind_execution(execution)
            .bind(first)
            .bind(Json(event))
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
        }
        let removed = sqlx::query(
            "DELETE FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2 AND sequence < $3",
        )
        .bind_execution(execution)
        .bind(sequence)
        .execute(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        tx.commit().await.map_err(Self::core_sqlx)?;
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::ViewPatch;

    fn round_trip(before: &Value, after: &Value) -> Value {
        let patch = ViewPatch::between(before, after.clone());
        let encoded = serde_json::to_value(&patch).expect("encode the patch");
        let mut document = before.clone();
        serde_json::from_value::<ViewPatch>(encoded.clone())
            .expect("decode the patch")
            .apply(&mut document)
            .expect("apply the patch");
        assert_eq!(document, *after);
        encoded
    }

    #[test]
    fn a_patch_holds_only_the_changes() {
        // Arrange
        let before = json!({
            "nodes": {"a": {"status": "running", "output": "x"}, "b": 1},
            "timeline": [{"node": "a", "end": null}],
            "revision": 1,
        });
        let after = json!({
            "nodes": {"a": {"status": "succeeded", "output": "x"}},
            "timeline": [{"node": "a", "end": 5}, {"node": "c"}, {"node": "d"}],
            "revision": 2,
        });

        // Act
        let patch = round_trip(&before, &after);

        // Assert
        assert_eq!(
            patch,
            json!({
                "set": [
                    [["nodes", "a", "status"], "succeeded"],
                    [["revision"], 2],
                    [["timeline", 0, "end"], 5],
                    [["timeline", 1], {"node": "c"}],
                    [["timeline", 2], {"node": "d"}],
                ],
                "remove": [["nodes", "b"]],
            })
        );
        assert_eq!(round_trip(&after, &after), json!({}));
    }

    #[test]
    fn every_pair_of_shapes_round_trips() {
        // Arrange
        let shapes = [
            json!(null),
            json!(0),
            json!(0.5),
            json!("0"),
            json!([]),
            json!([null]),
            json!([1, [2, 3], {"0": 4}]),
            json!([1, [2], {"0": null, "": 5}]),
            json!({}),
            json!({"0": [1, 2, 3], "a/b": {"c": null}}),
            json!({"0": [1], "a/b": {"c": {}, "d": []}}),
            json!({"0": {"1": 2}, "a/b": null}),
        ];

        // Act and assert
        for before in &shapes {
            for after in &shapes {
                round_trip(before, after);
                round_trip(&json!({ "value": before }), &json!({ "value": after }));
            }
        }
    }

    #[test]
    fn a_patch_of_another_document_is_rejected() {
        // Arrange
        let patches = [
            json!({"set": [[["missing", "a"], 1]]}),
            json!({"set": [[["items", 3], 1]]}),
            json!({"set": [[["items", "a"], 1]]}),
            json!({"remove": [["missing"]]}),
            json!({"remove": [["items", 0]]}),
            json!({"remove": [[]]}),
        ];

        for patch in patches {
            // Act
            let patch: ViewPatch = serde_json::from_value(patch).expect("patch");
            let applied = patch.apply(&mut json!({"items": [1]}));

            // Assert
            assert_eq!(applied, None);
        }
    }
}
