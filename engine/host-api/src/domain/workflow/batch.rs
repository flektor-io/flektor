use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::mem::take as MemTake;

use crate::domain::error::CoreError;
use crate::domain::utils::Component;

pub const CLOSED_BATCH_EVENT: &str = "flektor.batch.closed";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchInput {
    pub event_id: String,
    pub payload: Value,
}

impl BatchInput {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.event_id, "batch event id")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClosedBatch {
    pub batch_id: String,
    pub trigger_id: String,
    pub key: String,
    pub first_event_id: String,
    pub window_start: DateTime<Utc>,
    pub events: Vec<BatchInput>,
}

impl ClosedBatch {
    pub fn derived_id(
        trigger_id: &str,
        key: &str,
        first_event_id: &str,
        window_start: DateTime<Utc>,
    ) -> Result<String, CoreError> {
        Ok(format!(
            "batch_{}",
            Component::fingerprint(&(trigger_id, key, first_event_id, window_start))?
        ))
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.batch_id, "batch id")?;
        Component::validate(&self.trigger_id, "trigger id")?;
        if !self.key.is_empty() {
            Component::validate(&self.key, "batch key")?;
        }
        Component::validate(&self.first_event_id, "batch first event id")?;
        if self.events.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "closed batch must contain an event".into(),
            });
        }
        if self.events[0].event_id != self.first_event_id {
            return Err(CoreError::InvalidCommand {
                reason: "closed batch first event does not match its identity".into(),
            });
        }
        let mut event_ids = BTreeSet::new();
        for event in &self.events {
            event.validate()?;
            if !event_ids.insert(&event.event_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "closed batch contains a duplicate event".into(),
                });
            }
        }
        let expected_batch_id = Self::derived_id(
            &self.trigger_id,
            &self.key,
            &self.first_event_id,
            self.window_start,
        )?;
        if self.batch_id != expected_batch_id {
            return Err(CoreError::InvalidCommand {
                reason: "closed batch id does not match its contents".into(),
            });
        }
        Ok(())
    }

    pub fn trigger_event(&self) -> Value {
        json!({
            "event": CLOSED_BATCH_EVENT,
            "event_id": self.batch_id,
            "request_id": self.batch_id,
            "trigger_id": self.trigger_id,
            "payload": {
                "batch_id": self.batch_id,
                "key": self.key,
                "events": self.events,
            }
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchAdmission {
    Duplicate,
    Buffered,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchWindow {
    pub trigger_id: String,
    pub key: String,
    pub max_size: u32,
    pub timeout_ms: u32,
    pub first_event_id: Option<String>,
    pub window_start: Option<DateTime<Utc>>,
    pub events: Vec<BatchInput>,
}

impl BatchWindow {
    pub fn new(
        trigger_id: impl Into<String>,
        key: impl Into<String>,
        max_size: u32,
        timeout_ms: u32,
    ) -> Result<Self, CoreError> {
        let trigger_id = trigger_id.into();
        let key = key.into();
        Component::validate(&trigger_id, "trigger id")?;
        if !key.is_empty() {
            Component::validate(&key, "batch key")?;
        }
        if !(2..=10_000).contains(&max_size) {
            return Err(CoreError::InvalidCommand {
                reason: "batch max size is out of bounds".into(),
            });
        }
        if timeout_ms == 0 || timeout_ms > 3_600_000 {
            return Err(CoreError::InvalidCommand {
                reason: "batch timeout is out of bounds".into(),
            });
        }
        Ok(Self {
            trigger_id,
            key,
            max_size,
            timeout_ms,
            first_event_id: None,
            window_start: None,
            events: Vec::new(),
        })
    }

    pub fn admit(
        &mut self,
        event_id: impl Into<String>,
        payload: Value,
        window_start: DateTime<Utc>,
    ) -> Result<BatchAdmission, CoreError> {
        let event_id = event_id.into();
        Component::validate(&event_id, "batch event id")?;
        if self.events.iter().any(|event| event.event_id == event_id) {
            return Ok(BatchAdmission::Duplicate);
        }
        if self.events.len() >= self.max_size as usize {
            return Err(CoreError::InvalidCommand {
                reason: "batch window is already full".into(),
            });
        }
        if self.events.is_empty() {
            self.first_event_id = Some(event_id.clone());
            self.window_start = Some(window_start);
        }
        self.events.push(BatchInput { event_id, payload });
        if self.events.len() >= self.max_size as usize {
            return Ok(BatchAdmission::Closed);
        }
        Ok(BatchAdmission::Buffered)
    }

    pub fn is_due(&self, now: DateTime<Utc>) -> bool {
        self.window_start
            .is_some_and(|start| now >= start + Duration::milliseconds(i64::from(self.timeout_ms)))
    }

    pub fn close(&mut self) -> Result<Option<ClosedBatch>, CoreError> {
        if self.events.is_empty() {
            return Ok(None);
        }
        let first_event_id = self
            .first_event_id
            .clone()
            .ok_or_else(|| CoreError::Store {
                reason: "batch window is missing its first event".into(),
            })?;
        let window_start = self.window_start.ok_or_else(|| CoreError::Store {
            reason: "batch window is missing its start".into(),
        })?;
        let batch_id =
            ClosedBatch::derived_id(&self.trigger_id, &self.key, &first_event_id, window_start)?;
        let closed = ClosedBatch {
            batch_id,
            trigger_id: self.trigger_id.clone(),
            key: self.key.clone(),
            first_event_id,
            window_start,
            events: MemTake(&mut self.events),
        };
        self.first_event_id = None;
        self.window_start = None;
        Ok(Some(closed))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{BatchAdmission, BatchWindow, CLOSED_BATCH_EVENT};
    use chrono::{Duration, TimeZone, Utc};
    use proptest::collection::vec as CollectionVec;
    use proptest::prelude::prop_assert_eq;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn start() -> chrono::DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000, 0).single().expect("start")
    }

    #[test]
    fn batch_closes_at_max_size_and_emits_a_stable_trigger_event() {
        let mut window = BatchWindow::new("orders", "customer-1", 2, 1_000).expect("window");

        let first = window
            .admit("event-1", json!({"n": 1}), start())
            .expect("first");
        let second = window
            .admit("event-2", json!({"n": 2}), start())
            .expect("second");
        let closed = window.close().expect("close").expect("batch");

        assert_eq!(first, BatchAdmission::Buffered);
        assert_eq!(second, BatchAdmission::Closed);
        assert_eq!(closed.events.len(), 2);
        assert!(closed.validate().is_ok());
        assert_eq!(closed.trigger_event()["event"], CLOSED_BATCH_EVENT);
        assert_eq!(closed.batch_id, {
            let mut replay = BatchWindow::new("orders", "customer-1", 2, 1_000).expect("window");
            replay
                .admit("event-1", json!({"n": 1}), start())
                .expect("first");
            replay
                .admit("event-2", json!({"n": 2}), start())
                .expect("second");
            replay.close().expect("close").expect("batch").batch_id
        });
    }

    #[test]
    fn duplicate_event_ids_do_not_enter_a_window_and_timeout_uses_durable_time() {
        let start = start();
        let mut window = BatchWindow::new("orders", "global", 3, 1_000).expect("window");

        assert_eq!(
            window.admit("event-1", json!({}), start).expect("first"),
            BatchAdmission::Buffered
        );
        assert_eq!(
            window
                .admit("event-1", json!({"duplicate": true}), start)
                .expect("duplicate"),
            BatchAdmission::Duplicate
        );
        assert!(!window.is_due(start + Duration::milliseconds(999)));
        assert!(window.is_due(start + Duration::milliseconds(1_000)));
        assert_eq!(
            window.close().expect("close").expect("batch").events.len(),
            1
        );
    }

    #[test]
    fn a_closed_window_can_be_replayed_without_changing_its_payload() {
        let start = start();
        let mut original = BatchWindow::new("orders", "customer-1", 2, 1_000).expect("window");
        let mut replay = original.clone();
        for window in [&mut original, &mut replay] {
            window
                .admit("event-1", json!({"order": 1}), start)
                .expect("first");
            window
                .admit("event-2", json!({"order": 2}), start)
                .expect("second");
        }
        assert_eq!(
            original.close().expect("close").expect("batch"),
            replay.close().expect("close").expect("batch")
        );
    }

    #[test]
    fn a_keyless_window_uses_one_global_batch() {
        let mut window = BatchWindow::new("orders", "", 2, 1_000).expect("window");

        let first = window
            .admit("event-1", json!({"key": "a"}), start())
            .expect("first");
        let second = window
            .admit("event-2", json!({"key": "b"}), start())
            .expect("second");

        assert_eq!(first, BatchAdmission::Buffered);
        assert_eq!(second, BatchAdmission::Closed);
        assert_eq!(window.close().expect("close").expect("batch").key, "");
    }

    #[test]
    fn a_full_window_rejects_a_new_event_until_it_is_closed() {
        let mut window = BatchWindow::new("orders", "customer-1", 2, 1_000).expect("window");
        let start = start();

        window.admit("event-1", json!({}), start).expect("first");
        window.admit("event-2", json!({}), start).expect("second");

        let result = window.admit("event-3", json!({}), start);

        assert!(result.is_err());
    }

    #[test]
    fn a_thousand_inputs_with_ten_percent_duplicates_survive_serialized_restart() {
        let mut windows = BTreeMap::new();
        let start = start();

        for index in 0..1_000 {
            let key = format!("customer-{}", index % 4);
            let event_id = if index == 5 || (index >= 10 && index % 10 == 0) {
                format!("event-{}", index - 4)
            } else {
                format!("event-{index}")
            };
            let window = windows
                .entry(key.clone())
                .or_insert_with(|| BatchWindow::new("orders", key, 300, 1_000).expect("window"));
            let admission = window.admit(event_id, json!({"index": index}), start);
            assert!(admission.is_ok());
            if index % 37 == 0 {
                windows = serde_json::from_value(
                    serde_json::to_value(&windows).expect("serialize windows"),
                )
                .expect("restore windows");
            }
        }
        let mut events = Vec::new();
        for window in windows.values_mut() {
            events.extend(
                window
                    .close()
                    .expect("close")
                    .expect("batch")
                    .events
                    .into_iter()
                    .map(|event| event.event_id),
            );
        }
        events.sort();

        assert_eq!(events.len(), 900);
        assert!(events.windows(2).all(|pair| pair[0] != pair[1]));
    }

    proptest::proptest! {
        #[test]
        fn every_key_distribution_closes_at_the_max_size(keys in CollectionVec(0_u8..4, 2..100)) {
            let mut windows = BTreeMap::new();
            for (index, key) in keys.into_iter().enumerate() {
                let key = format!("customer-{key}");
                let window = windows.entry(key.clone()).or_insert_with(|| {
                    BatchWindow::new("orders", key.clone(), 3, 1_000).expect("window")
                });
                let before = window.events.len();
                let admission = window
                    .admit(format!("event-{index}"), json!({"index": index}), start())
                    .expect("admit");
                if before + 1 == 3 {
                    prop_assert_eq!(admission, BatchAdmission::Closed);
                    prop_assert_eq!(window.close().expect("close").expect("batch").events.len(), 3);
                    *window = BatchWindow::new("orders", key, 3, 1_000).expect("window");
                } else {
                    prop_assert_eq!(admission, BatchAdmission::Buffered);
                }
            }
        }
    }
}
