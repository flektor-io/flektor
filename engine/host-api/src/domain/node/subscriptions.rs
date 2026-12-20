use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

use crate::domain::node::PromiseRef;
use crate::domain::utils::JsonMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeReason {
    #[default]
    Timer,
    Event,
    Promise,
    Repeat,
    Timeout,
    Lock,
    HumanTask,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SubscriptionKind {
    Timer,
    Event {
        event_name: String,
        correlation_digest: String,
    },
    Promise {
        promise_ref: PromiseRef,
    },
    PromiseComposition {
        digest: String,
    },
    Lock {
        lock_key: String,
        wait_id: String,
    },
    Control {
        control_id: String,
    },
    HumanTask {
        task_id: String,
    },
}

impl SubscriptionKind {
    pub const ANY_CORRELATION_DIGEST: &'static str = "*";

    pub fn event(event_name: impl Into<String>, correlation_key: &str) -> Self {
        Self::Event {
            event_name: event_name.into(),
            correlation_digest: Self::correlation_digest(correlation_key),
        }
    }

    pub fn event_any(event_name: impl Into<String>) -> Self {
        Self::Event {
            event_name: event_name.into(),
            correlation_digest: Self::ANY_CORRELATION_DIGEST.into(),
        }
    }

    pub fn matches_event(&self, event_name: &str, correlation_key: &str) -> bool {
        let Self::Event {
            event_name: registered_name,
            correlation_digest,
        } = self
        else {
            return false;
        };
        registered_name == event_name
            && (correlation_digest == Self::ANY_CORRELATION_DIGEST
                || correlation_digest == &Self::correlation_digest(correlation_key))
    }

    pub fn promise(promise_ref: PromiseRef) -> Self {
        Self::Promise { promise_ref }
    }

    pub fn correlation_digest(correlation_key: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(correlation_key.as_bytes());
        hex::encode(hasher.finalize())
    }

    pub fn cancellable_registration(registration: &Value) -> Value {
        const CANCELLABLE_FIELDS: [&str; 16] = [
            "kind",
            "registrationKey",
            "scheduleId",
            "waitId",
            "resource",
            "promiseRef",
            "compositionDigest",
            "controlId",
            "lockKey",
            "taskId",
            "eventName",
            "correlationKey",
            "match",
            "onTimeout",
            "expiresAt",
            "nodeId",
        ];
        let mut out = serde_json::Map::new();
        for key in CANCELLABLE_FIELDS {
            if let Some(value) = registration.get(key)
                && !value.is_null()
            {
                out.insert(key.into(), value.clone());
            }
        }
        Value::Object(out)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionState {
    #[default]
    Pending,
    Enqueued,
    Resolved,
    Expired,
    Cancelled,
}

impl SubscriptionState {
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Pending | Self::Enqueued)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestedWake {
    pub reason: WakeReason,
    #[serde(default)]
    pub payload: JsonMap,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSubscription {
    pub node: String,
    pub invocation_id: String,
    pub kind: SubscriptionKind,
    pub registered_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub state: SubscriptionState,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub registration: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_wake: Option<RequestedWake>,
}

impl EventSubscription {
    pub fn is_expired_at(&self, now: DateTime<Utc>) -> bool {
        self.expires_at.is_some_and(|deadline| deadline <= now)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(transparent)]
pub struct Subscriptions {
    entries: Vec<EventSubscription>,
    #[serde(skip)]
    active_index: HashMap<String, usize>,
    #[serde(skip)]
    expiry_heap: BinaryHeap<Reverse<Expiry>>,
    #[serde(skip)]
    active_total: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Expiry {
    deadline: DateTime<Utc>,
    index: usize,
}

impl<'de> Deserialize<'de> for Subscriptions {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries = Vec::<EventSubscription>::deserialize(deserializer)?;
        let mut subscriptions = Self {
            entries,
            ..Self::default()
        };
        subscriptions.rebuild_indexes();
        Ok(subscriptions)
    }
}

impl PartialEq for Subscriptions {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for Subscriptions {}

impl Subscriptions {
    fn rebuild_indexes(&mut self) {
        self.active_index.clear();
        self.expiry_heap.clear();
        self.active_total = 0;
        for (index, entry) in self.entries.iter().enumerate() {
            if !entry.state.is_active() {
                continue;
            }
            self.active_index.insert(entry.node.clone(), index);
            self.active_total += 1;
            if let Some(deadline) = entry.expires_at {
                self.expiry_heap.push(Reverse(Expiry { deadline, index }));
            }
        }
    }

    pub fn active_count(&self) -> usize {
        self.active_total
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn entries(&self) -> &[EventSubscription] {
        &self.entries
    }

    #[cfg(test)]
    pub(crate) fn entries_mut_for_test(&mut self) -> &mut [EventSubscription] {
        &mut self.entries
    }

    pub fn active_for(&self, node: &str) -> Option<&EventSubscription> {
        self.active_index
            .get(node)
            .and_then(|index| self.entries.get(*index))
    }

    pub fn enqueue(&mut self, node: &str) -> bool {
        let Some(index) = self.active_index.get(node).copied() else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(index) else {
            return false;
        };
        if !entry.state.is_active() {
            self.rebuild_indexes();
            return false;
        }
        entry.state = SubscriptionState::Enqueued;
        true
    }

    pub fn request_wake(&mut self, node: &str, wake: RequestedWake, enqueue: bool) -> bool {
        let Some(index) = self.active_index.get(node).copied() else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(index) else {
            return false;
        };
        if !entry.state.is_active() {
            self.rebuild_indexes();
            return false;
        }
        entry.requested_wake = Some(wake);
        if enqueue {
            entry.state = SubscriptionState::Enqueued;
        }
        true
    }

    pub fn pending_wakes(&self) -> impl Iterator<Item = (&str, &str, &RequestedWake)> {
        self.entries.iter().filter_map(|entry| {
            if entry.state != SubscriptionState::Pending {
                return None;
            }
            entry
                .requested_wake
                .as_ref()
                .map(|wake| (entry.node.as_str(), entry.invocation_id.as_str(), wake))
        })
    }

    pub const MAX_SETTLED_HISTORY: usize = 64;

    pub fn register(&mut self, subscription: EventSubscription) {
        if let Some(index) = self.active_index.remove(&subscription.node)
            && let Some(entry) = self.entries.get_mut(index)
            && entry.state.is_active()
        {
            entry.state = SubscriptionState::Cancelled;
            self.active_total = self.active_total.saturating_sub(1);
        }
        let expires_at = subscription.expires_at;
        let node = subscription.node.clone();
        let active = subscription.state.is_active();
        self.entries.push(subscription);
        if active {
            let index = self.entries.len() - 1;
            self.active_index.insert(node, index);
            self.active_total += 1;
            if let Some(deadline) = expires_at {
                self.expiry_heap.push(Reverse(Expiry { deadline, index }));
            }
        }
        if self.trim_settled_history() {
            self.rebuild_indexes();
        }
    }

    fn trim_settled_history(&mut self) -> bool {
        let settled = self
            .entries
            .iter()
            .filter(|entry| !entry.state.is_active())
            .count();
        let Some(excess) = settled.checked_sub(Self::MAX_SETTLED_HISTORY) else {
            return false;
        };
        if excess == 0 {
            return false;
        }
        let mut remaining = excess;
        self.entries.retain(|entry| {
            if remaining > 0 && !entry.state.is_active() {
                remaining -= 1;
                return false;
            }
            true
        });
        true
    }

    pub fn settle(&mut self, node: &str, state: SubscriptionState) -> Option<EventSubscription> {
        if state.is_active() {
            return None;
        }
        let index = *self.active_index.get(node)?;
        let entry = self.entries.get_mut(index)?;
        entry.state = state;
        let settled = entry.clone();
        self.active_index.remove(node);
        self.active_total = self.active_total.saturating_sub(1);
        Some(settled)
    }

    pub fn cancel_all(&mut self) -> Vec<EventSubscription> {
        let mut cancelled = Vec::new();
        for entry in &mut self.entries {
            if entry.state.is_active() {
                entry.state = SubscriptionState::Cancelled;
                cancelled.push(entry.clone());
            }
        }
        self.active_index.clear();
        self.expiry_heap.clear();
        self.active_total = 0;
        cancelled
    }

    pub fn expire_due(&mut self, now: DateTime<Utc>) -> Vec<String> {
        let mut expired = Vec::new();
        while let Some(Reverse(expiry)) = self.expiry_heap.peek().copied() {
            if expiry.deadline > now {
                break;
            }
            self.expiry_heap.pop();
            let Some(entry) = self.entries.get_mut(expiry.index) else {
                continue;
            };
            if !entry.state.is_active() || entry.expires_at != Some(expiry.deadline) {
                continue;
            }
            entry.state = SubscriptionState::Expired;
            self.active_index.remove(&entry.node);
            self.active_total = self.active_total.saturating_sub(1);
            expired.push(entry.node.clone());
        }
        if self.active_total != self.active_index.len() {
            self.rebuild_indexes();
        }
        expired
    }
}

#[cfg(test)]
mod tests {
    use super::Expiry;
    use crate::domain::context::ExecutionRef;
    use crate::domain::node::{
        DateTime, EventSubscription, JsonMap, PromiseRef, RequestedWake, Reverse, SubscriptionKind,
        SubscriptionState, Subscriptions, Value, WakeReason,
    };

    fn subscription(node: &str, invocation_id: &str) -> EventSubscription {
        EventSubscription {
            node: node.into(),
            invocation_id: invocation_id.into(),
            kind: SubscriptionKind::Timer,
            registered_at: DateTime::UNIX_EPOCH,
            expires_at: None,
            state: SubscriptionState::Pending,
            registration: Value::Null,
            requested_wake: None,
        }
    }

    #[test]
    fn requesting_a_wake_on_a_settled_entry_rebuilds_the_index() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        for entry in subscriptions.entries_mut_for_test() {
            entry.state = SubscriptionState::Resolved;
        }

        // Act
        let requested = subscriptions.request_wake(
            "a",
            RequestedWake {
                reason: WakeReason::Timer,
                payload: JsonMap::new(),
            },
            false,
        );

        // Assert
        assert!(!requested);
        assert_eq!(subscriptions.active_count(), 0);
    }

    #[test]
    fn an_index_that_points_past_the_entries_is_ignored() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        subscriptions.active_index.insert("ghost".into(), 99);
        subscriptions.expiry_heap.push(Reverse(Expiry {
            deadline: DateTime::UNIX_EPOCH,
            index: 99,
        }));

        // Act
        let enqueued = subscriptions.enqueue("ghost");
        let requested = subscriptions.request_wake(
            "ghost",
            RequestedWake {
                reason: WakeReason::Timer,
                payload: JsonMap::new(),
            },
            false,
        );
        let expired = subscriptions.expire_due(DateTime::UNIX_EPOCH);

        // Assert
        assert!(!enqueued);
        assert!(!requested);
        assert!(expired.is_empty());
        assert_eq!(subscriptions.active_count(), 1);
    }

    #[test]
    fn only_pending_entries_report_a_requested_wake() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        subscriptions.register(subscription("b", "inv"));
        subscriptions.request_wake(
            "a",
            RequestedWake {
                reason: WakeReason::Timer,
                payload: JsonMap::new(),
            },
            true,
        );
        subscriptions.request_wake(
            "b",
            RequestedWake {
                reason: WakeReason::Timer,
                payload: JsonMap::new(),
            },
            false,
        );

        // Act
        let pending = subscriptions
            .pending_wakes()
            .map(|(node, _, _)| node.to_string())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(pending, vec!["b".to_string()]);
    }

    #[test]
    fn a_subscription_with_a_deadline_is_indexed_for_expiry_after_a_rebuild() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(EventSubscription {
            expires_at: Some(DateTime::UNIX_EPOCH),
            ..subscription("a", "inv")
        });

        // Act
        let encoded = serde_json::to_value(&subscriptions).expect("serialize");
        let mut decoded: Subscriptions = serde_json::from_value(encoded).expect("decode");
        let expired = decoded.expire_due(DateTime::UNIX_EPOCH);

        // Assert
        assert_eq!(expired, vec!["a".to_string()]);
    }

    #[test]
    fn enqueuing_a_node_whose_entry_settled_rebuilds_the_index() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        for entry in subscriptions.entries_mut_for_test() {
            entry.state = SubscriptionState::Resolved;
        }

        // Act
        let enqueued = subscriptions.enqueue("a");
        let requested = subscriptions.request_wake(
            "a",
            RequestedWake {
                reason: WakeReason::Timer,
                payload: JsonMap::new(),
            },
            false,
        );

        // Assert
        assert!(!enqueued);
        assert!(!requested);
    }

    #[test]
    fn an_event_subscription_kind_digests_its_correlation_key() {
        // Arrange
        let key = "order-1";

        // Act
        let kind = SubscriptionKind::event("approved", key);
        let digest = SubscriptionKind::correlation_digest(key);

        // Assert
        assert_eq!(
            kind,
            SubscriptionKind::Event {
                event_name: "approved".into(),
                correlation_digest: digest.clone(),
            }
        );
        assert_eq!(digest.len(), 64);
        assert_eq!(digest, SubscriptionKind::correlation_digest(key));
    }

    #[test]
    fn a_cancel_on_subscription_matches_any_correlation_key_for_its_event() {
        // Arrange
        let subscription = SubscriptionKind::event_any("order.cancelled");

        // Act
        let matching = subscription.matches_event("order.cancelled", "order-1");
        let other_correlation = subscription.matches_event("order.cancelled", "order-2");
        let other_event = subscription.matches_event("order.created", "order-1");

        // Assert
        assert!(matching);
        assert!(other_correlation);
        assert!(!other_event);
    }

    #[test]
    fn a_promise_subscription_kind_keeps_its_reference() {
        // Arrange
        let promise = PromiseRef::new(
            ExecutionRef::new("exec", "run").expect("execution"),
            "approval",
        )
        .expect("promise");

        // Act
        let kind = SubscriptionKind::promise(promise.clone());

        // Assert
        assert_eq!(
            kind,
            SubscriptionKind::Promise {
                promise_ref: promise
            }
        );
    }

    #[test]
    fn a_cancellable_registration_keeps_only_the_fields_that_identify_it() {
        // Arrange
        let registration = serde_json::json!({
            "kind": "timer",
            "registrationKey": "k",
            "scheduleId": null,
            "waitId": "w",
            "ignored": "x"
        });

        // Act
        let cancellable = SubscriptionKind::cancellable_registration(&registration);

        // Assert
        assert_eq!(
            cancellable,
            serde_json::json!({"kind": "timer", "registrationKey": "k", "waitId": "w"})
        );
    }

    #[test]
    fn only_the_pending_and_enqueued_states_are_active() {
        // Arrange
        let states = [
            SubscriptionState::Pending,
            SubscriptionState::Enqueued,
            SubscriptionState::Resolved,
            SubscriptionState::Expired,
            SubscriptionState::Cancelled,
        ];

        // Act
        let active: Vec<bool> = states.iter().map(|state| state.is_active()).collect();

        // Assert
        assert_eq!(active, vec![true, true, false, false, false]);
        assert_eq!(SubscriptionState::default(), SubscriptionState::Pending);
        assert_eq!(WakeReason::default(), WakeReason::Timer);
    }

    #[test]
    fn a_subscription_reports_whether_its_deadline_has_passed() {
        // Arrange
        let open = subscription("a", "inv");
        let bounded = EventSubscription {
            expires_at: Some(DateTime::UNIX_EPOCH),
            ..subscription("b", "inv")
        };

        // Act
        let open_expired = open.is_expired_at(DateTime::UNIX_EPOCH);
        let bounded_expired = bounded.is_expired_at(DateTime::UNIX_EPOCH);

        // Assert
        assert!(!open_expired);
        assert!(bounded_expired);
    }

    #[test]
    fn registering_a_second_subscription_for_a_node_cancels_the_first() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv-1"));

        // Act
        subscriptions.register(subscription("a", "inv-2"));

        // Assert
        assert_eq!(subscriptions.len(), 2);
        assert_eq!(subscriptions.active_count(), 1);
        assert_eq!(
            subscriptions
                .active_for("a")
                .map(|entry| entry.invocation_id.as_str()),
            Some("inv-2")
        );
        assert_eq!(
            subscriptions.entries()[0].state,
            SubscriptionState::Cancelled
        );
    }

    #[test]
    fn registering_an_already_settled_subscription_keeps_it_out_of_the_active_index() {
        // Arrange
        let mut subscriptions = Subscriptions::default();

        // Act
        subscriptions.register(EventSubscription {
            state: SubscriptionState::Resolved,
            ..subscription("a", "inv")
        });

        // Assert
        assert_eq!(subscriptions.len(), 1);
        assert_eq!(subscriptions.active_count(), 0);
        assert!(subscriptions.active_for("a").is_none());
    }

    #[test]
    fn the_settled_history_is_trimmed_to_its_bound() {
        // Arrange
        let mut subscriptions = Subscriptions::default();

        // Act
        for index in 0..Subscriptions::MAX_SETTLED_HISTORY + 5 {
            subscriptions.register(EventSubscription {
                state: SubscriptionState::Cancelled,
                ..subscription(&format!("n{index}"), "inv")
            });
        }

        // Assert
        assert_eq!(subscriptions.len(), Subscriptions::MAX_SETTLED_HISTORY);
        assert_eq!(subscriptions.active_count(), 0);
    }

    #[test]
    fn enqueue_and_request_wake_only_apply_to_an_active_subscription() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        let wake = RequestedWake {
            reason: WakeReason::Event,
            payload: JsonMap::new(),
        };

        // Act
        let enqueued = subscriptions.enqueue("a");
        let missing = subscriptions.enqueue("z");
        let requested = subscriptions.request_wake("a", wake.clone(), false);
        let requested_missing = subscriptions.request_wake("z", wake, true);

        // Assert
        assert!(enqueued);
        assert!(!missing);
        assert!(requested);
        assert!(!requested_missing);
        assert_eq!(
            subscriptions.active_for("a").map(|entry| entry.state),
            Some(SubscriptionState::Enqueued)
        );
    }

    #[test]
    fn request_wake_can_also_enqueue_the_subscription() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));

        // Act
        let requested = subscriptions.request_wake(
            "a",
            RequestedWake {
                reason: WakeReason::Timeout,
                payload: JsonMap::new(),
            },
            true,
        );

        // Assert
        assert!(requested);
        assert_eq!(
            subscriptions.active_for("a").map(|entry| entry.state),
            Some(SubscriptionState::Enqueued)
        );
    }

    #[test]
    fn pending_wakes_lists_only_the_pending_subscriptions_that_asked_for_one() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv-a"));
        subscriptions.register(subscription("b", "inv-b"));
        subscriptions.request_wake(
            "a",
            RequestedWake {
                reason: WakeReason::Promise,
                payload: JsonMap::new(),
            },
            false,
        );

        // Act
        let wakes: Vec<(&str, &str)> = subscriptions
            .pending_wakes()
            .map(|(node, invocation, _)| (node, invocation))
            .collect();

        // Assert
        assert_eq!(wakes, vec![("a", "inv-a")]);
    }

    #[test]
    fn settling_a_subscription_removes_it_from_the_active_index() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));

        // Act
        let settled = subscriptions.settle("a", SubscriptionState::Resolved);
        let again = subscriptions.settle("a", SubscriptionState::Resolved);
        let still_active = subscriptions.settle("a", SubscriptionState::Pending);

        // Assert
        assert_eq!(
            settled.map(|entry| entry.state),
            Some(SubscriptionState::Resolved)
        );
        assert!(again.is_none());
        assert!(still_active.is_none());
        assert_eq!(subscriptions.active_count(), 0);
    }

    #[test]
    fn cancelling_everything_reports_the_subscriptions_that_were_open() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));
        subscriptions.register(subscription("b", "inv"));
        subscriptions.settle("b", SubscriptionState::Resolved);

        // Act
        let cancelled = subscriptions.cancel_all();

        // Assert
        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].node, "a");
        assert_eq!(subscriptions.active_count(), 0);
        assert!(subscriptions.active_for("a").is_none());
    }

    #[test]
    fn expiring_due_subscriptions_reports_the_nodes_that_timed_out() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(EventSubscription {
            expires_at: Some(DateTime::UNIX_EPOCH),
            ..subscription("a", "inv")
        });
        subscriptions.register(subscription("b", "inv"));

        // Act
        let expired = subscriptions.expire_due(DateTime::UNIX_EPOCH);
        let again = subscriptions.expire_due(DateTime::UNIX_EPOCH);

        // Assert
        assert_eq!(expired, vec!["a".to_string()]);
        assert!(again.is_empty());
        assert_eq!(subscriptions.active_count(), 1);
    }

    #[test]
    fn a_subscription_whose_deadline_is_in_the_future_is_kept() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        let deadline = DateTime::UNIX_EPOCH + chrono::Duration::seconds(60);
        subscriptions.register(EventSubscription {
            expires_at: Some(deadline),
            ..subscription("a", "inv")
        });

        // Act
        let expired = subscriptions.expire_due(DateTime::UNIX_EPOCH);

        // Assert
        assert!(expired.is_empty());
        assert_eq!(subscriptions.active_count(), 1);
    }

    #[test]
    fn a_settled_subscription_is_skipped_when_its_deadline_comes_due() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(EventSubscription {
            expires_at: Some(DateTime::UNIX_EPOCH),
            ..subscription("a", "inv")
        });
        subscriptions.settle("a", SubscriptionState::Resolved);

        // Act
        let expired = subscriptions.expire_due(DateTime::UNIX_EPOCH);

        // Assert
        assert!(expired.is_empty());
    }

    #[test]
    fn subscriptions_round_trip_through_their_transparent_json_form() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("a", "inv"));

        // Act
        let encoded = serde_json::to_value(&subscriptions).expect("serialize");
        let decoded: Subscriptions = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert!(encoded.is_array());
        assert_eq!(decoded, subscriptions);
        assert_eq!(decoded.active_count(), 1);
        assert!(decoded.active_for("a").is_some());
    }

    #[test]
    fn an_empty_registry_reports_no_entries() {
        // Arrange
        let subscriptions = Subscriptions::default();

        // Act
        let empty = subscriptions.is_empty();

        // Assert
        assert!(empty);
        assert_eq!(subscriptions.len(), 0);
        assert!(subscriptions.entries().is_empty());
        assert_eq!(subscriptions.pending_wakes().count(), 0);
    }

    #[test]
    fn replacing_an_active_subscription_preserves_settled_history() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("wait", "first"));
        subscriptions.register(subscription("wait", "second"));

        // Act

        assert_eq!(subscriptions.active_count(), 1);

        // Assert
        assert_eq!(
            subscriptions.active_for("wait").unwrap().invocation_id,
            "second"
        );
        assert_eq!(
            subscriptions.entries()[0].state,
            SubscriptionState::Cancelled
        );
    }

    #[test]
    fn state_transitions_keep_active_indexes_consistent() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("wait", "invocation"));

        // Act

        assert!(subscriptions.enqueue("wait"));

        // Assert
        assert_eq!(subscriptions.active_count(), 1);
        assert_eq!(
            subscriptions.active_for("wait").unwrap().state,
            SubscriptionState::Enqueued
        );

        let settled = subscriptions.settle("wait", SubscriptionState::Resolved);
        assert!(settled.is_some());
        assert_eq!(subscriptions.active_count(), 0);
        assert!(subscriptions.active_for("wait").is_none());
    }

    #[test]
    fn active_settlement_states_are_rejected() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("wait", "invocation"));

        // Act

        assert!(
            subscriptions
                .settle("wait", SubscriptionState::Pending)
                .is_none()
        );

        // Assert
        assert_eq!(subscriptions.active_count(), 1);
        assert!(subscriptions.active_for("wait").is_some());
    }

    #[test]
    fn request_wake_updates_state_through_the_index() {
        // Arrange
        let mut subscriptions = Subscriptions::default();
        subscriptions.register(subscription("wait", "invocation"));

        // Act

        assert!(subscriptions.request_wake(
            "wait",
            RequestedWake {
                reason: WakeReason::Event,
                payload: JsonMap::new(),
            },
            true,
        ));

        // Assert
        assert_eq!(
            subscriptions.active_for("wait").unwrap().state,
            SubscriptionState::Enqueued
        );
        assert!(
            subscriptions
                .active_for("wait")
                .unwrap()
                .requested_wake
                .is_some()
        );
    }

    #[test]
    fn deserialization_rebuilds_indexes() {
        // Arrange
        let raw = serde_json::json!([{
            "node": "wait",
            "invocationId": "invocation",
            "kind": {"type": "timer"},
            "registeredAt": "1970-01-01T00:00:00Z",
            "state": "pending"
        }]);
        let subscriptions: Subscriptions = serde_json::from_value(raw).unwrap();

        // Act

        assert_eq!(subscriptions.active_count(), 1);

        // Assert
        assert_eq!(
            subscriptions.active_for("wait").unwrap().invocation_id,
            "invocation"
        );
    }
}
