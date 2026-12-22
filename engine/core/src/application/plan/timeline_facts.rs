use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use crate::domain::state::{ErrorEvent, TimelineEntry};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::EventKind;
use crate::plan::types::Options;

/// Planner state that only the execution history records, read in one pass.
///
/// For a repeated key the latest entry wins, except that an entry without an error never replaces
/// an earlier error of the same node.
pub(crate) struct TimelineFacts<'a> {
    weighted_choices: BTreeMap<String, JsonMap>,
    failure_route_choices: BTreeMap<String, usize>,
    timed_out_nodes: BTreeSet<String>,
    errors: HashMap<&'a str, &'a ErrorEvent>,
}

impl<'a> TimelineFacts<'a> {
    pub(crate) fn from_timeline(timeline: &'a [TimelineEntry]) -> Self {
        let mut facts = Self {
            weighted_choices: BTreeMap::new(),
            failure_route_choices: BTreeMap::new(),
            timed_out_nodes: BTreeSet::new(),
            errors: HashMap::new(),
        };
        for entry in timeline {
            for leaf in TriggerLeaf::of(entry) {
                if let Some((menu, choice)) = leaf.weighted_choice() {
                    facts
                        .weighted_choices
                        .insert(menu.to_owned(), choice.clone());
                }
                if let Some((source, edge_index)) = leaf.failure_route() {
                    facts
                        .failure_route_choices
                        .insert(source.to_owned(), edge_index);
                }
            }
            if entry.kind == EventKind::WaitTimedOut {
                facts.timed_out_nodes.insert(entry.node_id.clone());
            }
            if let Some(error) = entry.error.as_ref() {
                facts.errors.insert(&entry.node_id, error);
            }
        }
        facts
    }

    /// Moves the recorded choices and timeouts into `options` and returns the latest error of each
    /// node as expressions read it.
    pub(crate) fn restore_into(self, options: &mut Options) -> HashMap<String, Value> {
        options.weighted_choices = self.weighted_choices;
        options.failure_route_choices = self.failure_route_choices;
        options.timed_out_nodes = self.timed_out_nodes;
        self.errors
            .into_iter()
            .map(|(node, error)| (node.to_owned(), Self::error_value(error)))
            .collect()
    }

    pub(crate) fn error_value(error: &ErrorEvent) -> Value {
        Value::Object(JsonMap::from_iter([
            ("code".into(), Value::String(error.code.as_str().into())),
            ("details".into(), Value::Object(error.details.clone())),
            ("attempt".into(), Value::from(error.attempt)),
        ]))
    }
}

/// One condition that a node start recorded as the reason it became ready.
#[derive(Clone, Copy)]
struct TriggerLeaf<'a>(&'a Value);

impl<'a> TriggerLeaf<'a> {
    fn of(entry: &'a TimelineEntry) -> impl Iterator<Item = Self> {
        entry
            .matched_trigger
            .get("leaves")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(Self)
    }

    fn weighted_choice(self) -> Option<(&'a str, &'a JsonMap)> {
        let choice = self.0.get("weightedChoice")?.as_object()?;
        Some((choice.get("menu")?.as_str()?, choice))
    }

    fn failure_route(self) -> Option<(&'a str, usize)> {
        let route = self.0.get("failureRoute")?;
        let edge_index = route.get("edgeIndex")?.as_u64()?;
        Some((
            route.get("source")?.as_str()?,
            usize::try_from(edge_index).ok()?,
        ))
    }
}

pub fn weighted_choices_from_timeline(timeline: &[TimelineEntry]) -> BTreeMap<String, JsonMap> {
    timeline
        .iter()
        .flat_map(TriggerLeaf::of)
        .filter_map(TriggerLeaf::weighted_choice)
        .map(|(menu, choice)| (menu.to_owned(), choice.clone()))
        .collect()
}

pub fn failure_route_choices_from_timeline(timeline: &[TimelineEntry]) -> BTreeMap<String, usize> {
    timeline
        .iter()
        .flat_map(TriggerLeaf::of)
        .filter_map(TriggerLeaf::failure_route)
        .map(|(source, edge_index)| (source.to_owned(), edge_index))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::{Just, Strategy, prop_assert_eq, prop_oneof, proptest};
    use serde_json::{Value, json};

    use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
    use crate::domain::state::{ErrorEvent, TimelineEntry};
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::EventKind;
    use crate::plan::timeline_facts::TimelineFacts;
    use crate::plan::types::Options;

    /// The four facts as separate scans of the history, the behavior that one pass must keep.
    struct SeparateScans<'a>(&'a [TimelineEntry]);

    impl SeparateScans<'_> {
        fn leaves(&self) -> impl Iterator<Item = &Value> {
            self.0
                .iter()
                .filter_map(|entry| entry.matched_trigger.get("leaves")?.as_array())
                .flatten()
        }

        fn weighted_choices(&self) -> BTreeMap<String, JsonMap> {
            let mut choices = BTreeMap::new();
            for leaf in self.leaves() {
                if let Some(choice) = leaf.get("weightedChoice").and_then(Value::as_object)
                    && let Some(menu) = choice.get("menu").and_then(Value::as_str)
                {
                    choices.insert(menu.to_owned(), choice.clone());
                }
            }
            choices
        }

        fn failure_route_choices(&self) -> BTreeMap<String, usize> {
            let mut choices = BTreeMap::new();
            for leaf in self.leaves() {
                if let Some(route) = leaf.get("failureRoute")
                    && let Some(source) = route.get("source").and_then(Value::as_str)
                    && let Some(edge_index) = route.get("edgeIndex").and_then(Value::as_u64)
                {
                    choices.insert(
                        source.to_owned(),
                        usize::try_from(edge_index).expect("generated edge index"),
                    );
                }
            }
            choices
        }

        fn timed_out_nodes(&self) -> BTreeSet<String> {
            self.0
                .iter()
                .filter(|entry| entry.kind == EventKind::WaitTimedOut)
                .map(|entry| entry.node_id.clone())
                .collect()
        }

        fn errors(&self) -> HashMap<String, Value> {
            let mut errors = HashMap::new();
            for entry in self.0.iter().rev() {
                if let Some(error) = entry.error.as_ref()
                    && !errors.contains_key(&entry.node_id)
                {
                    errors.insert(entry.node_id.clone(), TimelineFacts::error_value(error));
                }
            }
            errors
        }
    }

    fn name() -> impl Strategy<Value = String> {
        prop_oneof![Just("a"), Just("b"), Just("c")].prop_map(str::to_owned)
    }

    fn leaf() -> impl Strategy<Value = Value> {
        prop_oneof![
            (name(), 0..4_u8).prop_map(
                |(menu, chosen)| json!({"weightedChoice": {"menu": menu, "chosen": chosen}})
            ),
            (name(), 0..4_u8).prop_map(
                |(source, edge)| json!({"failureRoute": {"source": source, "edgeIndex": edge}})
            ),
            Just(json!({"weightedChoice": {"chosen": 1}})),
            Just(json!({"failureRoute": {"source": "a", "edgeIndex": -1}})),
            Just(json!({"event": "a.succeeded"})),
        ]
    }

    fn entry() -> impl Strategy<Value = TimelineEntry> {
        (
            name(),
            prop_oneof![
                Just(EventKind::NodeStarted),
                Just(EventKind::NodeFinished),
                Just(EventKind::WaitTimedOut),
            ],
            option::of(1..5_i32),
            option::of(vec(leaf(), 0..4)),
        )
            .prop_map(|(node_id, kind, failed_attempt, leaves)| TimelineEntry {
                node_id,
                kind,
                error: failed_attempt.map(|attempt| {
                    let failure =
                        NodeFailure::new(ErrorCode::NodeFailed, "failed", FailureBehavior::Fail);
                    ErrorEvent::from_failure(&failure, attempt)
                }),
                matched_trigger: leaves
                    .map(|leaves| JsonMap::from_iter([("leaves".to_owned(), Value::Array(leaves))]))
                    .unwrap_or_default()
                    .into(),
                ..TimelineEntry::default()
            })
    }

    proptest! {
        #[test]
        fn one_pass_restores_the_same_facts_as_separate_scans(timeline in vec(entry(), 0..40)) {
            // Arrange
            let expected = SeparateScans(&timeline);
            let mut options = Options::default();

            // Act
            let errors = TimelineFacts::from_timeline(&timeline).restore_into(&mut options);

            // Assert
            prop_assert_eq!(options.weighted_choices, expected.weighted_choices());
            prop_assert_eq!(options.failure_route_choices, expected.failure_route_choices());
            prop_assert_eq!(options.timed_out_nodes, expected.timed_out_nodes());
            prop_assert_eq!(errors, expected.errors());
        }
    }
}
