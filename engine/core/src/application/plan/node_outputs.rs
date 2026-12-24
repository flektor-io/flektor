use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::take;
use std::sync::{Arc, OnceLock};

use crate::domain::state::NodeState;
use crate::domain::utils::JsonMap;
use serde_json::Value;

/// An output that the planner shares with the snapshot and copies only if an expression reads it.
struct SharedOutput {
    object: Arc<JsonMap>,
    value: OnceLock<Value>,
}

/// Node output values, with the nodes whose output was written and not yet reported.
#[derive(Default)]
pub(crate) struct NodeOutputs {
    values: HashMap<String, Value>,
    shared: HashMap<String, SharedOutput>,
    written: BTreeSet<String>,
}

impl NodeOutputs {
    pub(crate) fn restored(outputs: HashMap<String, JsonMap>) -> Self {
        Self {
            values: outputs
                .into_iter()
                .map(|(name, output)| (name, Value::Object(output)))
                .collect(),
            ..Self::default()
        }
    }

    pub(crate) fn sharing(nodes: &BTreeMap<String, NodeState>) -> Self {
        Self {
            shared: nodes
                .iter()
                .map(|(name, node)| {
                    let output = SharedOutput {
                        object: Arc::clone(&node.output),
                        value: OnceLock::new(),
                    };
                    (name.clone(), output)
                })
                .collect(),
            ..Self::default()
        }
    }

    /// Returns the owned values; shared outputs are reachable only through `get`.
    pub(crate) fn values(&self) -> &HashMap<String, Value> {
        &self.values
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Value> {
        self.values.get(name).or_else(|| {
            self.shared.get(name).map(|output| {
                output
                    .value
                    .get_or_init(|| Value::Object(output.object.as_ref().clone()))
            })
        })
    }

    pub(crate) fn insert(&mut self, name: String, output: Value) {
        self.shared.remove(&name);
        self.written.insert(name.clone());
        self.values.insert(name, output);
    }

    pub(crate) fn remove(&mut self, name: &str) -> Option<Value> {
        self.written.remove(name);
        self.values.remove(name).or_else(|| {
            self.shared
                .remove(name)
                .map(|output| Value::Object(Arc::unwrap_or_clone(output.object)))
        })
    }

    /// Copies every output object.
    pub(crate) fn objects(&self) -> HashMap<String, JsonMap> {
        let mut objects = Self::copy_objects(self.values.iter());
        objects.extend(
            self.shared
                .iter()
                .map(|(name, output)| (name.clone(), output.object.as_ref().clone())),
        );
        objects
    }

    /// Copies the output objects written since the last restore or the previous call.
    pub(crate) fn take_written_objects(&mut self) -> HashMap<String, JsonMap> {
        let written = take(&mut self.written);
        Self::copy_objects(
            written
                .iter()
                .filter_map(|name| self.values.get_key_value(name)),
        )
    }

    fn copy_objects<'a>(
        entries: impl Iterator<Item = (&'a String, &'a Value)>,
    ) -> HashMap<String, JsonMap> {
        entries
            .filter_map(|(name, value)| {
                value
                    .as_object()
                    .map(|object| (name.clone(), object.clone()))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use serde_json::json;

    use crate::domain::state::NodeState;
    use crate::domain::utils::JsonMap;
    use crate::plan::node_outputs::NodeOutputs;

    fn restored() -> NodeOutputs {
        NodeOutputs::restored(HashMap::from([
            ("first".to_owned(), JsonMap::new()),
            ("second".to_owned(), JsonMap::new()),
        ]))
    }

    #[test]
    fn shared_outputs_read_like_owned_ones_and_copy_only_on_read() {
        // Arrange
        let object = Arc::new(JsonMap::from_iter([("ok".to_owned(), json!(true))]));
        let nodes = BTreeMap::from([(
            "first".to_owned(),
            NodeState {
                output: Arc::clone(&object),
                ..NodeState::default()
            },
        )]);
        let mut outputs = NodeOutputs::sharing(&nodes);

        // Act
        let read = outputs.get("first").cloned();
        let copied = outputs.objects();
        let removed = outputs.remove("first");

        // Assert
        assert_eq!(read, Some(json!({"ok": true})));
        assert_eq!(copied["first"], *object);
        assert_eq!(removed, read);
        assert!(outputs.get("first").is_none());
        assert!(outputs.take_written_objects().is_empty());
    }

    #[test]
    fn restored_outputs_are_not_reported_as_written() {
        // Arrange
        let mut outputs = restored();

        // Act
        let written = outputs.take_written_objects();

        // Assert
        assert!(written.is_empty());
        assert_eq!(outputs.objects().len(), 2);
    }

    #[test]
    fn written_outputs_exclude_untouched_and_removed_nodes() {
        // Arrange
        let mut outputs = restored();
        outputs.insert("second".into(), json!({"ok": true}));
        outputs.insert("third".into(), json!({"ok": false}));

        // Act
        let removed = outputs.remove("third");
        let written = outputs.take_written_objects();

        // Assert
        assert_eq!(removed, Some(json!({"ok": false})));
        assert_eq!(written.len(), 1);
        assert_eq!(written["second"]["ok"], true);
        assert!(outputs.take_written_objects().is_empty());
    }
}
