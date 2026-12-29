use serde_json::Value;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::iter::once;
use std::mem::take as MemTake;

use crate::{ExprError, OperatorCatalog, PathSegments};
use flektor_contracts::domain::utils::JsonMap;

/// Supported workflow reference prefixes and their consumer-facing meanings.
pub const REFERENCE_PREFIXES: &[(&str, &str)] = &[
    (
        "@event",
        "Workflow event payload path, e.g. @event.body.userId",
    ),
    ("@error", "Current retry error envelope, e.g. @error.code"),
    (
        "@context",
        "Execution context path, e.g. @context.observability.trace-id",
    ),
    (
        "@variables",
        "Mutable durable workflow variables, e.g. @variables.customerId",
    ),
    (
        "@config",
        "Effective runtime configuration, e.g. @config.region",
    ),
    ("@secret", "Secret key lookup, e.g. @secret.DEMO_API_KEY"),
    (
        "@node",
        "Node output/error/status/cache, e.g. @node.Fetch.output.body or @node.Fetch.cache.hit",
    ),
    (
        "@execution",
        "Execution metadata, e.g. @execution.cache_generation",
    ),
    (
        "@consts",
        "Immutable document constant, e.g. @consts.base_url",
    ),
    (
        "@item",
        "Current element inside an array operator, e.g. @item.zona",
    ),
    (
        "@accumulator",
        "Current fold value inside $reduce, e.g. @accumulator.total",
    ),
    (
        "@outcome",
        "Lifecycle hook outcome, available only while a hook is running",
    ),
];

#[derive(Debug, Clone, PartialEq, Eq)]
/// Semantic category resolved from a workflow reference string.
pub enum ReferenceKind {
    /// Triggering event payload.
    Event,
    /// Current retry error envelope.
    Error,
    /// Workflow execution context.
    Context,
    /// Mutable durable workflow variables.
    Variables,
    /// Effective runtime configuration.
    Config,
    /// Immutable workflow constants.
    Consts,
    /// Secret provider lookup.
    Secret,
    /// Output of a workflow node.
    NodeOutput,
    /// Error value from a workflow node.
    NodeError,
    /// Cache state from a workflow node.
    NodeCache,
    /// Lifecycle status of a workflow node.
    NodeStatus,
    /// Execution metadata.
    Execution,
    /// Current item in an array operator.
    Item,
    /// Current accumulator in a reduce operator.
    Accumulator,
    /// Outcome available to a workflow lifecycle hook.
    Outcome,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
/// Failure while parsing a workflow reference.
#[allow(missing_docs)]
pub enum ReferenceError {
    #[error("reference must start with @")]
    /// The input does not begin with a reference prefix.
    MissingPrefix,
    #[error("secret key must be non-empty")]
    /// A secret reference has no key after its prefix.
    EmptySecretKey,
    #[error("path must be non-empty")]
    /// A path-based reference does not select a value.
    EmptyPath,
    #[error("node name must be non-empty")]
    /// A node reference has no node identifier.
    EmptyNodeName,
    #[error("node reference must select .output, .error, .cache or .status")]
    /// A node reference does not use a supported output, error, cache, or status suffix.
    InvalidNodeReference,
    #[error("unknown reference prefix in \"<redacted>\"")]
    /// The input prefix is not supported.
    UnknownPrefix(String),
    #[error("invalid path: <redacted>")]
    /// The path contains an invalid segment.
    InvalidPath(String),
}

impl From<ReferenceError> for ExprError {
    fn from(error: ReferenceError) -> Self {
        Self::Message(match error {
            ReferenceError::UnknownPrefix(raw) => {
                ["unknown reference prefix in \"", &raw, "\""].concat()
            }
            ReferenceError::InvalidPath(message) => ["invalid path: ", &message].concat(),
            other => other.to_string(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Parsed reference with its source text and optional node, path, or secret identity.
#[allow(missing_docs)]
pub struct AtReference<'a> {
    pub kind: ReferenceKind,
    pub node: Option<&'a str>,
    pub json_path: Option<Cow<'a, str>>,
    pub secret_key: Option<&'a str>,
    pub raw: &'a str,
}

impl<'a> AtReference<'a> {
    fn base(kind: ReferenceKind, raw: &'a str) -> Self {
        Self {
            kind,
            node: None,
            json_path: None,
            secret_key: None,
            raw,
        }
    }

    /// Parses a supported `@`-prefixed workflow reference.
    pub fn parse(reference: &'a str) -> Result<Self, ReferenceError> {
        AtReference::parse_at_reference(reference)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Validated JSONPath expression that retains borrowed input where possible.
pub struct JsonPath<'a>(Cow<'a, str>);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
/// Failure while validating a workflow JSONPath expression.
pub enum JsonPathError {
    #[error("empty jsonpath")]
    /// The input path is empty.
    Empty,
    #[error("jsonpath must start with $")]
    /// The path does not begin at the JSON root.
    MissingRoot,
    #[error("empty jsonpath segment")]
    /// The path contains an empty segment.
    EmptySegment,
    #[error("<redacted>")]
    /// The path contains a segment outside the supported profile.
    InvalidSegment(String),
}

impl<'a> JsonPath<'a> {
    /// Parses a JSONPath using the supported root and segment profile.
    pub fn parse(path: &'a str) -> Result<Self, JsonPathError> {
        let path = path.trim();
        if path.is_empty() {
            return Err(JsonPathError::Empty);
        }
        let Some(rest) = path.strip_prefix('$') else {
            return Err(JsonPathError::MissingRoot);
        };
        let rest = rest.strip_prefix('.').unwrap_or(rest);
        if rest.is_empty() {
            return Ok(Self(Cow::Borrowed(path)));
        }
        if rest.starts_with('.') {
            return Err(JsonPathError::EmptySegment);
        }
        PathSegments::validate_segments(rest)
            .map_err(|error| JsonPathError::InvalidSegment(error.to_string()))?;
        Ok(Self(Cow::Borrowed(path)))
    }

    /// Returns the validated JSONPath string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Converts a borrowed path into an owned path with a static lifetime.
    pub fn into_owned(self) -> JsonPath<'static> {
        JsonPath(Cow::Owned(self.0.into_owned()))
    }
}

#[derive(Default)]
/// Ordered, deduplicated workflow node references discovered in JSON values.
pub struct ReferenceSet {
    order: Vec<String>,
    seen: BTreeSet<String>,
}

impl ReferenceSet {
    /// Initializes a set with existing references while preserving their order.
    pub fn from_existing(order: Vec<String>) -> Self {
        let seen = order.iter().cloned().collect();
        Self { order, seen }
    }

    /// Recursively collects node references from one JSON value.
    pub fn collect_from(&mut self, value: &Value) {
        ReferenceSet::collect_into(value, self);
    }

    /// Adds node names that were collected elsewhere, keeping the first occurrence of each one.
    pub fn extend(&mut self, names: impl IntoIterator<Item = String>) {
        names.into_iter().for_each(|name| self.insert(&name));
    }

    /// Recursively collects node references from a JSON object map.
    pub fn collect_from_map(&mut self, map: &JsonMap) {
        for child in map.values() {
            ReferenceSet::collect_into(child, self);
        }
    }

    fn insert(&mut self, name: &str) {
        if self.seen.insert(name.to_string()) {
            self.order.push(name.to_string());
        }
    }

    /// Returns the unique references in discovery order.
    pub fn into_vec(self) -> Vec<String> {
        self.order
    }
}

impl<'a> AtReference<'a> {
    /// Returns whether a key is a recognized workflow expression operator.
    pub fn is_dsl_operator_key(key: &str) -> bool {
        OperatorCatalog::is_operator(key)
    }

    pub(crate) fn normalize_dsl_operator(operator: &str) -> Cow<'_, str> {
        AtReference::ascii_lowercase(operator.trim())
    }

    /// Lowercases an ASCII value only when it contains uppercase ASCII characters.
    pub fn ascii_lowercase(value: &str) -> Cow<'_, str> {
        if value.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(value.to_ascii_lowercase())
        } else {
            Cow::Borrowed(value)
        }
    }

    /// Returns whether an object contains exactly one recognized expression operator.
    pub fn is_expression_object(value: &serde_json::Map<String, Value>) -> bool {
        value.len() == 1
            && value
                .keys()
                .next()
                .is_some_and(|key| AtReference::is_dsl_operator_key(key))
    }

    /// Returns whether trimmed input begins with a workflow reference marker.
    pub fn is_at_reference(value: &str) -> bool {
        value.trim().starts_with('@')
    }

    pub(crate) fn parse_at_reference(reference: &str) -> Result<AtReference<'_>, ReferenceError> {
        let raw = reference.trim();
        let Some(body) = raw.strip_prefix('@') else {
            return Err(ReferenceError::MissingPrefix);
        };

        if let Some(path) = body.strip_prefix("event.") {
            return AtReference::path_reference(ReferenceKind::Event, raw, path);
        }
        if body == "event" {
            return Ok(AtReference::base(ReferenceKind::Event, raw));
        }
        if let Some(path) = body.strip_prefix("error.") {
            return AtReference::path_reference(ReferenceKind::Error, raw, path);
        }
        if body == "error" {
            return Ok(AtReference::base(ReferenceKind::Error, raw));
        }
        if let Some(path) = body.strip_prefix("context.") {
            return AtReference::path_reference(ReferenceKind::Context, raw, path);
        }
        if body == "variables" {
            return Ok(AtReference::base(ReferenceKind::Variables, raw));
        }
        if let Some(path) = body.strip_prefix("variables.") {
            return AtReference::path_reference(ReferenceKind::Variables, raw, path);
        }
        if body == "config" {
            return Ok(AtReference::base(ReferenceKind::Config, raw));
        }
        if let Some(path) = body.strip_prefix("config.") {
            return AtReference::path_reference(ReferenceKind::Config, raw, path);
        }
        if body == "consts" {
            return Ok(AtReference::base(ReferenceKind::Consts, raw));
        }
        if let Some(path) = body.strip_prefix("consts.") {
            return AtReference::path_reference(ReferenceKind::Consts, raw, path);
        }
        if let Some(key) = body.strip_prefix("secret.") {
            let key = key.trim();
            if key.is_empty() {
                return Err(ReferenceError::EmptySecretKey);
            }
            return Ok(AtReference {
                kind: ReferenceKind::Secret,
                secret_key: Some(key),
                ..AtReference::base(ReferenceKind::Secret, raw)
            });
        }
        if let Some(rest) = body.strip_prefix("node.") {
            return AtReference::node_reference(raw, rest);
        }
        if let Some(path) = body.strip_prefix("execution.") {
            return AtReference::path_reference(ReferenceKind::Execution, raw, path);
        }
        if let Some(path) = body.strip_prefix("outcome.") {
            return AtReference::path_reference(ReferenceKind::Outcome, raw, path);
        }
        if body == "item" {
            return Ok(AtReference::base(ReferenceKind::Item, raw));
        }
        if let Some(path) = body.strip_prefix("item.") {
            return AtReference::path_reference(ReferenceKind::Item, raw, path);
        }
        if body == "accumulator" {
            return Ok(AtReference::base(ReferenceKind::Accumulator, raw));
        }
        if let Some(path) = body.strip_prefix("accumulator.") {
            return AtReference::path_reference(ReferenceKind::Accumulator, raw, path);
        }

        Err(ReferenceError::UnknownPrefix(raw.to_string()))
    }

    fn path_reference(
        kind: ReferenceKind,
        raw: &'a str,
        path: &str,
    ) -> Result<AtReference<'a>, ReferenceError> {
        let path = path.trim();
        if path.is_empty() {
            return Err(ReferenceError::EmptyPath);
        }

        AtReference::validate_raw_path_segment(path)?;

        Ok(AtReference {
            kind,
            node: None,
            json_path: Some(Cow::Owned(format!("$.{path}"))),
            secret_key: None,
            raw,
        })
    }

    fn validate_raw_path_segment(path: &str) -> Result<(), ReferenceError> {
        if path.starts_with('.') {
            return Err(ReferenceError::InvalidPath("empty jsonpath segment".into()));
        }
        PathSegments::validate_segments(path)
            .map_err(|error| ReferenceError::InvalidPath(error.to_string()))
    }

    fn node_reference(raw: &'a str, rest: &'a str) -> Result<AtReference<'a>, ReferenceError> {
        if rest.is_empty() {
            return Err(ReferenceError::EmptyNodeName);
        }
        for (marker, kind) in [
            (".output.", ReferenceKind::NodeOutput),
            (".error.", ReferenceKind::NodeError),
            (".cache.", ReferenceKind::NodeCache),
        ] {
            if let Some(index) = rest.find(marker) {
                let name = &rest[..index];
                let path = &rest[index + marker.len()..];
                if name.trim().is_empty() {
                    return Err(ReferenceError::EmptyNodeName);
                }
                let path = path.trim();
                if path.is_empty() {
                    return Err(ReferenceError::EmptyPath);
                }
                AtReference::validate_raw_path_segment(path)?;
                return Ok(AtReference {
                    kind,
                    node: Some(name.trim()),
                    json_path: Some(Cow::Owned(format!("$.{path}"))),
                    secret_key: None,
                    raw,
                });
            }
        }
        if let Some(name) = rest.strip_suffix(".status") {
            if name.trim().is_empty() {
                return Err(ReferenceError::EmptyNodeName);
            }
            return Ok(AtReference {
                kind: ReferenceKind::NodeStatus,
                node: Some(name.trim()),
                json_path: None,
                secret_key: None,
                raw,
            });
        }
        for (suffix, kind) in [
            (".output", ReferenceKind::NodeOutput),
            (".error", ReferenceKind::NodeError),
            (".cache", ReferenceKind::NodeCache),
        ] {
            if let Some(name) = rest.strip_suffix(suffix) {
                if name.trim().is_empty() {
                    return Err(ReferenceError::EmptyNodeName);
                }
                return Ok(AtReference {
                    kind,
                    node: Some(name.trim()),
                    json_path: None,
                    secret_key: None,
                    raw,
                });
            }
        }
        Err(ReferenceError::InvalidNodeReference)
    }

    /// Extracts the node identifier from a node reference as an owned string.
    pub fn node_name_from_reference(reference: &str) -> Option<String> {
        AtReference::node_name_of(reference).map(str::to_string)
    }

    /// Extracts the borrowed node identifier from a node reference.
    pub fn node_name_of(reference: &str) -> Option<&str> {
        let rest = reference.trim().strip_prefix("@node.")?;
        if rest.is_empty() {
            return None;
        }
        if let Some(name) = rest.strip_suffix(".status") {
            return (!name.trim().is_empty()).then_some(name);
        }
        for marker in [".output.", ".error.", ".cache."] {
            if let Some(index) = rest.find(marker) {
                let name = &rest[..index];
                let path = rest[index + marker.len()..].trim();
                if name.trim().is_empty() || path.is_empty() {
                    return None;
                }
                return Some(name);
            }
        }
        for suffix in [".output", ".error", ".cache"] {
            if let Some(name) = rest.strip_suffix(suffix) {
                return (!name.trim().is_empty()).then_some(name);
            }
        }
        None
    }
}

impl ReferenceSet {
    /// Collects unique secret names recursively from one JSON value.
    pub fn collect_secret_refs(value: &Value) -> Vec<String> {
        collect_secret_refs_from_values(once(value))
    }

    /// Collects unique secret names recursively from a JSON map.
    pub fn collect_secret_refs_in_map(input: &JsonMap) -> Vec<String> {
        collect_secret_refs_from_values(input.values())
    }

    /// Collects node names referenced by output, error, or cache expressions.
    pub fn collect_node_output_refs(value: &Value) -> BTreeSet<String> {
        let mut refs = BTreeSet::new();
        Self::walk_node_output_refs(value, &mut refs);
        refs
    }

    /// Collects the same node names from an object without cloning it into a [`Value`].
    #[doc(hidden)]
    pub fn collect_node_output_refs_in_map(map: &JsonMap) -> BTreeSet<String> {
        let mut refs = BTreeSet::new();
        map.values()
            .for_each(|item| Self::walk_node_output_refs(item, &mut refs));
        refs
    }

    fn walk_node_output_refs(value: &Value, refs: &mut BTreeSet<String>) {
        match value {
            Value::String(text) if text.trim().starts_with("@node.") => {
                if let Ok(reference) = AtReference::parse(text)
                    && matches!(
                        reference.kind,
                        ReferenceKind::NodeOutput
                            | ReferenceKind::NodeError
                            | ReferenceKind::NodeCache
                    )
                    && let Some(node) = reference.node
                {
                    refs.insert(node.to_string());
                }
            }
            Value::Array(items) => items
                .iter()
                .for_each(|item| Self::walk_node_output_refs(item, refs)),
            Value::Object(map) => map
                .values()
                .for_each(|item| Self::walk_node_output_refs(item, refs)),
            _ => {}
        }
    }

    /// Replaces the output vector with unique node references in discovery order.
    pub fn collect_node_references(value: &Value, out: &mut Vec<String>) {
        let mut set = ReferenceSet::from_existing(MemTake(out));
        set.collect_from(value);
        *out = set.into_vec();
    }

    fn collect_into(value: &Value, out: &mut ReferenceSet) {
        match value {
            Value::String(text) => {
                if let Some(name) = AtReference::node_name_of(text)
                    && !name.trim().is_empty()
                {
                    out.insert(name);
                }
            }
            Value::Object(object) => {
                for child in object.values() {
                    ReferenceSet::collect_into(child, out);
                }
            }
            Value::Array(items) => {
                for child in items {
                    ReferenceSet::collect_into(child, out);
                }
            }
            _ => {}
        }
    }
}

fn collect_secret_refs_from_values<'value>(
    values: impl IntoIterator<Item = &'value Value>,
) -> Vec<String> {
    fn walk(value: &Value, refs: &mut BTreeSet<String>) {
        match value {
            Value::String(text) => {
                if let Some(name) = text.trim().strip_prefix("@secret.")
                    && !name.is_empty()
                {
                    refs.insert(name.to_string());
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, refs)),
            Value::Object(map) => map.values().for_each(|item| walk(item, refs)),
            _ => {}
        }
    }

    let mut refs = BTreeSet::new();
    for value in values {
        walk(value, &mut refs);
    }
    refs.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::{
        AtReference, Cow, JsonMap, JsonPath, JsonPathError, ReferenceError, ReferenceKind,
        ReferenceSet, Value,
    };
    use serde_json::json;

    #[test]
    fn a_reference_path_with_a_broken_segment_is_rejected() {
        // Arrange
        let unclosed = "@event.body[";

        // Act
        let result = AtReference::parse(unclosed);

        // Assert
        assert!(matches!(result, Err(ReferenceError::InvalidPath(_))));
    }

    #[test]
    fn a_node_reference_without_a_name_or_path_is_rejected() {
        // Arrange
        let cases = [
            "@node.",
            "@node..status",
            "@node..output.id",
            "@node.load.output.",
            "@node.load.output..id",
        ];

        // Act
        let parsed = cases.map(AtReference::parse);

        // Assert
        assert!(parsed.iter().all(Result::is_err));
    }

    #[test]
    fn a_reference_set_keeps_the_first_occurrence_order() {
        // Arrange
        let mut set = ReferenceSet::from_existing(vec!["a".to_string()]);
        let value = json!({
            "one": "@node.b.output.x",
            "two": ["@node.a.output.y", "@node.b.status"],
            "three": 1
        });

        // Act
        set.collect_from(&value);
        let names = set.into_vec();

        // Assert
        assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn a_reference_set_collects_from_a_map_of_values() {
        // Arrange
        let mut set = ReferenceSet::default();
        let map = JsonMap::from_iter([
            ("a".to_string(), json!("@node.load.output.rows")),
            ("b".to_string(), json!(1)),
        ]);

        // Act
        set.collect_from_map(&map);

        // Assert
        assert_eq!(set.into_vec(), vec!["load".to_string()]);
    }

    #[test]
    fn a_value_is_recognised_as_a_reference_by_its_prefix() {
        // Arrange
        let reference = "  @event.body ";
        let plain = "event.body";

        // Act
        let is_reference = AtReference::is_at_reference(reference);
        let is_plain = AtReference::is_at_reference(plain);

        // Assert
        assert!(is_reference);
        assert!(!is_plain);
    }

    #[test]
    fn ascii_lowercase_borrows_when_there_is_nothing_to_change() {
        // Arrange
        let lower = "abc";
        let mixed = "AbC";

        // Act
        let borrowed = AtReference::ascii_lowercase(lower);
        let owned = AtReference::ascii_lowercase(mixed);

        // Assert
        assert!(matches!(borrowed, Cow::Borrowed(_)));
        assert_eq!(owned, "abc");
    }

    #[test]
    fn an_expression_object_is_a_single_operator_key() {
        // Arrange
        let operator = serde_json::Map::from_iter([("$eq".to_string(), json!([1, 1]))]);
        let plain = serde_json::Map::from_iter([("a".to_string(), json!(1))]);
        let two_keys = serde_json::Map::from_iter([
            ("$eq".to_string(), json!([1, 1])),
            ("a".to_string(), json!(1)),
        ]);

        // Act
        let is_expression = AtReference::is_expression_object(&operator);
        let is_plain = AtReference::is_expression_object(&plain);
        let is_ambiguous = AtReference::is_expression_object(&two_keys);

        // Assert
        assert!(is_expression);
        assert!(!is_plain);
        assert!(!is_ambiguous);
        assert!(AtReference::is_dsl_operator_key("$eq"));
        assert!(!AtReference::is_dsl_operator_key("nope"));
    }

    #[test]
    fn the_node_name_is_read_from_every_node_reference_shape() {
        // Arrange
        let cases = [
            ("@node.load.status", Some("load")),
            ("@node.load.output.rows", Some("load")),
            ("@node.load.error.message", Some("load")),
            ("@node.", None),
            ("@node..status", None),
            ("@node.load.output.", None),
            ("@node.load", None),
            ("@event.body", None),
        ];

        // Act
        let names: Vec<Option<&str>> = cases
            .iter()
            .map(|(reference, _)| AtReference::node_name_of(reference))
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(names) {
            assert_eq!(actual, *expected);
        }
        assert_eq!(
            AtReference::node_name_from_reference("@node.load.status"),
            Some("load".to_string())
        );
    }

    #[test]
    fn secret_references_are_collected_from_every_nested_shape() {
        // Arrange
        let value = json!({
            "a": "@secret.TOKEN",
            "b": ["@secret.OTHER", 1],
            "c": {"d": "@secret.TOKEN"},
            "e": "plain"
        });

        // Act
        let secrets = ReferenceSet::collect_secret_refs(&value);

        // Assert
        assert_eq!(secrets, vec!["OTHER".to_string(), "TOKEN".to_string()]);
    }

    #[test]
    fn secret_references_are_collected_from_map_values_without_an_object_clone() {
        // Arrange
        let input = JsonMap::from_iter([
            ("direct".to_string(), json!("@secret.TOKEN")),
            (
                "nested".to_string(),
                json!(["@secret.OTHER", {"again": "@secret.TOKEN"}]),
            ),
            ("plain".to_string(), json!("value")),
        ]);

        // Act
        let from_map = ReferenceSet::collect_secret_refs_in_map(&input);
        let from_object = ReferenceSet::collect_secret_refs(&Value::Object(input));

        // Assert
        assert_eq!(from_map, from_object);
        assert_eq!(from_map, vec!["OTHER".to_string(), "TOKEN".to_string()]);
    }

    #[test]
    fn the_borrowed_map_walk_collects_the_same_node_references_as_the_value_walk() {
        // Arrange
        let input = json!({
            "a": "@node.load.output.rows",
            "b": ["@node.load.error.message", "@node.other.status", "@event.body"],
            "c": {"d": {"e": ["@node.deep.cache.hit", " @node.padded.output "]}},
            "f": 1,
            "g": null,
            "h": "plain @node.text.output inside"
        });
        let map = input.as_object().cloned().expect("object");

        // Act
        let from_map = ReferenceSet::collect_node_output_refs_in_map(&map);
        let from_value = ReferenceSet::collect_node_output_refs(&Value::Object(map));

        // Assert
        assert_eq!(from_map, from_value);
        assert!(from_map.contains("deep"));
        assert!(!from_map.contains("text"));
    }

    #[test]
    fn node_output_references_are_collected_without_duplicates() {
        // Arrange
        let value = json!({
            "a": "@node.load.output.rows",
            "b": ["@node.load.error.message", "@node.other.status"],
            "c": {"d": "@node.load.output.total"},
            "e": 1
        });

        // Act
        let nodes = ReferenceSet::collect_node_output_refs(&value);

        // Assert
        assert_eq!(nodes.len(), 1);
        assert!(nodes.contains("load"));
    }

    #[test]
    fn a_config_reference_without_a_path_resolves_to_the_whole_namespace() {
        // Arrange
        let reference = "@config";

        // Act
        let parsed = AtReference::parse(reference).expect("parses");

        // Assert
        assert_eq!(parsed.kind, ReferenceKind::Config);
        assert!(parsed.json_path.is_none());
    }

    #[test]
    fn parses_every_reference_shape() {
        // Arrange
        let raw = "@event";

        // Act
        let bare_event = AtReference::parse(raw).expect("parses");

        // Assert
        assert_eq!(bare_event.kind, ReferenceKind::Event);
        assert_eq!(bare_event.json_path, None);

        let event = AtReference::parse("@event.body.userId").unwrap();
        assert_eq!(event.kind, ReferenceKind::Event);
        assert_eq!(event.json_path.as_deref(), Some("$.body.userId"));

        let context = AtReference::parse("@context.observability.flow-id").unwrap();
        assert_eq!(context.kind, ReferenceKind::Context);

        let variables = AtReference::parse("@variables.customer.id").unwrap();
        assert_eq!(variables.kind, ReferenceKind::Variables);
        assert_eq!(variables.json_path.as_deref(), Some("$.customer.id"));

        let config = AtReference::parse("@config.region").unwrap();
        assert_eq!(config.kind, ReferenceKind::Config);
        assert_eq!(config.json_path.as_deref(), Some("$.region"));

        let constants = AtReference::parse("@consts.base.url").unwrap();
        assert_eq!(constants.kind, ReferenceKind::Consts);
        assert_eq!(constants.json_path.as_deref(), Some("$.base.url"));

        let secret = AtReference::parse("@secret.apiKey").unwrap();
        assert_eq!(secret.kind, ReferenceKind::Secret);
        assert_eq!(secret.secret_key, Some("apiKey"));

        assert_eq!(
            AtReference::parse("@node.Fetch.output.status")
                .unwrap()
                .kind,
            ReferenceKind::NodeOutput
        );
        let output = AtReference::parse("@node.Fetch.output.body[0].id").unwrap();
        assert_eq!(output.kind, ReferenceKind::NodeOutput);
        assert_eq!(output.node, Some("Fetch"));
        assert_eq!(output.json_path.as_deref(), Some("$.body[0].id"));

        let error = AtReference::parse("@node.Fetch.error.message").unwrap();
        assert_eq!(error.kind, ReferenceKind::NodeError);

        let status = AtReference::parse("@node.Fetch.status").unwrap();
        assert_eq!(status.kind, ReferenceKind::NodeStatus);
        assert_eq!(status.node, Some("Fetch"));

        let execution = AtReference::parse("@execution.cache_generation").unwrap();
        assert_eq!(execution.kind, ReferenceKind::Execution);
        assert_eq!(execution.json_path.as_deref(), Some("$.cache_generation"));

        let accumulator = AtReference::parse("@accumulator.total").unwrap();
        assert_eq!(accumulator.kind, ReferenceKind::Accumulator);
        assert_eq!(accumulator.json_path.as_deref(), Some("$.total"));
    }

    #[test]
    fn rejects_malformed_references() {
        // Arrange
        let malformed = [
            "event.x",
            "@secret.",
            "@event.",
            "@node.Fetch",
            "@node..status",
        ];

        // Act
        let errors = malformed.map(|raw| AtReference::parse(raw).expect_err(raw));
        let unknown = AtReference::parse("@unknown.thing").expect_err("unknown prefix");

        // Assert
        assert_eq!(
            errors,
            [
                ReferenceError::MissingPrefix,
                ReferenceError::EmptySecretKey,
                ReferenceError::EmptyPath,
                ReferenceError::InvalidNodeReference,
                ReferenceError::EmptyNodeName
            ]
        );
        assert!(matches!(unknown, ReferenceError::UnknownPrefix(_)));
    }

    #[test]
    fn json_path_syntax() {
        // Arrange
        let valid = ["$", "$.a", "$.a.b", "$.a[0]", "$.a[0].b", "$['x'].y"];
        let invalid = ["", "a.b", "$.a[0", "$..b"];

        // Act
        let accepted = valid.map(|path| JsonPath::parse(path).is_ok());
        let rejected = invalid.map(|path| JsonPath::parse(path).is_err());

        // Assert
        assert_eq!(accepted, [true; 6], "{valid:?}");
        assert_eq!(rejected, [true; 4], "{invalid:?}");
    }

    #[test]
    fn json_path_trims_outside_whitespace_and_borrows_the_path() {
        // Arrange
        let raw = "  $.a.b  ";

        // Act
        let path = JsonPath::parse(raw).expect("trimmed path");
        let owned = path.clone().into_owned();

        // Assert
        assert_eq!(path.as_str(), "$.a.b");
        assert_eq!(owned.as_str(), "$.a.b");
    }

    #[test]
    fn json_path_errors_are_typed_categories() {
        // Arrange
        let typed = ["  ", "a.b", "$..b"];

        // Act
        let errors = typed.map(|path| JsonPath::parse(path).expect_err(path));
        let invalid_segment = JsonPath::parse("$.a[0").expect_err("unclosed index");

        // Assert
        assert_eq!(
            errors,
            [
                JsonPathError::Empty,
                JsonPathError::MissingRoot,
                JsonPathError::EmptySegment
            ]
        );
        assert!(matches!(invalid_segment, JsonPathError::InvalidSegment(_)));
    }

    #[test]
    fn operator_detection_handles_canonical_names_and_case() {
        // Arrange
        let keys = ["$eq", "$ALL", "$toNumber", "$nope", "url"];

        // Act
        let recognized = keys.map(AtReference::is_dsl_operator_key);
        let normalized = AtReference::normalize_dsl_operator("$TONUMBER");

        // Assert
        assert_eq!(recognized, [true, true, true, false, false]);
        assert_eq!(normalized, "$tonumber");
    }

    #[test]
    fn expression_object_requires_exactly_one_operator_key() {
        // Arrange
        let shapes = [
            json!({"$eq": [1, 2]}),
            json!({"$eq": [1, 2], "extra": 1}),
            json!({"url": "x"}),
        ];

        // Act
        let detected = shapes
            .each_ref()
            .map(|shape| AtReference::is_expression_object(shape.as_object().expect("object")));

        // Assert
        assert_eq!(detected, [true, false, false]);
    }

    #[test]
    fn collects_node_references_in_order_without_duplicates() {
        // Arrange
        let value = json!({
            "url": "@node.Fetch.output.url",
            "nested": {"status": "@node.Fetch.status"},
            "list": ["@node.Score.output.value", "@event.plain"]
        });
        let mut refs = Vec::new();
        ReferenceSet::collect_node_references(&value, &mut refs);

        // Act
        refs.sort();

        // Assert
        assert_eq!(refs, ["Fetch", "Score"]);
    }
}
